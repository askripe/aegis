package ingress

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/telemetry"
)

const (
	defaultMaxBody     = int64(4 << 20)
	defaultMaxPayload  = int64(1 << 20)
	payloadReserve     = int64(16 << 10)
	defaultPublishWait = 5 * time.Second
)

// Options contains process-local ingress settings. MaxPayload is the connected
// NATS server's INFO max_payload captured at connect time; it is injected here
// because the bus interface deliberately does not expose a concrete NATS conn.
type Options struct {
	InstanceID     string
	SubjectPrefix  string
	Sources        map[string]config.SourceConfig
	MaxPayload     int64
	PublishTimeout time.Duration
	ReadyTimeout   time.Duration
	Drain          time.Duration
	Now            func() time.Time
	Telemetry      *telemetry.Telemetry
	// Metrics receives OBS-9, OBS-10 and OBS-11 hook observations; nil = none.
	Metrics Metrics
}

// Metrics is the ingress metric surface; *metrics.Role implements it.
type Metrics interface {
	IngressRequest(source string, code int, duration time.Duration)
	IngressRejected(source, reason string)
}

type route struct {
	source   string
	hookType string
	subject  string
}

var routes = map[string]route{
	AlertmanagerPath: {source: "alertmanager", hookType: "notification", subject: "in.alertmanager.notification"},
	YouTrackPath:     {source: "youtrack", hookType: "state", subject: "in.youtrack.state"},
	CommentPath:      {source: "youtrack", hookType: "comment", subject: "in.youtrack.comment"},
}

// Server is an exact-escaped-path HTTP handler and owns its graceful drain.
// It contains no store, object-store, procedure, scheduler, or upstream client.
type Server struct {
	publisher bus.V2
	log       *slog.Logger
	opts      Options
	routes    map[string]route
	sources   map[string]config.SourceConfig
	limits    map[string]int64

	draining atomic.Bool
	inFlight sync.WaitGroup

	serversMu sync.Mutex
	servers   map[*http.Server]struct{}
}

// New validates the already startup-loaded source credentials and computes one
// effective body limit per enabled source.
func New(publisher bus.V2, options Options, logger *slog.Logger) (*Server, error) {
	if publisher == nil {
		return nil, fmt.Errorf("ingress: nil bus")
	}
	if options.InstanceID == "" {
		return nil, fmt.Errorf("ingress: instance id is required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	if options.SubjectPrefix == "" {
		options.SubjectPrefix = "aegis."
	}
	if options.SubjectPrefix != "aegis." && options.SubjectPrefix != "aegis.shadow." {
		return nil, fmt.Errorf("ingress: unsupported subject prefix %q", options.SubjectPrefix)
	}
	if options.MaxPayload == 0 {
		options.MaxPayload = defaultMaxPayload
	}
	if options.MaxPayload <= payloadReserve {
		return nil, fmt.Errorf("ingress: max_payload must exceed %d bytes", payloadReserve)
	}
	if options.PublishTimeout == 0 {
		options.PublishTimeout = defaultPublishWait
	}
	if options.PublishTimeout < 0 {
		return nil, fmt.Errorf("ingress: negative publish timeout")
	}
	if options.ReadyTimeout == 0 {
		options.ReadyTimeout = time.Second
	}
	if options.ReadyTimeout < 0 {
		return nil, fmt.Errorf("ingress: negative readiness timeout")
	}
	if options.Drain == 0 {
		options.Drain = 5 * time.Second
	}
	if options.Drain < 0 {
		return nil, fmt.Errorf("ingress: negative drain")
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	s := &Server{
		publisher: publisher, log: logger, opts: options,
		routes: make(map[string]route, len(routes)), sources: make(map[string]config.SourceConfig),
		limits: make(map[string]int64), servers: make(map[*http.Server]struct{}),
	}
	for path, r := range routes {
		r.subject = options.SubjectPrefix + r.subject
		s.routes[path] = r
	}
	for name, source := range options.Sources {
		if name != "alertmanager" && name != "youtrack" {
			return nil, fmt.Errorf("ingress: unsupported source %q", name)
		}
		if err := validateSource(source); err != nil {
			return nil, fmt.Errorf("ingress: source %s: %w", name, err)
		}
		if source.MaxBody == 0 {
			source.MaxBody = defaultMaxBody
		}
		effective := source.MaxBody
		if serverLimit := options.MaxPayload - payloadReserve; effective > serverLimit {
			effective = serverLimit
		}
		s.sources[name] = source
		s.limits[name] = effective
		logger.Info("body limit", "source", name, "effective", effective)
		if source.AuthKind == "none" {
			logger.Warn("source unauthenticated", "source", name)
		}
	}
	return s, nil
}

func validateSource(source config.SourceConfig) error {
	switch source.AuthKind {
	case "bearer", "header", "basic":
		if len(source.Secrets) == 0 {
			return fmt.Errorf("authenticated source has no named secrets")
		}
		for principal, secret := range source.Secrets {
			if principal == "" || secret == "" || strings.ContainsAny(secret, "\r\n") {
				return fmt.Errorf("invalid principal or empty/multiline secret")
			}
		}
	case "none":
	default:
		return fmt.Errorf("unsupported auth kind %q", source.AuthKind)
	}
	if source.AuthKind == "header" {
		if source.AuthHeader == "" || strings.ContainsAny(source.AuthHeader, "\r\n:") {
			return fmt.Errorf("invalid authentication header")
		}
	}
	if source.MaxBody < 0 {
		return fmt.Errorf("negative max_body")
	}
	return nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.inFlight.Add(1)
	defer s.inFlight.Done()
	path := r.URL.EscapedPath()
	if path == "/livez" {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
		return
	}
	if path == "/readyz" {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		if !s.Ready(r.Context()) {
			http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok\n")
		return
	}
	route, known := s.routes[path]
	_, enabled := s.sources[route.source]
	if !known || !enabled {
		s.refuse(r.Context(), w, path, http.StatusNotFound, "unknown_or_disabled_route")
		return
	}
	if s.opts.Metrics != nil {
		started := time.Now()
		recorder := &statusRecorder{ResponseWriter: w}
		w = recorder
		defer func() {
			s.opts.Metrics.IngressRequest(route.source, recorder.code(), time.Since(started))
			if reason := rejectionReason(recorder.reason); reason != "" {
				s.opts.Metrics.IngressRejected(route.source, reason)
			}
		}()
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		s.refuse(r.Context(), w, path, http.StatusMethodNotAllowed, "method")
		return
	}
	s.handleHook(w, r, route)
}

// PublishTimeout is the deadline of one accepted publication (ING-8: in-flight
// publications finish within their deadlines after the drain).
func (s *Server) PublishTimeout() time.Duration { return s.opts.PublishTimeout }

// Ready checks both the draining flag and actual stream reachability. Hooks
// already accepted after this turns false are still handled during the drain.
func (s *Server) Ready(ctx context.Context) bool {
	if s.draining.Load() {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, s.opts.ReadyTimeout)
	defer cancel()
	_, err := s.publisher.Saturation(ctx)
	return err == nil
}

// BeginDrain immediately removes the instance from readiness without refusing
// new requests during the configured drain interval.
func (s *Server) BeginDrain() { s.draining.Store(true) }

func (s *Server) handleHook(w http.ResponseWriter, r *http.Request, route route) {
	receivedAt := s.opts.Now().UTC()
	path := r.URL.EscapedPath()
	handlerContext, trace, endSpan := s.startHookTrace(r.Context(), r, receivedAt)
	defer endSpan()

	principal, ok := s.authenticate(r, s.sources[route.source])
	if !ok {
		s.refuse(handlerContext, w, path, http.StatusUnauthorized, "authentication")
		return
	}
	// MaxBytesReader marks the connection for closing through the server's own
	// writer, so it receives that writer and not the metrics recorder.
	bodyWriter := w
	if recorder, ok := w.(*statusRecorder); ok {
		bodyWriter = recorder.ResponseWriter
	}
	body, err := io.ReadAll(http.MaxBytesReader(bodyWriter, r.Body, s.limits[route.source]))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			s.refuse(handlerContext, w, path, http.StatusRequestEntityTooLarge, "body_limit")
		} else {
			s.refuse(handlerContext, w, path, http.StatusBadRequest, "body_read")
		}
		return
	}
	if !utf8.Valid(body) {
		s.refuse(handlerContext, w, path, http.StatusBadRequest, "utf8")
		return
	}
	if !json.Valid(body) {
		s.refuse(handlerContext, w, path, http.StatusBadRequest, "json")
		return
	}
	var dedupKey string
	if route.source == "alertmanager" {
		dedupKey, err = AlertmanagerDedupKey(body)
	} else {
		dedupKey, err = youTrackDedupKey(route.hookType, body, receivedAt)
	}
	if err != nil {
		s.refuse(handlerContext, w, path, http.StatusBadRequest, "dedup_fields")
		return
	}
	envelope := HookEnvelope{
		Version: 1, Kind: "hook", Source: route.source, Type: route.hookType,
		DedupKey: dedupKey, ReceivedAt: receivedText(receivedAt), Ingress: s.opts.InstanceID,
		Principal: principal, Body: json.RawMessage(body),
	}
	data, err := json.Marshal(envelope)
	if err != nil {
		s.refuse(handlerContext, w, path, http.StatusBadRequest, "envelope")
		return
	}
	msgID := "in:" + dedupKey
	hookAt := strconv.FormatInt(receivedAt.UnixMilli(), 10)
	if publicationSize(msgID, data, trace, hookAt, route.source) > s.opts.MaxPayload {
		s.refuse(handlerContext, w, path, http.StatusRequestEntityTooLarge, "message_limit")
		return
	}

	// Client cancellation after a complete upload must not undo an accepted
	// publication. The detached context has its own bounded publication deadline.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(handlerContext), s.opts.PublishTimeout)
	defer cancel()
	ctx = bus.ContextWithTrace(ctx, trace)
	result, err := s.publisher.PublishMessage(ctx, bus.Publication{
		Subject: route.subject, MsgID: msgID, Data: data, Trace: trace,
		Headers: map[string]string{HookAtHeader: hookAt, HookSourceHeader: route.source},
	})
	if err != nil {
		// OBS-7: the per-hook records are written with the request context, so
		// the trace-aware handler adds the active ingress.receive span's
		// trace_id and span_id and the logs of one hook path join.
		s.log.ErrorContext(handlerContext, "hook publish failed", "route", path, "error_class", publishErrorClass(err))
		if recorder, ok := w.(*statusRecorder); ok {
			recorder.reason = "publish_failed"
		}
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}
	s.log.InfoContext(handlerContext, "hook published", "source", route.source, "type", route.hookType,
		"dedup_key", dedupKey, "duplicate", result.Duplicate, "sequence", result.Sequence)
	response, _ := json.Marshal(struct {
		Accepted  string `json:"accepted"`
		Duplicate bool   `json:"duplicate"`
	}{Accepted: msgID, Duplicate: result.Duplicate})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(response)
}

func publicationSize(msgID string, data []byte, trace bus.TraceContext, hookAt, hookSource string) int64 {
	// NATS max_payload covers data plus the serialized header block, not the
	// subject. Account for every variable header, including Aegis-Hook-At and
	// Aegis-Hook-Source.
	size := int64(len(data) + len("NATS/1.0\r\n\r\n"))
	for _, header := range [][2]string{
		{"Nats-Msg-Id", msgID}, {"Traceparent", trace.Traceparent},
		{HookAtHeader, hookAt},
		{HookSourceHeader, hookSource},
	} {
		size += int64(len(header[0]) + len(header[1]) + len(": \r\n"))
	}
	if trace.Tracestate != "" {
		size += int64(len("Tracestate") + len(trace.Tracestate) + len(": \r\n"))
	}
	return size
}

func (s *Server) authenticate(r *http.Request, source config.SourceConfig) (string, bool) {
	if source.AuthKind == "none" {
		return "none", true
	}
	names := make([]string, 0, len(source.Secrets))
	for name := range source.Secrets {
		names = append(names, name)
	}
	sort.Strings(names)
	principal := ""
	matched := false
	switch source.AuthKind {
	case "bearer":
		presented := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		for _, name := range names {
			if constantTimeEqual(presented, source.Secrets[name]) && strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
				if !matched {
					principal = name
				}
				matched = true
			}
		}
	case "header":
		presented := r.Header.Get(source.AuthHeader)
		for _, name := range names {
			if constantTimeEqual(presented, source.Secrets[name]) {
				if !matched {
					principal = name
				}
				matched = true
			}
		}
	case "basic":
		username, password, present := r.BasicAuth()
		for _, name := range names {
			userMatch := constantTimeEqual(username, name)
			secretMatch := constantTimeEqual(password, source.Secrets[name])
			if present && userMatch && secretMatch {
				if !matched {
					principal = name
				}
				matched = true
			}
		}
	}
	return principal, matched
}

func constantTimeEqual(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func publishErrorClass(err error) string {
	switch {
	case errors.Is(err, bus.ErrStreamFull):
		return "stream_full"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "publish"
	}
}

// refuse answers one rejected hook request and logs WARN `webhook refused`.
// ctx is the hook's request context: a refusal inside the hook's
// ingress.receive span carries its trace_id and span_id (OBS-7); a refusal
// before that span starts (unknown or disabled route, wrong method) carries
// no trace identifiers.
func (s *Server) refuse(ctx context.Context, w http.ResponseWriter, route string, status int, reason string) {
	if recorder, ok := w.(*statusRecorder); ok {
		recorder.reason = reason
	}
	s.log.WarnContext(ctx, "webhook refused", "route", route, "status", status, "reason", reason)
	http.Error(w, http.StatusText(status), status)
}

// Serve runs an HTTP server on listener. Shutdown controls this server as well
// as any other Serve calls belonging to the same ingress instance.
func (s *Server) Serve(listener net.Listener) error {
	server := &http.Server{Handler: s, ReadHeaderTimeout: 10 * time.Second}
	s.serversMu.Lock()
	s.servers[server] = struct{}{}
	s.serversMu.Unlock()
	defer func() {
		s.serversMu.Lock()
		delete(s.servers, server)
		s.serversMu.Unlock()
	}()
	return server.Serve(listener)
}

// Shutdown first reports unready, waits the full drain while continuing to
// serve, then stops listeners and waits for every in-flight publication.
func (s *Server) Shutdown(ctx context.Context) error {
	s.BeginDrain()
	timer := time.NewTimer(s.opts.Drain)
	select {
	case <-timer.C:
	case <-ctx.Done():
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		return context.Cause(ctx)
	}
	s.serversMu.Lock()
	servers := make([]*http.Server, 0, len(s.servers))
	for server := range s.servers {
		servers = append(servers, server)
	}
	s.serversMu.Unlock()
	var result error
	for _, server := range servers {
		if err := server.Shutdown(ctx); err != nil && result == nil {
			result = err
		}
	}
	done := make(chan struct{})
	go func() {
		s.inFlight.Wait()
		close(done)
	}()
	select {
	case <-done:
		return result
	case <-ctx.Done():
		if result == nil {
			result = context.Cause(ctx)
		}
		return result
	}
}

// statusRecorder captures the answered status code and the refusal reason of
// one hook request for the ingress metrics.
type statusRecorder struct {
	http.ResponseWriter
	status int
	reason string
}

func (r *statusRecorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(data []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(data)
}

func (r *statusRecorder) code() int {
	if r.status == 0 {
		return http.StatusOK
	}
	return r.status
}

// rejectionReason maps an internal refusal reason to the closed OBS-11 set.
func rejectionReason(reason string) string {
	switch reason {
	case "":
		return ""
	case "authentication":
		return "auth"
	case "body_limit", "message_limit":
		return "body_too_large"
	case "publish_failed":
		return "publish_failed"
	default:
		return "invalid"
	}
}
