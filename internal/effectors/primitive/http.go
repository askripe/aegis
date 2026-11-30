package primitive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/metrics"
	"github.com/askripe/aegis/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	GrafanaJSONCap  = 4 << 20
	QueryAnswerCap  = 2 << 20
	PNGCap          = 5 << 20
	YouTrackPageCap = 1 << 20
	OutputCap       = 192 << 10
)

var uidPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,40}$`)

// HTTPConfig configures one target-only upstream client.
type HTTPConfig struct {
	BaseURL     string
	Tokens      TokenSource
	Client      *http.Client
	GrafanaOnly bool
	Now         func() time.Time
	// Target names the effector target of the upstream span (OBS-6).
	Target string
	// Telemetry starts one upstream CLIENT span per bounded call (OBS-6);
	// nil leaves calls without spans, exactly as before the wiring.
	Telemetry *telemetry.Telemetry
	// Observe receives every upstream call with its status (0 without an
	// answer), transport error and duration (OBS-9); nil = none.
	Observe func(ctx context.Context, status int, err error, duration time.Duration)
}

// HTTPClient provides bounded calls and the single in-attempt 401 refresh.
type HTTPClient struct {
	base        *url.URL
	tokens      TokenSource
	client      *http.Client
	grafanaOnly bool
	now         func() time.Time
	target      string
	trace       *telemetry.Telemetry
	observe     func(context.Context, int, error, time.Duration)
}

func NewHTTPClient(config HTTPConfig) (*HTTPClient, error) {
	base, err := url.Parse(config.BaseURL)
	if err != nil || base == nil || base.Host == "" || (base.Scheme != "http" && base.Scheme != "https") || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		return nil, errors.New("primitive: invalid upstream base URL")
	}
	hc := config.Client
	if hc == nil {
		hc = &http.Client{}
	}
	clone := *hc
	clone.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if config.Now == nil {
		config.Now = time.Now
	}
	return &HTTPClient{base: base, tokens: config.Tokens, client: &clone, grafanaOnly: config.GrafanaOnly, now: config.Now,
		target: config.Target, trace: config.Telemetry, observe: config.Observe}, nil
}

// SetTelemetry installs the role's tracing runtime and target label for
// upstream spans (OBS-6) before the client starts serving.
func (c *HTTPClient) SetTelemetry(target string, trace *telemetry.Telemetry) {
	c.target, c.trace = target, trace
}

// HTTPRequest carries a fixed body so a rotated-token retry is byte-identical.
type HTTPRequest struct {
	Method        string
	Path          string
	RouteTemplate string
	Query         url.Values
	Body          []byte
	ContentType   string
}

// HTTPRetryAcquirer performs the operation's non-blocking token acquisition
// after a credential reload. A false result suppresses the retry.
type HTTPRetryAcquirer func(context.Context) bool

type httpRetryAcquirerKey struct{}

// WithHTTPRetryAcquirer attaches the current operation's retry admission to
// every HTTP request derived from ctx.
func WithHTTPRetryAcquirer(ctx context.Context, acquire HTTPRetryAcquirer) context.Context {
	return context.WithValue(ctx, httpRetryAcquirerKey{}, acquire)
}

func acquireHTTPRetry(ctx context.Context) bool {
	acquire, _ := ctx.Value(httpRetryAcquirerKey{}).(HTTPRetryAcquirer)
	return acquire == nil || acquire(ctx)
}

// PageAcquirer takes the current operation's token for one later list page.
type PageAcquirer func(context.Context) *Error

type pageAcquirerKey struct{}

// WithPageAcquirer attaches per-page admission to primitive YouTrack lists.
func WithPageAcquirer(ctx context.Context, acquire PageAcquirer) context.Context {
	return context.WithValue(ctx, pageAcquirerKey{}, acquire)
}

// AcquirePage runs the operation's admission immediately before a page after
// page zero. Pure primitive callers without an operation retain their behavior.
func AcquirePage(ctx context.Context) *Error {
	acquire, _ := ctx.Value(pageAcquirerKey{}).(PageAcquirer)
	if acquire == nil {
		return nil
	}
	return acquire(ctx)
}

// HTTPResponse contains only a bounded upstream answer.
type HTTPResponse struct {
	Status int
	Header http.Header
	Body   []byte
}

// ReadBounded reads at most limit+1 bytes and reports limit/too_large as soon
// as the cap is exceeded. It never returns an over-cap body.
func ReadBounded(reader io.Reader, limit int64) ([]byte, *Error) {
	if limit < 0 {
		return nil, Failure(ClassLimit, CodeTooLarge)
	}
	data, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if int64(len(data)) > limit {
		return nil, Failure(ClassLimit, CodeTooLarge)
	}
	if err != nil {
		return nil, Failure(ClassTransient, CodeBadAnswer)
	}
	return data, nil
}

func validRequestPath(path string) bool {
	if path == "" || path[0] != '/' || strings.Contains(path, "?") || strings.Contains(path, "#") {
		return false
	}
	for _, segment := range strings.Split(path[1:], "/") {
		if segment == "" || segment == "." || segment == ".." || strings.Contains(segment, "%") {
			return false
		}
	}
	return true
}

// ValidUID applies the shared Grafana dashboard/datasource UID grammar.
func ValidUID(uid string) bool { return uidPattern.MatchString(uid) }

func grafanaRouteAllowed(path string) bool {
	if path == "/api/health" || path == "/api/search" {
		return true
	}
	if strings.HasPrefix(path, "/api/dashboards/uid/") {
		return ValidUID(strings.TrimPrefix(path, "/api/dashboards/uid/"))
	}
	if strings.HasPrefix(path, "/render/d-solo/") && strings.HasSuffix(path, "/_") {
		uid := strings.TrimSuffix(strings.TrimPrefix(path, "/render/d-solo/"), "/_")
		return ValidUID(uid)
	}
	const proxy = "/api/datasources/proxy/uid/"
	if strings.HasPrefix(path, proxy) {
		rest := strings.TrimPrefix(path, proxy)
		parts := strings.Split(rest, "/")
		if len(parts) < 2 || !ValidUID(parts[0]) {
			return false
		}
		route := strings.Join(parts[1:], "/")
		return route == "api/v1/query" || route == "api/v1/query_range" || route == "loki/api/v1/query_range"
	}
	return false
}

func (c *HTTPClient) build(request HTTPRequest, token string) (*http.Request, error) {
	if !validRequestPath(request.Path) {
		return nil, errors.New("unsafe path")
	}
	if c.grafanaOnly && (request.Method != http.MethodGet || !grafanaRouteAllowed(request.Path)) {
		return nil, errors.New("route not allowlisted")
	}
	u := *c.base
	u.Path = strings.TrimRight(c.base.Path, "/") + request.Path
	u.RawPath = ""
	u.RawQuery = request.Query.Encode()
	if u.Scheme != c.base.Scheme || u.Host != c.base.Host {
		return nil, errors.New("base URL changed")
	}
	req, err := http.NewRequest(request.Method, u.String(), bytes.NewReader(request.Body))
	if err != nil {
		return nil, errors.New("request construction failed")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if request.ContentType != "" {
		req.Header.Set("Content-Type", request.ContentType)
	}
	return req, nil
}

func (c *HTTPClient) execute(request *http.Request) (*http.Response, *Error) {
	started := time.Now()
	response, err := c.client.Do(request)
	if c.observe != nil {
		status := 0
		if response != nil {
			status = response.StatusCode
		}
		observed := err
		if err != nil && errors.Is(request.Context().Err(), context.DeadlineExceeded) {
			observed = context.DeadlineExceeded
		}
		c.observe(request.Context(), status, observed, time.Since(started))
	}
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(request.Context().Err(), context.DeadlineExceeded) {
			return nil, RouteFailure(ClassTimeout, CodeTimeout, request.Method, routeTemplate(request.URL.Path), 0)
		}
		return nil, RouteFailure(ClassTransient, CodeConnect, request.Method, routeTemplate(request.URL.Path), 0)
	}
	if response.Request == nil || response.Request.URL == nil || response.Request.URL.Scheme != c.base.Scheme || response.Request.URL.Host != c.base.Host {
		response.Body.Close()
		return nil, Failure(ClassUnauthorized, CodeRedirect)
	}
	return response, nil
}

func routeTemplate(path string) string {
	// Dynamic request paths are deliberately not copied into errors. Callers
	// normally replace this generic value with their manifest route template.
	return "upstream"
}

// Do performs one bounded call inside one upstream CLIENT span of this target
// and route (OBS-6). The span carries only the closed OBS-6 attribute set: no
// URL, query, body or credential ever reaches it (PRIM-18). A 401 triggers an
// immediate token reread; only a changed valid token permits exactly one retry
// inside the same call budget.
func (c *HTTPClient) Do(ctx context.Context, request HTTPRequest, readCap int64, budget time.Duration) (*HTTPResponse, *Error) {
	if request.RouteTemplate == "" {
		request.RouteTemplate = "upstream"
	}
	var span trace.Span
	if c.trace != nil {
		ctx, span = c.trace.StartSpan(ctx, telemetry.Upstream(c.upstreamTarget(ctx), c.upstreamOp(ctx, request.RouteTemplate), 0))
	}
	response, failure := c.do(ctx, request, readCap, budget)
	if span != nil {
		finishUpstreamSpan(span, response, failure)
	}
	return response, failure
}

func (c *HTTPClient) do(ctx context.Context, request HTTPRequest, readCap int64, budget time.Duration) (*HTTPResponse, *Error) {
	if budget > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	token := ""
	if c.tokens != nil {
		token = c.tokens.Token()
	}
	// The reload continue is limited to authAttempt 0, so the second pass
	// always returns below.
	for authAttempt := 0; ; authAttempt++ {
		req, err := c.build(request, token)
		if err != nil {
			return nil, RouteFailure(ClassInvalid, CodeBadArgs, request.Method, request.RouteTemplate, 0)
		}
		req = req.WithContext(ctx)
		response, failure := c.execute(req)
		if failure != nil {
			failure.Message = request.Method + " " + request.RouteTemplate + ": " + failure.Code
			failure.Method, failure.Route = request.Method, request.RouteTemplate
			return nil, failure
		}
		if response.StatusCode >= 300 && response.StatusCode < 400 {
			response.Body.Close()
			return nil, RouteFailure(ClassUnauthorized, CodeRedirect, request.Method, request.RouteTemplate, response.StatusCode)
		}
		if response.StatusCode == http.StatusUnauthorized && authAttempt == 0 && c.tokens != nil {
			response.Body.Close()
			original := &HTTPResponse{Status: response.StatusCode, Header: response.Header.Clone()}
			changed, _ := c.tokens.Reload()
			if changed && acquireHTTPRetry(ctx) {
				token = c.tokens.Token()
				continue
			}
			return original, nil
		}
		// Authentication is already determined by the status line. Do not let a
		// malformed, stalled, or over-cap error body turn it into another class.
		if response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden {
			response.Body.Close()
			return &HTTPResponse{Status: response.StatusCode, Header: response.Header.Clone()}, nil
		}
		body, readFailure := ReadBounded(response.Body, readCap)
		response.Body.Close()
		if readFailure != nil {
			if ctx.Err() != nil {
				return nil, RouteFailure(ClassTimeout, CodeTimeout, request.Method, request.RouteTemplate, 0)
			}
			return nil, readFailure
		}
		return &HTTPResponse{Status: response.StatusCode, Header: response.Header.Clone(), Body: body}, nil
	}
}

// finishUpstreamSpan records the bounded outcome of one upstream call: the
// status code when an answer arrived and the classified failure otherwise. No
// error message, URL or body is copied onto the span (OBS-6, PRIM-18).
func finishUpstreamSpan(span trace.Span, response *HTTPResponse, failure *Error) {
	status := 0
	if response != nil {
		status = response.Status
	}
	if status != 0 {
		span.SetAttributes(attribute.Int("http.response.status_code", status))
	}
	outcome, errorClass, errorCode, failed := "ok", "", "", false
	if failure != nil {
		outcome, errorClass, errorCode, failed = "error", string(failure.Class), failure.Code, true
	}
	telemetry.Finish(span, outcome, errorClass, errorCode, failed)
}

// upstreamTarget resolves the OBS-6 span target: the operation marked on the
// delivery context (OBS-9) wins over the configured client target.
func (c *HTTPClient) upstreamTarget(ctx context.Context) string {
	if marked, _, _, ok := metrics.OperationFrom(ctx); ok && marked != "" {
		return marked
	}
	return c.target
}

// upstreamOp resolves the OBS-6 span operation: the operation marked on the
// delivery context (OBS-9) wins over the bounded route template.
func (c *HTTPClient) upstreamOp(ctx context.Context, route string) string {
	if _, marked, _, ok := metrics.OperationFrom(ctx); ok && marked != "" {
		return marked
	}
	return route
}

// ClassifyHTTP maps statuses without retaining a response body or URL query.
func ClassifyHTTP(response *HTTPResponse, method, route string, now time.Time) *Error {
	if response == nil {
		return nil
	}
	status := response.Status
	switch {
	case status >= 200 && status < 300:
		return nil
	case status == http.StatusUnauthorized:
		return RouteFailure(ClassUnauthorized, CodeHTTP401, method, route, status)
	case status == http.StatusForbidden:
		return RouteFailure(ClassUnauthorized, CodeHTTP403, method, route, status)
	case status >= 300 && status < 400:
		return RouteFailure(ClassUnauthorized, CodeRedirect, method, route, status)
	case status == http.StatusTooManyRequests:
		failure := RouteFailure(ClassTransient, CodeRateLimited, method, route, status)
		failure.RetryAfter = ParseRetryAfter(response.Header.Get("Retry-After"), now)
		return failure
	case status >= 500:
		failure := RouteFailure(ClassTransient, CodeHTTP5xx, method, route, status)
		failure.RetryAfter = ParseRetryAfter(response.Header.Get("Retry-After"), now)
		return failure
	case status >= 400 && status < 500:
		return RouteFailure(ClassPermanent, CodeHTTP4xx, method, route, status)
	default:
		return RouteFailure(ClassTransient, CodeBadAnswer, method, route, status)
	}
}

// DecodeJSON requires exactly one JSON value within the already bounded body.
func DecodeJSON(body []byte, target any) *Error {
	decoder := json.NewDecoder(bytes.NewReader(body))
	if err := decoder.Decode(target); err != nil {
		return Failure(ClassTransient, CodeBadAnswer)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return Failure(ClassTransient, CodeBadAnswer)
	}
	return nil
}
