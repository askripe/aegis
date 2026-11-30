// Package core composes process startup, HTTP routing, and shutdown. It loads
// procedures before external connections, opens NATS and ensures storage,
// starts consumers in dependency order, and opens the HTTP listener only after
// those steps succeed. It then runs until a requested stop or terminal failure.
// See openspec/specs/process-lifecycle/design.md, "Implementation map".
// See openspec/specs/process-lifecycle/spec.md, IF-15, IF-21, and IF-22.
// See openspec/specs/procedure-runtime/spec.md, PRC-1 and PRC-19.
package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/amhandler"
	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/procedure"
	"github.com/askripe/aegis/internal/runner"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/ticket"
)

// These process timings are fixed implementation constants, not configuration.
// See openspec/specs/process-lifecycle/design.md, "Runtime and shutdown".
const (
	// ReadHeaderTimeout is the HTTP server's only protocol timeout.
	ReadHeaderTimeout = 10 * time.Second
	// DrainTimeout bounds graceful draining of requests already in flight.
	DrainTimeout = 10 * time.Second
)

// Stop is the cause with which the binary cancels the context of Run on SIGTERM
// or SIGINT. Signal is the stable name written in the "stopping" record.
// See openspec/specs/process-lifecycle/spec.md, IF-20 and IF-21.
type Stop struct{ Signal string }

func (s Stop) Error() string { return "stop on " + s.Signal }

// ErrStoppedBeforeStart is returned by Run when its context ends before the
// start has finished (connect, ensure, consumer creation): a clean stop, not a
// start failure.
// See openspec/specs/process-lifecycle/spec.md, IF-21.
var ErrStoppedBeforeStart = errors.New("core: stopped before the start completed")

// StartError identifies a failure before readiness.
// See openspec/specs/process-lifecycle/spec.md, IF-21.
type StartError struct{ Err error }

func (e *StartError) Error() string { return e.Err.Error() }
func (e *StartError) Unwrap() error { return e.Err }

// RunError identifies a terminal component failure after readiness.
// See openspec/specs/process-lifecycle/spec.md, IF-22.
type RunError struct{ Err error }

func (e *RunError) Error() string { return e.Err.Error() }
func (e *RunError) Unwrap() error { return e.Err }

// Consumer is one handler registered on the bus before the listener opens
// alongside the consumers derived from loaded procedures.
// See openspec/specs/process-lifecycle/spec.md, IF-15.
type Consumer struct {
	Spec    bus.ConsumerSpec
	Handler bus.Handler
}

// Options are what the binary and the tests set; the binary sets Logger only.
type Options struct {
	// Logger receives every line; nil = slog.Default().
	Logger *slog.Logger
	// Consumers are started after the stores are ensured and before the listener opens.
	Consumers []Consumer
	// WrapRecords, when set, wraps the records store the handlers use, the
	// Alertmanager handler and the procedures alike (tests: a store whose calls
	// block).
	WrapRecords func(store.Store) store.Store
	// Entropy, when set, is the ULID entropy of the input.id of HTTP runs; nil =
	// crypto/rand (tests: a reader that fails).
	Entropy io.Reader
	// WrapListener, when set, wraps the HTTP listener (tests: learn the bound
	// address, or end the serve loop on purpose).
	WrapListener func(net.Listener) net.Listener
}

// Run loads procedures, opens NATS and storage, starts consumers, binds the
// listener, and serves requests in that order. A procedure-load failure occurs
// before any external connection. A requested stop closes the listener, drains
// in-flight requests within DrainTimeout, and then closes NATS.
// See openspec/specs/process-lifecycle/design.md, "Startup".
// See openspec/specs/process-lifecycle/design.md, "Runtime and shutdown".
// See openspec/specs/process-lifecycle/spec.md, IF-15 and IF-21.
// See openspec/specs/procedure-runtime/spec.md, PRC-1 and PRC-19.
//
// Errors: ErrStoppedBeforeStart when ctx ends during the start; a *StartError
// for a start failure; a *RunError for a terminal failure after the start.
func Run(ctx context.Context, cfg config.Config, opts Options) error {
	lg := opts.Logger
	if lg == nil {
		lg = slog.Default()
	}
	startErr := func(err error) error {
		if ctx.Err() != nil {
			return ErrStoppedBeforeStart
		}
		return &StartError{Err: err}
	}
	set, err := procedure.Load(cfg.ProceduresDir)
	if err != nil {
		return startErr(err)
	}
	conn, err := natsx.Open(ctx, natsx.Config{
		URL:           cfg.NATSURL,
		User:          cfg.NATSUser,
		Password:      cfg.NATSPassword,
		Stream:        cfg.NATSStream,
		KVBucket:      cfg.NATSKVBucket,
		RecordsBucket: cfg.NATSRecordsBucket,
		Logger:        lg,
	})
	if err != nil {
		return startErr(err)
	}
	// The consumers and the legacy outbox relay run under their own context,
	// which ends before NATS is closed.
	cctx, cancelConsumers := context.WithCancel(ctx)
	var relay *legacyOutboxRelay
	closeNATS := func() {
		cancelConsumers()
		if relay != nil {
			<-relay.done
		}
		conn.Close()
	}
	// Build the procedure runner without a YouTrack reachability check; startup
	// validates only the configured URL form.
	// See openspec/specs/ticketing/spec.md, YT-18.
	// See openspec/specs/process-lifecycle/spec.md, RV-25.
	records := conn.Records()
	if opts.WrapRecords != nil {
		records = opts.WrapRecords(records)
	}
	outboxStore, err := conn.Store(store.KindOutbox)
	if err != nil {
		closeNATS()
		return startErr(err)
	}
	relay, err = startLegacyOutboxRelay(cctx, legacyOutboxRelayConfig{
		Outbox: outboxStore, Data: conn.Data(), Publisher: conn.BusV2(),
		ServerNow: conn.ServerTime, Logger: lg,
	})
	if err != nil {
		closeNATS()
		return startErr(err)
	}
	rn := runner.New(set, runner.Deps{
		Records:  records,
		Data:     conn.Data(),
		Bus:      conn.Bus(),
		YouTrack: ticket.Export(ticket.NewClient(cfg.YouTrackBaseURL, cfg.YouTrackToken)),
		Outbox:   runner.NewStoreOutbox(outboxStore, conn.Bus(), lg),
		Logger:   lg,
		Entropy:  opts.Entropy,
	})
	// Start one durable consumer per bus-triggered procedure in dependency order,
	// followed by explicitly registered consumers. Any creation failure fails startup.
	// See openspec/specs/procedure-runtime/spec.md, PRC-19.
	// See openspec/specs/process-lifecycle/spec.md, IF-15 and IF-21.
	for _, p := range procedure.ConsumerOrder(set) {
		spec := bus.ConsumerSpec{Name: p.Name, Subject: p.Subject}
		if err := conn.Bus().Consume(cctx, spec, rn.BusHandler(p)); err != nil {
			closeNATS()
			return startErr(err)
		}
	}
	for _, c := range opts.Consumers {
		if err := conn.Bus().Consume(cctx, c.Spec, c.Handler); err != nil {
			closeNATS()
			return startErr(err)
		}
	}
	if ctx.Err() != nil {
		closeNATS()
		return ErrStoppedBeforeStart
	}

	ln, err := net.Listen("tcp", cfg.HTTPListen)
	if err != nil {
		closeNATS()
		return startErr(fmt.Errorf("core: listen on %s: %w", cfg.HTTPListen, err))
	}
	if opts.WrapListener != nil {
		ln = opts.WrapListener(ln)
	}
	inflight := &inflight{h: &dispatch{
		routes: routes(set, rn),
		other:  amhandler.New(records, conn.Bus(), lg),
	}}
	srv := newServer(inflight, lg)
	lg.Info("listening", "address", ln.Addr().String())
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()

	var runErr error
	select {
	case <-ctx.Done():
		var s Stop
		_ = errors.As(context.Cause(ctx), &s)
		lg.Info("stopping", "signal", s.Signal)
	case err := <-served:
		// An independently ended serve loop is a terminal runtime failure.
		lg.Error("HTTP serve", "error", err.Error())
		runErr = &RunError{Err: fmt.Errorf("core: HTTP serve: %w", err)}
		served <- err
	case err := <-conn.Failed():
		runErr = &RunError{Err: err}
	}

	// Shutdown refuses new connections and gives in-flight requests one bounded
	// drain interval.
	// See openspec/specs/process-lifecycle/spec.md, IF-21.
	sctx, cancel := context.WithTimeout(context.Background(), DrainTimeout)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		lg.Warn("HTTP shutdown", "error", err.Error())
		_ = srv.Close() // cut the requests still open
	}
	<-served
	// Close NATS after HTTP draining, then wait for detached handler work so no
	// handler record can appear after the process's final record.
	// See openspec/specs/ingestion/spec.md, MOD-22.
	// See openspec/specs/process-lifecycle/spec.md, IF-21.
	closeNATS()
	inflight.wait()
	return runErr
}

// dispatch sends an exact escaped-path match to its HTTP-triggered procedure
// and delegates every other request to the Alertmanager router.
// See openspec/specs/reverse-channel/spec.md, RV-26.
// See openspec/specs/procedure-runtime/spec.md, PRC-18.
type dispatch struct {
	routes map[string]http.Handler // by exact escaped path
	other  http.Handler
}

// routes maps each loaded HTTP-triggered procedure's exact path to its handler.
// See openspec/specs/procedure-runtime/spec.md, PRC-18.
func routes(set *procedure.Set, rn *runner.Runner) map[string]http.Handler {
	m := make(map[string]http.Handler)
	for _, p := range set.HTTPProcedures() {
		m[p.HTTPPath] = rn.HTTPHandler(p)
	}
	return m
}

func (d *dispatch) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h, ok := d.routes[r.URL.EscapedPath()]; ok {
		h.ServeHTTP(w, r)
		return
	}
	d.other.ServeHTTP(w, r)
}

// newServer configures the shared HTTP contract: only header reads have a
// timeout, net/http errors become structured records, and OPTIONS * reaches the
// exact-path router instead of the standard library's general handler.
// See openspec/specs/process-lifecycle/spec.md, IF-19 and IF-20.
func newServer(h http.Handler, lg *slog.Logger) *http.Server {
	return &http.Server{
		Handler:                      h,
		ReadHeaderTimeout:            ReadHeaderTimeout,
		DisableGeneralOptionsHandler: true,
		ErrorLog:                     log.New(errorLog{lg}, "", 0),
	}
}

// errorLog converts each net/http error line into one structured record.
// See openspec/specs/process-lifecycle/spec.md, IF-20.
type errorLog struct{ lg *slog.Logger }

func (e errorLog) Write(p []byte) (int, error) {
	e.lg.Warn("HTTP server error", "error", strings.TrimSpace(string(p)))
	return len(p), nil
}

// inflight counts the handler runs, so that Run can wait for those that outlive
// a cut client connection.
// See openspec/specs/ingestion/spec.md, IF-23.
type inflight struct {
	h    http.Handler
	mu   sync.Mutex
	idle *sync.Cond // signalled when n drops to 0
	n    int        // handler runs in progress
}

func (f *inflight) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.n++
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		if f.n--; f.n == 0 && f.idle != nil {
			f.idle.Broadcast()
		}
		f.mu.Unlock()
	}()
	f.h.ServeHTTP(w, r)
}

// wait returns when no handler run is in progress. Unlike sync.WaitGroup, a run
// that starts while wait is blocked is allowed and is waited for.
func (f *inflight) wait() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.idle == nil {
		f.idle = sync.NewCond(&f.mu)
	}
	for f.n > 0 {
		f.idle.Wait()
	}
}
