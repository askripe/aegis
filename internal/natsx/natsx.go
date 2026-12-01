// Package natsx is the NATS implementation of the core's store and bus
// interfaces and the only production package that imports nats.go. It owns
// connection lifecycle, resource compatibility, KV stores, and durable consumers.
// See openspec/specs/storage/design.md, "Implementation map".
// See openspec/specs/event-bus/design.md, "Implementation map".
package natsx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/store"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// These timings and defaults are fixed implementation constants.
const (
	// CallTimeout bounds Store.Create, Store.Get, Bus.Publish, Message.InProgress
	// and consumer creation.
	CallTimeout = 5 * time.Second
	// ConnectWindow is the longest time Open tries to reach NATS at startup.
	ConnectWindow = 30 * time.Second
	// ConnectInterval is the interval between startup connection attempts.
	ConnectInterval = 2 * time.Second
	// ReconnectWait is the interval between runtime reconnection attempts.
	ReconnectWait = 2 * time.Second
	// DefaultAckWait is used when ConsumerSpec leaves AckWait unset.
	DefaultAckWait = 30 * time.Second
	// DefaultMaxDeliver is used when ConsumerSpec leaves MaxDeliver unset.
	DefaultMaxDeliver = 20
	// RecordsTTL is the retention period of the records bucket.
	RecordsTTL = 7 * 24 * time.Hour
	// StreamSubjects is the subject filter of the event stream.
	StreamSubjects = "aegis.>"
	// PullErrorInterval is the shortest time between two "consumer pull error"
	// records of one consumer for the same error.
	PullErrorInterval = 60 * time.Second
)

// Role selects the v2 role-specific ensure set. The empty role is the legacy
// v1 core adapter and retains its original stream/data/records stores plus the
// aegis_outbox store required by ordered emit steps.
type Role string

const (
	RoleLegacy   Role = ""
	RoleIngress  Role = "ingress"
	RoleHost     Role = "host"
	RoleEffector Role = "effector"
)

// Config contains the validated NATS settings Open needs. Password is secret.
// Zero v2 fields receive the IF-7/IF-14/STR-4/STR-8 defaults when Role is set.
// See openspec/specs/process-lifecycle/spec.md, IF-18.
type Config struct {
	URL           string       // nats.url
	User          string       // nats.user
	Password      string       // NATS_PASSWORD; never logged
	Stream        string       // nats.stream
	KVBucket      string       // nats.kv_bucket
	RecordsBucket string       // nats.records_bucket
	Logger        *slog.Logger // receives every line of this package; nil = slog.Default()

	Role               Role              // empty = legacy core; otherwise ingress/host/effector
	Replicas           int               // nats.replicas: 1, 3, or 5; default 3
	DuplicateWindow    time.Duration     // nats.duplicate_window: 2–60 min; default 10 min
	IngressDedupWindow time.Duration     // ingress.dedup_window compatibility gate
	MemberTTL          time.Duration     // nats.member_ttl: 30–365 d; default 120 d
	MaxBytes           map[string]int64  // nats.max_bytes.<store>, keyed by store.Kind*
	Buckets            map[string]string // optional physical bucket names by store.Kind*
	BlobBucket         string            // default aegis_blobs
	StageConsumer      string            // ingress read-only check; default stage-ingest
	StageSubject       string            // host ingest filter; default aegis.in.alertmanager.notification
	DryRun             bool              // effector additionally ensures aegis_shadow_effects
	CheckOnly          bool              // never create an absent stream/bucket/object store
	SkipStageConsumer  bool              // administrative open: stores are checked, the stage consumer is not required (IF-15, MIG-3 step 5)
	Metrics            BusMetrics        // optional OBS-9/OBS-10/OBS-11 emitter of this role
}

// Conn is an open NATS connection with compatible stream and KV resources.
// See openspec/specs/storage/spec.md, IF-14.
type Conn struct {
	nc      *nats.Conn
	js      jetstream.JetStream
	records *kvStore
	data    *kvStore
	stores  map[string]*kvStore
	blobs   jetstream.ObjectStore
	// Optional read-only stores used only for registry resolution in shadow mode.
	resolutionRegistry store.Store
	resolutionCatalog  store.Store
	bus                *natsBus
	log                *slog.Logger
	clock              *store.ServerClock
	url                string      // the URL without credentials, for log lines
	stopping           atomic.Bool // set by Close for an intentional process stop
	failed             chan error  // first terminal failure of a running component
	wg                 sync.WaitGroup
	metrics            BusMetrics
}

// Open connects within the bounded startup window and ensures the stream and
// the role's required KV buckets. A failure or earlier context end leaves no
// connection open.
// See openspec/specs/process-lifecycle/spec.md, IF-16.
// See openspec/specs/storage/spec.md, IF-14.
func Open(ctx context.Context, cfg Config) (*Conn, error) {
	if cfg.Role != RoleLegacy {
		if err := validateV2Config(&cfg); err != nil {
			return nil, err
		}
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	c := &Conn{log: log, url: redactURL(cfg.URL), failed: make(chan error, 1), clock: store.NewServerClock(), stores: make(map[string]*kvStore), metrics: cfg.Metrics}
	nc, err := c.connect(ctx, cfg)
	if err != nil {
		return nil, err
	}
	c.nc = nc
	js, err := jetstream.New(nc)
	if err != nil {
		c.closeNC()
		return nil, fmt.Errorf("natsx: jetstream: %w", err)
	}
	c.js = js
	if err := c.ensure(ctx, cfg); err != nil {
		c.closeNC()
		return nil, err
	}
	c.bus = &natsBus{conn: c, stream: cfg.Stream, v2: cfg.Role != RoleLegacy}
	return c, nil
}

// OpenRole is Open with an explicit v2 role.
func OpenRole(ctx context.Context, cfg Config, role Role) (*Conn, error) {
	cfg.Role = role
	return Open(ctx, cfg)
}

// connect retries nats.Connect inside the bounded startup window. A successful
// connection retries runtime disconnects indefinitely without buffering publishes.
// See openspec/specs/process-lifecycle/spec.md, IF-16 and IF-17.
func (c *Conn) connect(ctx context.Context, cfg Config) (*nats.Conn, error) {
	opts := []nats.Option{
		nats.UserInfo(cfg.User, cfg.Password),
		nats.MaxReconnects(-1), // Retry runtime disconnections indefinitely.
		nats.ReconnectWait(ReconnectWait),
		nats.ReconnectBufSize(-1), // Never send a failed publish later from a reconnect buffer.
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if c.stopping.Load() {
				return // An intentional Close is not a connection loss.
			}
			c.log.Warn("NATS connection lost", "error", errText(err, "disconnected"))
		}),
		nats.ReconnectHandler(func(_ *nats.Conn) {
			c.log.Info("NATS connection restored", "url", c.url)
		}),
		nats.ClosedHandler(func(nc *nats.Conn) {
			if c.stopping.Load() {
				return
			}
			// A permanent close outside shutdown is a terminal runtime failure.
			c.fail(fmt.Errorf("natsx: NATS connection to %s closed: %s", c.url, errText(nc.LastError(), "closed by the client")))
		}),
		// Route asynchronous errors through structured logging instead of the
		// nats.go default handler's plain stderr output.
		nats.ErrorHandler(func(_ *nats.Conn, sub *nats.Subscription, err error) {
			args := []any{"error", errText(err, "unknown")}
			if sub != nil && sub.Subject != "" {
				args = append(args, "subject", sub.Subject)
			}
			c.log.Warn("NATS async error", args...)
		}),
	}
	start := time.Now()
	for attempt := 1; ; attempt++ {
		nc, err := nats.Connect(cfg.URL, opts...)
		if err == nil {
			c.log.Info("NATS connected", "url", c.url)
			return nc, nil
		}
		c.log.Warn("NATS connect attempt failed", "url", c.url, "attempt", attempt, "error", err.Error())
		next := start.Add(time.Duration(attempt) * ConnectInterval)
		if next.Sub(start) > ConnectWindow {
			return nil, fmt.Errorf("natsx: NATS at %s not reachable within %s (%d attempts): %w", c.url, ConnectWindow, attempt, err)
		}
		t := time.NewTimer(time.Until(next))
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, fmt.Errorf("natsx: connect to %s: %w", c.url, context.Cause(ctx))
		case <-t.C:
		}
	}
}

// Records returns the immutable webhook-record store.
// See openspec/specs/storage/spec.md, MOD-5.
func (c *Conn) Records() store.Store { return c.records }

// Data returns the shared mutable data store.
// See openspec/specs/storage/spec.md, IF-1.
func (c *Conn) Data() store.Store { return c.data }

// Store returns one v2 store by its stable store.Kind* key.
func (c *Conn) Store(kind string) (store.Store, error) {
	s, ok := c.stores[kind]
	if !ok {
		return nil, fmt.Errorf("natsx: store kind %s is not ensured for this role", kind)
	}
	return s, nil
}

// Bucket returns one v2 store and whether this role ensures it.
func (c *Conn) Bucket(kind string) (store.Store, bool) {
	s, ok := c.stores[kind]
	return s, ok
}

// SetResolutionStores supplies the production registry and catalog used only
// for target resolution by a shadow host. Registration and heartbeat writes stay
// on this connection's own shadow stores.
func (c *Conn) SetResolutionStores(registryStore, catalogStore store.Store) {
	c.resolutionRegistry, c.resolutionCatalog = registryStore, catalogStore
}

// ResolutionStores returns the read-only resolution override, when configured.
func (c *Conn) ResolutionStores() (store.Store, store.Store, bool) {
	if c.resolutionRegistry == nil || c.resolutionCatalog == nil {
		return nil, nil, false
	}
	return c.resolutionRegistry, c.resolutionCatalog, true
}

// Blobs returns the ensured Object Store, or nil for roles that do not use it.
func (c *Conn) Blobs() jetstream.ObjectStore { return c.blobs }

// ServerMaxPayload returns the connected NATS server's max_payload as
// advertised in its INFO (E-26 / F-136: the ingress role derives its body
// limit from the live server value, so a rollout that raises the server
// limit is honoured without a code change); 0 when no server is connected.
func (c *Conn) ServerMaxPayload() int64 {
	if c.stopping.Load() || !c.nc.IsConnected() {
		return 0
	}
	limit := c.nc.MaxPayload()
	if limit <= 0 {
		return 0
	}
	return int64(limit)
}

// ServerTime returns the latest observed server revision timestamp plus
// monotonic elapsed time. Store reads and watches feed the estimator.
func (c *Conn) ServerTime() time.Time { return c.clock.Now() }

// BusV2 returns duplicate-aware publication and saturation capabilities.
func (c *Conn) BusV2() bus.V2 { return c.bus }

func (c *Conn) StreamPublisher() bus.StreamPublisher { return c.bus }

// Bus returns the acknowledged JetStream event bus.
// See openspec/specs/event-bus/spec.md, IF-6 through IF-13.
func (c *Conn) Bus() bus.Bus { return c.bus }

// Failed delivers the first terminal failure of a running part: a consumer loop
// that ended on a terminal error, or the connection closed for good while the
// core is not stopping. Nothing is sent after Close.
// See openspec/specs/process-lifecycle/spec.md, IF-22.
func (c *Conn) Failed() <-chan error { return c.failed }

// Close marks the core's own stop, closes the NATS connection and waits until
// every consumer loop has ended.
// See openspec/specs/process-lifecycle/spec.md, IF-21.
func (c *Conn) Close() {
	c.closeNC()
	c.wg.Wait()
}

func (c *Conn) closeNC() {
	c.stopping.Store(true)
	c.nc.Close()
}

// fail records a terminal failure; only the first one is kept.
func (c *Conn) fail(err error) {
	if c.stopping.Load() {
		return
	}
	select {
	case c.failed <- err:
	default:
	}
}

// callCtx bounds one store, publish, progress, or consumer-creation call.
// See openspec/specs/storage/spec.md, IF-5.
func callCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, CallTimeout)
}

// redactURL removes user information from every server in a comma-separated
// NATS URL list before that list is logged.
func redactURL(raw string) string {
	parts := strings.Split(raw, ",")
	for i, part := range parts {
		p, err := url.Parse(part)
		if err != nil {
			return "unparsable URL"
		}
		p.User = nil
		parts[i] = p.String()
	}
	return strings.Join(parts, ",")
}

func errText(err error, none string) string {
	if err == nil {
		return none
	}
	return err.Error()
}

// isNotFound reports a missing stream or bucket.
func isNotFound(err error) bool {
	return errors.Is(err, jetstream.ErrStreamNotFound) || errors.Is(err, jetstream.ErrBucketNotFound)
}
