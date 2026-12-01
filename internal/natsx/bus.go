package natsx

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/telemetry"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/trace"
)

// natsBus implements bus.Bus and bus.V2 on the configured JetStream stream.
type natsBus struct {
	conn   *Conn
	stream string
	v2     bool
	// trace is this role's telemetry runtime; nil leaves publication without
	// bus.publish spans or injection, exactly as before the wiring.
	trace *telemetry.Telemetry
}

var (
	_ bus.Bus = (*natsBus)(nil)
	_ bus.V2  = (*natsBus)(nil)
)

// SetTelemetry installs this role's tracing runtime so every publication starts
// a bus.publish span and injects its traceparent into the message headers
// (OBS-4, OBS-6). Role builders call it once right after Open, before any
// consumer loop or publication runs.
func (c *Conn) SetTelemetry(trace *telemetry.Telemetry) {
	if c.bus != nil {
		c.bus.trace = trace
	}
}

// Publish retains the v1 signature. On a v2 connection it also propagates trace
// context; callers needing the duplicate flag use PublishMessage.
func (b *natsBus) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	if b.v2 {
		result, err := b.PublishMessage(ctx, bus.Publication{Subject: subject, MsgID: msgID, Data: data})
		return result.Sequence, err
	}
	ctx, cancel := callCtx(ctx)
	defer cancel()
	m := nats.NewMsg(subject)
	m.Data = data
	ack, err := b.conn.js.PublishMsg(ctx, m, jetstream.WithMsgID(msgID))
	if err != nil {
		return 0, mapPublishErr(subject, err)
	}
	if !ack.Duplicate && b.conn.metrics != nil {
		b.conn.metrics.Published(subject, data)
	}
	return ack.Sequence, nil
}

// PublishMessage sends Nats-Msg-Id, W3C trace headers, and optional application
// headers, then waits for PubAck. A duplicate returns the original sequence and
// Duplicate=true without replacing the first message's headers. With a telemetry
// runtime installed it starts one bus.publish PRODUCER span per publication,
// parented on the publication's carried context, and injects the span's own
// traceparent so the consumer continues the same trace (OBS-4, OBS-5, OBS-6).
func (b *natsBus) PublishMessage(ctx context.Context, publication bus.Publication) (bus.PublishResult, error) {
	ctx, cancel := callCtx(ctx)
	defer cancel()
	var span trace.Span
	if b.trace != nil {
		parent := ctx
		carried := publication.Trace
		if carried.Traceparent == "" {
			carried = bus.TraceFromContext(ctx)
		}
		if bus.ValidTraceparent(carried.Traceparent) {
			parent = telemetry.Restore(parent, telemetry.Metadata{Traceparent: carried.Traceparent, Tracestate: carried.Tracestate})
		}
		ctx, span = b.trace.StartSpan(parent, telemetry.BusPublish(publication.Subject, publication.MsgID))
	}
	m := nats.NewMsg(publication.Subject)
	m.Data = publication.Data
	for key, value := range publication.Headers {
		switch {
		case bus.IsPublishConditionHeader(key), strings.EqualFold(key, jetstream.MsgIDHeader), strings.EqualFold(key, "traceparent"), strings.EqualFold(key, "tracestate"):
			return bus.PublishResult{}, fmt.Errorf("natsx: publish on %s: header %s is owned by the bus", publication.Subject, key)
		default:
			m.Header.Set(key, value)
		}
	}
	if b.v2 {
		trace := publication.Trace
		if trace.Traceparent == "" {
			trace = bus.TraceFromContext(ctx)
		}
		if !bus.ValidTraceparent(trace.Traceparent) {
			trace = bus.NewTraceContext(trace)
		}
		m.Header.Set("traceparent", trace.Traceparent)
		if trace.Tracestate != "" {
			m.Header.Set("tracestate", trace.Tracestate)
		}
		if span != nil {
			b.trace.Inject(ctx, m.Header)
		}
	}
	options := []jetstream.PublishOpt{jetstream.WithMsgID(publication.MsgID)}
	if publication.ExpectedLastSequence != nil {
		options = append(options, jetstream.WithExpectStream(b.stream), jetstream.WithExpectLastSequence(*publication.ExpectedLastSequence))
	}
	ack, err := b.conn.js.PublishMsg(ctx, m, options...)
	if span != nil {
		b.finishPublishSpan(span, err)
	}
	if err != nil {
		return bus.PublishResult{}, mapPublishErr(publication.Subject, err)
	}
	if !ack.Duplicate && b.conn.metrics != nil {
		b.conn.metrics.Published(publication.Subject, publication.Data)
	}
	return bus.PublishResult{Sequence: ack.Sequence, Duplicate: ack.Duplicate}, nil
}

// finishPublishSpan records the bounded outcome of one publication without any
// error text (OBS-6).
func (b *natsBus) finishPublishSpan(span trace.Span, err error) {
	if err != nil {
		class := "publish"
		if errors.Is(err, bus.ErrStreamFull) {
			class = "stream_full"
		}
		telemetry.Finish(span, "error", class, "", true)
		return
	}
	telemetry.Finish(span, "published", "", "", false)
}

func mapPublishErr(subject string, err error) error {
	var jsErr jetstream.JetStreamError
	if errors.As(err, &jsErr) {
		if api := jsErr.APIError(); api != nil && api.ErrorCode == 10077 {
			return fmt.Errorf("natsx: publish on %s: %w: %w", subject, bus.ErrStreamFull, err)
		}
	}
	return fmt.Errorf("natsx: publish on %s: %w", subject, err)
}

func (b *natsBus) StreamHead(ctx context.Context) (bus.StreamHead, error) {
	ctx, cancel := callCtx(ctx)
	defer cancel()
	stream, err := b.conn.js.Stream(ctx, b.stream)
	if err != nil {
		return bus.StreamHead{}, err
	}
	info := stream.CachedInfo()
	if info.Config.Retention != jetstream.LimitsPolicy || info.Config.Discard != jetstream.DiscardNew || info.Config.MaxAge != StreamTTL ||
		info.Config.MaxMsgsPerSubject > 0 || info.Config.AllowRollup || info.Config.AllowMsgTTL || info.Config.AllowDirect || info.Config.SubjectTransform != nil {
		return bus.StreamHead{}, fmt.Errorf("natsx: stream %s settings do not preserve fan-out evidence", b.stream)
	}
	return bus.StreamHead{Name: b.stream, Created: info.Created, LastSequence: info.State.LastSeq}, nil
}

func (b *natsBus) StoredMessage(ctx context.Context, sequence uint64) (bus.StoredMessage, bool, error) {
	ctx, cancel := callCtx(ctx)
	defer cancel()
	stream, err := b.conn.js.Stream(ctx, b.stream)
	if err != nil {
		return bus.StoredMessage{}, false, err
	}
	if stream.CachedInfo().Config.AllowDirect {
		return bus.StoredMessage{}, false, fmt.Errorf("natsx: stream %s requires leader reads for ingestion", b.stream)
	}
	message, err := stream.GetMsg(ctx, sequence)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return bus.StoredMessage{}, false, nil
	}
	if err != nil {
		return bus.StoredMessage{}, false, err
	}
	return bus.StoredMessage{Subject: message.Subject, MsgID: message.Header.Get(jetstream.MsgIDHeader), Data: message.Data}, true, nil
}

// Saturation returns actual stream state for the 70-percent saturation metric
// and alert. MaxBytes <= 0 denotes an unlimited legacy stream with ratio zero.
func (b *natsBus) Saturation(ctx context.Context) (bus.Saturation, error) {
	ctx, cancel := callCtx(ctx)
	defer cancel()
	stream, err := b.conn.js.Stream(ctx, b.stream)
	if err != nil {
		return bus.Saturation{}, fmt.Errorf("natsx: saturation %s: %w", b.stream, err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return bus.Saturation{}, fmt.Errorf("natsx: saturation %s: %w", b.stream, err)
	}
	out := bus.Saturation{Bytes: info.State.Bytes, MaxBytes: info.Config.MaxBytes, Messages: info.State.Msgs}
	if out.MaxBytes > 0 {
		out.Ratio = float64(out.Bytes) / float64(out.MaxBytes)
		out.AboveThreshold = out.Ratio > bus.StreamAlertThreshold
	}
	return out, nil
}

func consumerConfig(spec bus.ConsumerSpec) (jetstream.ConsumerConfig, int, error) {
	if spec.Name == "" || spec.Subject == "" {
		return jetstream.ConsumerConfig{}, 0, fmt.Errorf("natsx: consumer name and subject are required")
	}
	if spec.Concurrency < 0 || spec.MaxAckPending < -1 || spec.NakDelay < 0 {
		return jetstream.ConsumerConfig{}, 0, fmt.Errorf("natsx: consumer %s has negative settings", spec.Name)
	}
	concurrency := spec.Concurrency
	if concurrency == 0 {
		concurrency = 1
	}
	ackWait := spec.AckWait
	if ackWait == 0 {
		ackWait = DefaultAckWait
	}
	maxDeliver := spec.MaxDeliver
	if maxDeliver == 0 {
		maxDeliver = DefaultMaxDeliver
	}
	maxAckPending := spec.MaxAckPending
	if maxAckPending == 0 {
		maxAckPending = 1
		if concurrency > 1 {
			maxAckPending = concurrency
		}
	}
	cfg := jetstream.ConsumerConfig{
		Durable:       spec.Name,
		FilterSubject: spec.Subject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       ackWait,
		MaxDeliver:    maxDeliver,
		MaxAckPending: maxAckPending,
		DeliverPolicy: jetstream.DeliverNewPolicy,
	}
	if spec.StartSequence > 0 {
		cfg.DeliverPolicy = jetstream.DeliverByStartSequencePolicy
		cfg.OptStartSeq = spec.StartSequence
	}
	return cfg, concurrency, nil
}

// Consume creates one durable shared by all role instances and starts one or
// more settlement workers. Ordered zero-value specs retain MaxAckPending=1.
func (b *natsBus) Consume(ctx context.Context, spec bus.ConsumerSpec, h bus.Handler) error {
	if h == nil {
		return fmt.Errorf("natsx: consumer %s: nil handler", spec.Name)
	}
	cfg, concurrency, err := consumerConfig(spec)
	if err != nil {
		return err
	}
	cctx, cancel := callCtx(ctx)
	defer cancel()
	var cons jetstream.Consumer
	if b.v2 {
		cons, err = b.ensureSharedConsumer(cctx, cfg)
	} else {
		// v1 permits a later Consume to adjust mutable settings and retains its
		// existing delivery position.
		cons, err = b.conn.js.CreateOrUpdateConsumer(cctx, b.stream, cfg)
	}
	if err != nil {
		return fmt.Errorf("natsx: consumer %s: create: %w", spec.Name, err)
	}

	lctx, stopLoops := context.WithCancel(ctx)
	started := false
	defer func() {
		if !started {
			stopLoops()
		}
	}()
	for worker := 0; worker < concurrency; worker++ {
		// Each worker pulls one message at a time: concurrency is the per-instance
		// fetch cap (EFC-5, IF-9), so no busy worker may hold further messages in
		// its pull buffer while idle workers wait.
		it, err := cons.Messages(jetstream.PullMaxMessages(1))
		if err != nil {
			stopLoops()
			return fmt.Errorf("natsx: consumer %s: pull: %w", spec.Name, err)
		}
		l := newLoop(b.conn, spec.Name, cfg.MaxDeliver, it, h)
		l.spec = spec
		l.ackWait = cfg.AckWait
		l.bus = b
		b.conn.startLoop(lctx, l)
		if err := waitPullParked(ctx, cons); err != nil {
			stopLoops()
			return fmt.Errorf("natsx: consumer %s: first pull request: %w", spec.Name, err)
		}
	}
	context.AfterFunc(ctx, stopLoops)
	started = true
	b.conn.log.Info("consumer started", "consumer", spec.Name, "subject", spec.Subject)
	return nil
}

// ensureSharedConsumer is idempotent across racing instances. Existing durable
// settings are compared and never mutated by a v2 role.
func (b *natsBus) ensureSharedConsumer(ctx context.Context, want jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	cons, err := ensureConsumerSynced(ctx, b.conn.js, b.stream, want, true)
	if err != nil {
		return nil, err
	}
	info, err := cons.Info(ctx)
	if err != nil {
		return nil, err
	}
	have := info.Config
	if have.Durable != want.Durable || have.FilterSubject != want.FilterSubject || have.AckPolicy != want.AckPolicy ||
		have.AckWait != want.AckWait || have.MaxDeliver != want.MaxDeliver || have.MaxAckPending != want.MaxAckPending ||
		have.DeliverPolicy != want.DeliverPolicy || have.OptStartSeq != want.OptStartSeq {
		return nil, fmt.Errorf("consumer %s settings differ: have %+v want %+v", want.Durable, have, want)
	}
	return cons, nil
}

// pullPollInterval is the polling step while Consume waits for its first parked pull.
const pullPollInterval = 10 * time.Millisecond

func waitPullParked(ctx context.Context, cons jetstream.Consumer) error {
	wctx, cancel := callCtx(ctx)
	defer cancel()
	t := time.NewTicker(pullPollInterval)
	defer t.Stop()
	for {
		info, err := cons.Info(wctx)
		if err == nil && info.NumWaiting >= 1 {
			return nil
		}
		select {
		case <-wctx.Done():
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			if err != nil {
				return fmt.Errorf("not held by the server within %s: %w", CallTimeout, err)
			}
			return fmt.Errorf("not held by the server within %s", CallTimeout)
		case <-t.C:
		}
	}
}

// message adapts one JetStream delivery to bus.Message and bus.TracedMessage.
type message struct {
	jm        jetstream.Msg
	seq       uint64
	delivered uint64
	published time.Time
}

var _ bus.TracedMessage = (*message)(nil)

func newMessage(jm jetstream.Msg) (*message, error) {
	md, err := jm.Metadata()
	if err != nil {
		return nil, err
	}
	if md == nil {
		return nil, errors.New("natsx: message without metadata")
	}
	return &message{jm: jm, seq: md.Sequence.Stream, delivered: md.NumDelivered, published: md.Timestamp}, nil
}

func (m *message) Subject() string      { return m.jm.Subject() }
func (m *message) Data() []byte         { return m.jm.Data() }
func (m *message) Seq() uint64          { return m.seq }
func (m *message) NumDelivered() uint64 { return m.delivered }
func (m *message) TraceContext() bus.TraceContext {
	return bus.TraceContext{Traceparent: m.jm.Headers().Get("traceparent"), Tracestate: m.jm.Headers().Get("tracestate")}
}

// HookAt exposes the delivery's hook acceptance time (OBS-9) when the
// publisher of the message carried it, so deferred publications of the hook
// path (the runner's outbox emit) copy it from real deliveries.
func (m *message) HookAt() string { return m.jm.Headers().Get(HookAtHeader) }

// HookSource exposes the delivery's hook source (D-24) the same way.
func (m *message) HookSource() string { return m.jm.Headers().Get(HookSourceHeader) }

// InProgress sends +WPI to restart the acknowledgement wait.
func (m *message) InProgress(ctx context.Context) error {
	ctx, cancel := callCtx(ctx)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("natsx: in progress: %w", err)
	}
	if err := m.jm.InProgress(); err != nil {
		return fmt.Errorf("natsx: in progress: %w", err)
	}
	return nil
}
