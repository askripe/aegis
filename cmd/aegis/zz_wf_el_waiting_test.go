package main

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effector"
	youtrack "github.com/askripe/aegis/internal/effectors/youtrack"
	"github.com/askripe/aegis/internal/limiter"
	"github.com/askripe/aegis/internal/metrics"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

// The tests in this file exercise the production effector compositions over a
// live JetStream (F-163): the waiting signals of RLM-8 are published by the
// shared limiter through the effector bus publisher, not by a test double.

// settleLog records the order of waiting-signal publications and delivery
// settlements of one command, so a test can assert the signal precedes the
// negative acknowledgement.
type settleLog struct {
	mu     sync.Mutex
	events []string
}

func (l *settleLog) record(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, event)
}

func (l *settleLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.events...)
}

// settleDelivery is a JetStream-independent settlement recorder with the
// delivery semantics the role's consumers rely on. onNak runs inside Nak and
// lets a test prove the waiting signal is already durable in JetStream at the
// moment of the negative acknowledgement.
type settleDelivery struct {
	data      []byte
	delivered uint64
	log       *settleLog
	onNak     func()

	mu          sync.Mutex
	acked       int
	termed      int
	inProgress  int
	naks        []time.Duration
	settledOnce sync.Once
}

func newSettleDelivery(log *settleLog, cmd effector.Command, delivered uint64) *settleDelivery {
	encoded, err := effector.EncodeCommand(cmd)
	if err != nil {
		panic(err)
	}
	return &settleDelivery{data: encoded, delivered: delivered, log: log}
}

func (d *settleDelivery) Data() []byte         { return bytes.Clone(d.data) }
func (d *settleDelivery) Seq() uint64          { return d.delivered }
func (d *settleDelivery) NumDelivered() uint64 { return d.delivered }
func (d *settleDelivery) InProgress(context.Context) error {
	d.mu.Lock()
	d.inProgress++
	d.mu.Unlock()
	return nil
}
func (d *settleDelivery) Ack(context.Context) error {
	d.settledOnce.Do(func() { d.log.record("ack") })
	d.mu.Lock()
	defer d.mu.Unlock()
	d.acked++
	return nil
}
func (d *settleDelivery) Term(context.Context) error {
	d.settledOnce.Do(func() { d.log.record("term") })
	d.mu.Lock()
	defer d.mu.Unlock()
	d.termed++
	return nil
}
func (d *settleDelivery) Nak(_ context.Context, delay time.Duration) error {
	if d.onNak != nil {
		d.onNak()
	}
	d.settledOnce.Do(func() { d.log.record("nak") })
	d.mu.Lock()
	defer d.mu.Unlock()
	d.naks = append(d.naks, delay)
	return nil
}
func (d *settleDelivery) state() (acks, terms, inProgress int, naks []time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.acked, d.termed, d.inProgress, append([]time.Duration(nil), d.naks...)
}

// grafanaPNG returns a valid PNG of the render size preset dimensions.
func grafanaPNG(t *testing.T, width, height int) []byte {
	t.Helper()
	imageData := image.NewRGBA(image.Rect(0, 0, width, height))
	for x := 0; x < width; x++ {
		for y := 0; y < height; y++ {
			imageData.Set(x, y, color.Gray{Y: 128})
		}
	}
	var buffer bytes.Buffer
	if err := png.Encode(&buffer, imageData); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}

// zzObservability builds the role observability the effector builders expect.
func zzObservability(t *testing.T) roleObservability {
	t.Helper()
	registry, err := metrics.New(metrics.Options{Builds: []metrics.Build{{Kind: "effector", Version: buildVersion}}})
	if err != nil {
		t.Fatal(err)
	}
	return roleObservability{registry: registry, info: &infoProvider{}}
}

// zzSeedRateRecord writes one shared bucket record of the rate store.
func zzSeedRateRecord(t *testing.T, rate store.Store, key string, record limiter.BucketRecord) {
	t.Helper()
	encoded, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rate.Create(context.Background(), "rl."+key, encoded); err != nil {
		t.Fatal(err)
	}
}

// clearRateRecord removes one shared bucket record so a later seed starts clean.
func clearRateRecord(t *testing.T, rate store.Store, key string) {
	t.Helper()
	entry, err := rate.Get(context.Background(), "rl."+key)
	if err != nil {
		return
	}
	if err := rate.Delete(context.Background(), "rl."+key, entry.Revision); err != nil {
		t.Fatal(err)
	}
}

// zzWaitMessage reads the newest waiting signal of a caller type from the
// stream and returns its message id and decoded frame.
func zzWaitMessage(t *testing.T, conn *natsx.Conn, callerType string) (string, map[string]json.RawMessage, bool) {
	t.Helper()
	stream, err := conn.JetStream().Stream(context.Background(), "AEGIS")
	if err != nil {
		t.Fatal(err)
	}
	message, err := stream.GetLastMsgForSubject(context.Background(), "aegis.wait."+callerType)
	if err != nil {
		if err == jetstream.ErrNoMessages || strings.Contains(err.Error(), "message not found") {
			return "", nil, false
		}
		t.Fatal(err)
	}
	var frame map[string]json.RawMessage
	if err := json.Unmarshal(message.Data, &frame); err != nil {
		t.Fatalf("waiting frame %s: %v", message.Data, err)
	}
	return message.Header.Get("Nats-Msg-Id"), frame, true
}

// zzRenderCommand builds a complete render_panel command frame.
func zzRenderCommand(cmdID string, opts *effector.CommandOptions, callerType string) effector.Command {
	return effector.Command{V: 1, Kind: "command", CmdID: cmdID, EffectKey: "effect-render", Corr: "corr-render",
		Target: "grafana", Op: "render_panel", Caller: effector.Caller{Type: callerType, PID: "p1", Slot: "1", Gen: 1, Depth: 1},
		ReplyTo: "aegis.res." + callerType,
		Args: map[string]any{"uid": "dash-1", "panel_id": 7, "from_ms": int64(1000), "to_ms": int64(2000),
			"vars": map[string]string{}, "size": "s", "theme": "light"},
		IssuedAt: time.Now().Add(-time.Second), NotAfter: time.Now().Add(time.Hour),
		Retry: effector.Retry{MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second}, Opts: opts}
}

// zzCommentCommand builds a complete youtrack comment command frame.
func zzCommentCommand(cmdID string, opts *effector.CommandOptions) effector.Command {
	return effector.Command{V: 1, Kind: "command", CmdID: cmdID, EffectKey: "effect-comment", Corr: "corr-comment",
		Target: "youtrack", Op: "comment", Caller: effector.Caller{Type: "ticket", PID: "p1", Slot: "2", Gen: 1, Depth: 1},
		ReplyTo:  "aegis.res.ticket",
		Args:     map[string]any{"issue": "ITI-1", "text": "note", "marker": "v2:cmd:zz", "marker_kind": "Comment"},
		IssuedAt: time.Now().Add(-time.Second), NotAfter: time.Now().Add(time.Hour),
		Retry: effector.Retry{MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second}, Opts: opts}
}

// TestRLM_8_WaitingSignalsOfTheProductionCompositions runs the production
// Grafana and YouTrack effector assemblies over a live JetStream: a deferred
// render command and a held YouTrack comment each publish exactly one
// aegis.wait.<caller type> message with seq 1 before the delivery settles,
// and a short hold publishes none (F-163, F-247).
func TestRLM_8_WaitingSignalsOfTheProductionCompositions(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	conn, err := openV2Effector(context.Background(), cfg, zzObservability(t).role("effector"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rate, err := conn.Store(store.KindRate)
	if err != nil {
		t.Fatal(err)
	}
	png := grafanaPNG(t, 800, 400)
	grafanaUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(png)
	}))
	defer grafanaUpstream.Close()
	obs := zzObservability(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	grafanaCfg := &config.EffectorConfig{Target: "grafana", Operations: map[string]config.OperationConfig{},
		Grafana: &config.GrafanaConfig{BaseURL: grafanaUpstream.URL, Token: "grafana-test-token"}}
	grafana, err := buildGrafanaEffector(conn, grafanaCfg, cfg.Registry, "gf-1", logger, obs)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("Deferred render command", func(t *testing.T) {
		reason := "http_429"
		zzSeedRateRecord(t, rate, "grafana.read", limiter.BucketRecord{V: 1, TokensMilli: 20000, TSMS: time.Now().UnixMilli(),
			BlockUntilMS: time.Now().Add(4 * time.Second).UnixMilli(), BlockReason: &reason, RateMilli: 10000, Burst: 20, Writer: "gf-1"})
		log := &settleLog{}
		delivery := newSettleDelivery(log, zzRenderCommand("r1", nil, "ticket"), 1)
		delivery.onNak = func() {
			if id, _, present := zzWaitMessage(t, conn, "ticket"); present {
				log.record("wait-before-nak:" + id)
			}
		}
		if err := grafana.handlers["render_panel"].Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		events := log.snapshot()
		id, frame, present := zzWaitMessage(t, conn, "ticket")
		if !present {
			t.Fatalf("no waiting signal on the stream; events = %v", events)
		}
		if id != "wait:r1:1" {
			t.Fatalf("waiting message id = %q", id)
		}
		if len(events) != 2 || events[0] != "wait-before-nak:wait:r1:1" || events[1] != "nak" {
			t.Fatalf("the waiting signal did not precede the negative acknowledgement: %v", events)
		}
		acks, terms, _, naks := delivery.state()
		if acks != 0 || terms != 0 || len(naks) != 1 || naks[0] < 2*time.Second {
			t.Fatalf("deferred render settlement acks=%d terms=%d naks=%v", acks, terms, naks)
		}
		if string(frame["reason"]) != `"upstream_pause"` || string(frame["limiter_keys"]) != `["grafana.read"]` || string(frame["seq"]) != "1" {
			t.Fatalf("deferred render waiting frame = %v", frame)
		}
	})

	t.Run("Held YouTrack comment", func(t *testing.T) {
		ytUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/api/users/me":
				_, _ = io.WriteString(w, `{"login":"aegis-bot"}`)
			case r.URL.Path == "/api/issues/ITI-1/comments" && r.Method == http.MethodGet:
				_, _ = io.WriteString(w, `[]`)
			case r.URL.Path == "/api/issues/ITI-1/comments" && r.Method == http.MethodPost:
				_, _ = io.WriteString(w, `{"id":"c1","text":"note","created":1,"deleted":false,"author":{"login":"aegis-bot"}}`)
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer ytUpstream.Close()
		ytCfg := &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{},
			YouTrack: &config.YouTrackConfig{BaseURL: ytUpstream.URL, Token: ytToken, Projects: []string{"ITI"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
		youtrackAssembly, err := buildYouTrackEffector(conn, ytCfg, cfg.Registry, cfg.NATS.Stream, "yt-1", logger, obs, nil)
		if err != nil {
			t.Fatal(err)
		}
		reason := "http_429"
		zzSeedRateRecord(t, rate, "youtrack.write", limiter.BucketRecord{V: 1, TokensMilli: 4000, TSMS: time.Now().UnixMilli(),
			BlockUntilMS: time.Now().Add(1500 * time.Millisecond).UnixMilli(), BlockReason: &reason, RateMilli: 2000, Burst: 4, Writer: "yt-1"})
		log := &settleLog{}
		threshold := 500
		delivery := newSettleDelivery(log, zzCommentCommand("c7", &effector.CommandOptions{WaitSignalAfterMS: threshold}), 1)
		if err := youtrackAssembly.handlers["comment"].Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		id, frame, present := zzWaitMessage(t, conn, "ticket")
		if !present {
			t.Fatalf("no waiting signal on the stream; events = %v", log.snapshot())
		}
		if id != "wait:c7:1" {
			t.Fatalf("waiting message id = %q", id)
		}
		if string(frame["reason"]) != `"upstream_pause"` || string(frame["limiter_keys"]) != `["youtrack.write"]` || string(frame["seq"]) != "1" {
			t.Fatalf("held comment waiting frame = %v", frame)
		}
		acks, terms, inProgress, naks := delivery.state()
		if acks != 1 || terms != 0 || len(naks) != 0 {
			t.Fatalf("held comment settlement acks=%d terms=%d naks=%v", acks, terms, naks)
		}
		if inProgress == 0 {
			t.Fatal("the held comment never sent InProgress during its hold (EFC-5)")
		}
		events := log.snapshot()
		if len(events) != 1 || events[0] != "ack" {
			t.Fatalf("held comment settled with unexpected events %v", events)
		}
	})

	t.Run("Short hold publishes no signal", func(t *testing.T) {
		reason := "http_429"
		clearRateRecord(t, rate, "grafana.read")
		clearRateRecord(t, rate, "grafana.render_panel")
		zzSeedRateRecord(t, rate, "grafana.read", limiter.BucketRecord{V: 1, TokensMilli: 20000, TSMS: time.Now().UnixMilli(),
			BlockUntilMS: time.Now().Add(800 * time.Millisecond).UnixMilli(), BlockReason: &reason, RateMilli: 10000, Burst: 20, Writer: "gf-1"})
		log := &settleLog{}
		delivery := newSettleDelivery(log, zzRenderCommand("r2", nil, "render"), 1)
		if err := grafana.handlers["render_panel"].Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		if _, _, present := zzWaitMessage(t, conn, "render"); present {
			t.Fatal("an 800 ms hold published a waiting signal")
		}
		acks, terms, _, naks := delivery.state()
		if acks != 1 || terms != 0 || len(naks) != 0 {
			t.Fatalf("short hold settlement acks=%d terms=%d naks=%v", acks, terms, naks)
		}
	})
}

// TestRLM_5_HeldRenderSendsInProgress runs the production Grafana composition:
// a two-second hold on a render command sends InProgress while the delivery is
// held and publishes no waiting signal at the default threshold (F-247).
func TestRLM_5_HeldRenderSendsInProgress(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	conn, err := openV2Effector(context.Background(), cfg, zzObservability(t).role("effector"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rate, err := conn.Store(store.KindRate)
	if err != nil {
		t.Fatal(err)
	}
	png := grafanaPNG(t, 800, 400)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(png)
	}))
	defer upstream.Close()
	grafana, err := buildGrafanaEffector(conn, &config.EffectorConfig{Target: "grafana", Operations: map[string]config.OperationConfig{},
		Grafana: &config.GrafanaConfig{BaseURL: upstream.URL, Token: "grafana-test-token"}}, cfg.Registry, "gf-2", slog.New(slog.NewTextHandler(io.Discard, nil)), zzObservability(t))
	if err != nil {
		t.Fatal(err)
	}
	reason := "http_429"
	// F-527: the reference instant is taken before the pause is seeded, and
	// the hold is asserted against the seeded block end itself, so the time
	// spent between seeding and the call never shortens the measured bound.
	started := time.Now()
	blockUntilMS := started.Add(2 * time.Second).UnixMilli()
	zzSeedRateRecord(t, rate, "grafana.render_panel", limiter.BucketRecord{V: 1, TokensMilli: 2000, TSMS: started.UnixMilli(),
		BlockUntilMS: blockUntilMS, BlockReason: &reason, RateMilli: 500, Burst: 2, Writer: "gf-2"})
	log := &settleLog{}
	delivery := newSettleDelivery(log, zzRenderCommand("r3", nil, "render"), 1)
	if err := grafana.handlers["render_panel"].Handle(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	if endedMS := time.Now().UnixMilli(); endedMS < blockUntilMS {
		t.Fatalf("the render was not held until the block end: ended %d ms before it (%s after the seeding)",
			blockUntilMS-endedMS, time.Since(started))
	}
	acks, terms, inProgress, naks := delivery.state()
	if acks != 1 || terms != 0 || len(naks) != 0 {
		t.Fatalf("held render settlement acks=%d terms=%d naks=%v", acks, terms, naks)
	}
	if inProgress == 0 {
		t.Fatal("a two-second hold sent no InProgress (RLM-5)")
	}
	if _, _, present := zzWaitMessage(t, conn, "render"); present {
		t.Fatal("a hold at the default threshold published a waiting signal")
	}
}

// logCapture is a slog.Handler counting the records of each message.
type logCapture struct {
	mu    sync.Mutex
	count map[string]int
}

func (c *logCapture) Enabled(context.Context, slog.Level) bool { return true }

func (c *logCapture) Handle(_ context.Context, record slog.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.count[record.Message]++
	return nil
}

func (c *logCapture) WithAttrs(attrs []slog.Attr) slog.Handler { return c }

func (c *logCapture) WithGroup(name string) slog.Handler { return c }

func (c *logCapture) of(message string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.count[message]
}

// TestRLM_1_LiveManifestPoliciesMergeIntoBothLimiters runs two YouTrack
// effector processes whose manifests declare different write policies over one
// registry: after both feeds observe both live manifests, each limiter uses
// the stricter policy and each process logged exactly one rate_policy_conflict
// for the key (F-258). The feed also answers the limiter registry view with
// the live instance count and refresh time (F-278).
func TestRLM_1_LiveManifestPoliciesMergeIntoBothLimiters(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	conn, err := openV2Effector(context.Background(), cfg, zzObservability(t).role("effector"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"login":"aegis-bot"}`)
	}))
	defer upstream.Close()
	effects, err := conn.Store(store.KindEffects)
	if err != nil {
		t.Fatal(err)
	}
	rate, err := conn.Store(store.KindRate)
	if err != nil {
		t.Fatal(err)
	}
	locks, err := conn.Store(store.KindLocks)
	if err != nil {
		t.Fatal(err)
	}
	registryStore, _, err := registry.StoresFromNATS(conn)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stricter, _ := youtrack.DefaultRatePolicies()
	stricter[1].Rate = 1
	type process struct {
		name   string
		limits *limiter.Limiter
		feed   *rateRegistryFeed
		logs   *logCapture
	}
	processes := []process{}
	for _, spec := range []struct {
		instance string
		policies []limiter.Policy
	}{{"yt-a", nil}, {"yt-b", stricter}} {
		capture := &logCapture{count: map[string]int{}}
		logger := slog.New(capture)
		external, err := youtrack.New(youtrack.Config{
			BaseURL: upstream.URL, Effects: effects, Rate: rate, Locks: locks,
			Projects: []string{"ITI"}, CreateGrace: 10 * time.Second, RepeatMax: 1, RepeatMaxSet: true,
			Instance: spec.instance, Version: buildVersion, Logger: logger, RatePolicies: spec.policies,
			Publisher: busEffectorPublisher{publisher: conn.BusV2()},
		})
		if err != nil {
			t.Fatal(err)
		}
		external.SetOwnLogin("aegis-bot")
		feed := newRateRegistryFeed("youtrack", registryStore, external.Limiter(), cfg.Registry.TTL, connectionClock{conn: conn}.Now, logger)
		agent, err := registry.NewAgentFromNATS(conn, registry.Config{
			Heartbeat: cfg.Registry.Heartbeat, TTL: cfg.Registry.TTL, Clock: connectionClock{conn: conn}, Logger: logger,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := agent.RegisterEffector(ctx, registryManifest(external.Manifest())); err != nil {
			t.Fatal(err)
		}
		go feed.run(ctx)
		processes = append(processes, process{name: spec.instance, limits: external.Limiter(), feed: feed, logs: capture})
	}
	// The stricter instance already starts strict, so the wait is on the
	// policy-merge outcome of both feeds: one conflict record each.
	deadline := time.Now().Add(10 * time.Second)
	merged := false
	for time.Now().Before(deadline) {
		if processes[0].logs.of("rate_policy_conflict") >= 1 && processes[1].logs.of("rate_policy_conflict") >= 1 {
			merged = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !merged {
		for _, p := range processes {
			t.Logf("%s conflicts=%d manifest: %+v", p.name, p.logs.of("rate_policy_conflict"), p.limits.RateManifest().Policies)
		}
		t.Fatal("the live manifests of the two processes did not merge into both limiters")
	}
	for _, p := range processes {
		manifest := p.limits.RateManifest()
		rate, burst := 0.0, 0
		for _, policy := range manifest.Policies {
			if policy.KeyTemplate == youtrack.WriteRateKey {
				rate, burst = policy.Rate, policy.Burst
			}
		}
		if rate != 1 || burst != 4 {
			t.Fatalf("%s enforces write policy %v/%d, want the stricter 1/4", p.name, rate, burst)
		}
		if got := p.logs.of("rate_policy_conflict"); got != 1 {
			t.Fatalf("%s logged %d rate_policy_conflict records, want exactly one", p.name, got)
		}
	}
	for _, p := range processes {
		count, refreshed, ok := p.feed.LiveInstances("youtrack")
		if !ok || count != 2 {
			t.Fatalf("%s registry view = %d live instances (ok %v), want 2", p.name, count, ok)
		}
		if time.Since(refreshed) > time.Minute {
			t.Fatalf("%s registry view refresh %s is stale", p.name, refreshed)
		}
		if _, _, ok := p.feed.LiveInstances("grafana"); ok {
			t.Fatal("the feed answered for another target")
		}
	}
}
