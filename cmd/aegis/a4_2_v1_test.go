package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/core"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/limiter"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

// holdUnackedDeliveries creates the operation's consumer, publishes count
// commands to it and fetches them without acknowledging, so the consumer
// reports NumAckPending = count.
func holdUnackedDeliveries(t *testing.T, conn *natsx.Conn, spec effector.ConsumerSpec, count int, command func(int) effector.Command) {
	t.Helper()
	ctx := context.Background()
	if err := ensureEffectorConsumer(ctx, conn.JetStream(), "AEGIS", spec, true); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < count; i++ {
		encoded, err := effector.EncodeCommand(command(i))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.BusV2().PublishMessage(ctx, bus.Publication{Subject: spec.FilterSubject,
			MsgID: fmt.Sprintf("cmd:%s:%d", spec.Name, i), Data: encoded}); err != nil {
			t.Fatal(err)
		}
	}
	consumer, err := conn.JetStream().Consumer(ctx, "AEGIS", spec.Name)
	if err != nil {
		t.Fatal(err)
	}
	held := 0
	deadline := time.Now().Add(10 * time.Second)
	for held < count && time.Now().Before(deadline) {
		batch, err := consumer.Fetch(count-held, jetstream.FetchMaxWait(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		for range batch.Messages() {
			held++
		}
	}
	if held != count {
		t.Fatalf("fetched %d of %d deliveries", held, count)
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.NumAckPending != count {
		t.Fatalf("consumer %s ack pending = %d, want %d", spec.Name, info.NumAckPending, count)
	}
}

// TestF1044QueuedAheadOnTheProductionCompositions proves the owner answer E-70
// to blocker F-1043 (option (a) of D-204 with the recheck path, P-143; F-1044,
// F-980, F-981): with four commands of the same operation delivered and
// unacknowledged ahead of c7 on the operation's own durable, the waiting signal
// of c7 carries queued_ahead 4 on the production YouTrack and Grafana
// compositions (NumAckPending - 1, the delivery itself excluded; on the recheck
// path (EFC-19) nothing is subtracted).
func TestF1044QueuedAheadOnTheProductionCompositions(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	t.Run("YouTrack comment", func(t *testing.T) {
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
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
		defer upstream.Close()
		ytCfg := &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{},
			YouTrack: &config.YouTrackConfig{BaseURL: upstream.URL, Token: ytToken, Projects: []string{"ITI"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
		assembly, err := buildYouTrackEffector(conn, ytCfg, cfg.Registry, cfg.NATS.Stream, "yt-1", logger, zzObservability(t), nil)
		if err != nil {
			t.Fatal(err)
		}
		manifest := assembly.implementation.Manifest()
		spec := effector.OperationConsumerSpec("youtrack", "comment", manifest.Ops["comment"])
		holdUnackedDeliveries(t, conn, spec, 5, func(i int) effector.Command {
			return zzCommentCommand(fmt.Sprintf("c%d", i+3), nil)
		})
		reason := "http_429"
		zzSeedRateRecord(t, rate, "youtrack.write", limiter.BucketRecord{V: 1, TokensMilli: 4000, TSMS: time.Now().UnixMilli(),
			BlockUntilMS: time.Now().Add(1500 * time.Millisecond).UnixMilli(), BlockReason: &reason, RateMilli: 2000, Burst: 4, Writer: "yt-1"})
		delivery := newSettleDelivery(&settleLog{}, zzCommentCommand("c7", &effector.CommandOptions{WaitSignalAfterMS: 500}), 1)
		if err := assembly.handlers["comment"].Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, frame, present := zzWaitMessage(t, conn, "ticket")
		if !present {
			t.Fatal("no waiting signal on the stream")
		}
		if got := string(frame["queued_ahead"]); got != "4" {
			t.Fatalf("queued_ahead = %s, want 4; frame = %v", got, frame)
		}
	})

	t.Run("Grafana render", func(t *testing.T) {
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
			Grafana: &config.GrafanaConfig{BaseURL: upstream.URL, Token: "grafana-test-token"}}, cfg.Registry, "gf-1", logger, zzObservability(t))
		if err != nil {
			t.Fatal(err)
		}
		target := grafana.implementation.(*grafanaTarget)
		// buildV2Effector installs the reader for the production role.
		target.depth = newQueueDepthReader(conn, cfg.NATS.Stream, target.target)
		spec := effector.OperationConsumerSpec("grafana", "render_panel", target.Manifest().Ops["render_panel"])
		holdUnackedDeliveries(t, conn, spec, 5, func(i int) effector.Command {
			return zzRenderCommand(fmt.Sprintf("r%d", i+3), nil, "ticket")
		})
		reason := "http_429"
		zzSeedRateRecord(t, rate, "grafana.read", limiter.BucketRecord{V: 1, TokensMilli: 20000, TSMS: time.Now().UnixMilli(),
			BlockUntilMS: time.Now().Add(4 * time.Second).UnixMilli(), BlockReason: &reason, RateMilli: 10000, Burst: 20, Writer: "gf-1"})
		delivery := newSettleDelivery(&settleLog{}, zzRenderCommand("r7", nil, "ticket"), 1)
		if err := grafana.handlers["render_panel"].Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, frame, present := zzWaitMessage(t, conn, "ticket")
		if !present {
			t.Fatal("no waiting signal on the stream")
		}
		if got := string(frame["queued_ahead"]); got != "4" {
			t.Fatalf("queued_ahead = %s, want 4; frame = %v", got, frame)
		}
	})
}

// fakeConsumerCounter answers ConsumerCounts from a fixed value and counts the
// reads.
type fakeConsumerCounter struct {
	mu    sync.Mutex
	reads int
	count []natsx.ConsumerCount
	err   error
}

func (f *fakeConsumerCounter) ConsumerCounts(_ context.Context, _ string, names []string) ([]natsx.ConsumerCount, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	if f.err != nil {
		return nil, f.err
	}
	out := []natsx.ConsumerCount{}
	for _, count := range f.count {
		for _, name := range names {
			if count.Consumer == name {
				out = append(out, count)
			}
		}
	}
	return out, nil
}

// TestF1044QueueDepthReader pins the reader of the owner answer E-70 to blocker
// F-1043 (option (a) of D-204 with the recheck path, P-143): NumAckPending - 1
// of eff-<target>-<op>, never below 0, and on the recheck path (EFC-19) nothing
// is subtracted; a read reused for less than 5 s and read again after; a failed
// read or an absent durable gives null.
func TestF1044QueueDepthReader(t *testing.T) {
	clock := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	counter := &fakeConsumerCounter{count: []natsx.ConsumerCount{{Consumer: "eff-youtrack-comment", AckPending: 5}}}
	reader := newQueueDepthReader(counter, "AEGIS", "youtrack")
	reader.now = func() time.Time { return clock }
	ahead, at, ok := reader.Ahead(context.Background(), "comment", true)
	if !ok || ahead != 4 || !at.Equal(clock) {
		t.Fatalf("first read = %d %s %t, want 4 at %s", ahead, at, ok, clock)
	}
	counter.count[0].AckPending = 9
	clock = clock.Add(4 * time.Second)
	if ahead, _, ok := reader.Ahead(context.Background(), "comment", true); !ok || ahead != 4 || counter.reads != 1 {
		t.Fatalf("read within 5 s = %d %t after %d reads, want the cached 4 and one read", ahead, ok, counter.reads)
	}
	clock = clock.Add(time.Second)
	if ahead, at, ok := reader.Ahead(context.Background(), "comment", true); !ok || ahead != 8 || !at.Equal(clock) || counter.reads != 2 {
		t.Fatalf("read after 5 s = %d %s %t after %d reads, want a new read 8", ahead, at, ok, counter.reads)
	}
	if _, _, ok := reader.Ahead(context.Background(), "attach", true); ok {
		t.Fatal("an absent durable gave a value, want null")
	}
	counter.count = []natsx.ConsumerCount{{Consumer: "eff-youtrack-get_issue", AckPending: 0}}
	if ahead, _, ok := reader.Ahead(context.Background(), "get_issue", true); !ok || ahead != 0 {
		t.Fatalf("an empty consumer = %d %t, want 0", ahead, ok)
	}
	counter.err = errors.New("consumer info failed")
	clock = clock.Add(10 * time.Second)
	if _, _, ok := reader.Ahead(context.Background(), "comment", true); ok {
		t.Fatal("a failed read gave a value, want null")
	}
	var absent *queueDepthReader
	if _, _, ok := absent.Ahead(context.Background(), "comment", true); ok {
		t.Fatal("a target without a reader gave a value, want null")
	}
}

// TestF1042GrafanaOutputSchemas proves the Grafana half of the owner answer
// E-70 to blocker F-1041, option (c) of D-203, P-142: every Grafana-family
// operation publishes a typed output schema with properties and a required
// outcome, and the registry accepts it.
func TestF1042GrafanaOutputSchemas(t *testing.T) {
	for _, target := range []string{"grafana", "metrics", "logs", "alerts"} {
		for name, operation := range grafanaOperations(target) {
			schema := operation.OutputSchema
			properties, _ := schema["properties"].(map[string]any)
			if len(properties) < 3 || properties["outcome"] == nil {
				t.Fatalf("%s.%s output schema has no typed members: %v", target, name, schema)
			}
			if required, _ := schema["required"].([]any); len(required) < 1 || required[0] != "outcome" {
				t.Fatalf("%s.%s output schema required = %v, want outcome first", target, name, schema["required"])
			}
			if err := effector.ValidateSchemaDocument(schema); err != nil {
				t.Fatalf("%s.%s output schema invalid: %v", target, name, err)
			}
		}
	}
	manifest := registryManifest(effector.Manifest{V: 1, Target: "grafana", Version: "1", Instance: "gf-1",
		StartedAt: time.Now().UTC(), ReplicasMax: 3, Gates: map[string]string{}, Ops: grafanaOperations("grafana")})
	var decoded map[string]any
	if err := json.Unmarshal(manifest.Ops["render_panel"].OutputSchema, &decoded); err != nil {
		t.Fatal(err)
	}
	properties, _ := decoded["properties"].(map[string]any)
	for _, member := range []string{"outcome", "blob", "width", "height", "truncated"} {
		if properties[member] == nil {
			t.Fatalf("published render_panel output schema lacks %s: %v", member, decoded)
		}
	}
}

// TestF1070EffectorStopFinishesInFlightAttempt proves EFC-16 on the production
// effector role (F-1070): an attempt in flight when the process receives
// SIGTERM is not cancelled by the stop; it completes within attempt_timeout,
// its result reaches the caller and the delivery is acknowledged. A command
// published after the stop began is never executed.
func TestF1070EffectorStopFinishesInFlightAttempt(t *testing.T) {
	release := make(chan struct{})
	upstreamStarted := make(chan struct{}, 1)
	var firstCalls, secondCalls atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+ytToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch {
		case r.URL.Path == "/api/users/me":
			_, _ = io.WriteString(w, `{"login":"aegis-bot"}`)
		case r.URL.Path == "/api/admin/projects/SRE/customFields":
			_, _ = io.WriteString(w, `[{"field":{"name":"Aegis ID"}}]`)
		case r.URL.Path == "/api/issues/SRE-1":
			firstCalls.Add(1)
			select {
			case upstreamStarted <- struct{}{}:
			default:
			}
			<-release
			_, _ = io.WriteString(w, `{"id":"1-1","idReadable":"SRE-1","summary":"s","created":1700000000000,"resolved":null,"reporter":{"login":"aegis-bot"},"project":{"shortName":"SRE"},"customFields":[],"links":[]}`)
		case r.URL.Path == "/api/issues/SRE-2":
			secondCalls.Add(1)
			_, _ = io.WriteString(w, `{"id":"1-2","idReadable":"SRE-2","summary":"s","created":1700000000000,"resolved":null,"reporter":{"login":"aegis-bot"},"project":{"shortName":"SRE"},"customFields":[],"links":[]}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{}, YouTrack: &config.YouTrackConfig{BaseURL: upstream.URL, Token: ytToken, Projects: []string{"SRE"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
	checkConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer checkConn.Close()
	results := make(chan []byte, 8)
	if err := checkConn.Bus().Consume(context.Background(), bus.ConsumerSpec{Name: "f1070-results", Subject: "aegis.res.ticket"}, func(_ context.Context, message bus.Message) error {
		select {
		case results <- message.Data():
		default:
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	var output lockedBuf
	logger := slog.New(slog.NewJSONHandler(&output, nil))
	ctx, cancel := context.WithCancelCause(context.Background())
	result := make(chan error, 1)
	go func() { result <- runV2Roles(ctx, cfg, []config.Role{config.EffectorRole("youtrack")}, logger) }()
	waitAdminAddress(t, &output, "admin", result)
	registryStore, err := checkConn.Store(store.KindRegistry)
	if err != nil {
		t.Fatal(err)
	}
	waitCondition(t, 10*time.Second, func() bool {
		entries, err := store.List(context.Background(), registryStore, "eff.youtrack.")
		return err == nil && len(entries) == 1
	}, "the youtrack effector did not register")

	publish := func(cmdID, issue string) {
		now := time.Now().UTC()
		command := effector.Command{V: 1, Kind: "command", CmdID: cmdID, EffectKey: cmdID + "-effect", Corr: cmdID + "-corr",
			Target: "youtrack", Op: "get_issue", Caller: effector.Caller{Type: "ticket", PID: "f1070-pid", Slot: "read", Gen: 1},
			ReplyTo: "aegis.res.ticket", Args: map[string]any{"issue": issue},
			IssuedAt: now, NotAfter: now.Add(time.Hour), Retry: effector.Retry{MaxAttempts: 2, Backoff: 20 * time.Millisecond, BackoffMax: 100 * time.Millisecond}}
		encoded, err := effector.EncodeCommand(command)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := checkConn.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "aegis.cmd.youtrack.get_issue", MsgID: "cmd:" + cmdID, Data: encoded}); err != nil {
			t.Fatal(err)
		}
	}
	publish("f1070-first", "SRE-1")
	select {
	case <-upstreamStarted:
	case <-time.After(15 * time.Second):
		t.Fatalf("the attempt never reached the upstream: %s", output.String())
	}

	cancel(core.Stop{Signal: "SIGTERM"})
	publish("f1070-second", "SRE-2")
	time.Sleep(300 * time.Millisecond)
	close(release)
	if err := <-result; err != nil {
		t.Fatalf("effector SIGTERM returned %v, want nil; output=%s", err, output.String())
	}
	var answer effector.Result
	select {
	case data := <-results:
		if err := json.Unmarshal(data, &answer); err != nil {
			t.Fatalf("result %s: %v", data, err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("the in-flight attempt published no result; output=%s", output.String())
	}
	if answer.CmdID != "f1070-first" || answer.Status != effector.StatusOK || answer.Output["issue"] != "SRE-1" {
		t.Fatalf("result = %+v, want the completed first attempt", answer)
	}
	var consumer struct {
		NumAckPending int `json:"num_ack_pending"`
		NumPending    int `json:"num_pending"`
		AckFloor      struct {
			ConsumerSeq int `json:"consumer_seq"`
		} `json:"ack_floor"`
		Delivered struct {
			ConsumerSeq int `json:"consumer_seq"`
		} `json:"delivered"`
	}
	if err := server.JS("CONSUMER.INFO.AEGIS.eff-youtrack-get_issue", nil, &consumer); err != nil {
		t.Fatal(err)
	}
	if consumer.AckFloor.ConsumerSeq < 1 {
		t.Fatalf("consumer = %+v, want the finished first attempt acknowledged", consumer)
	}
	if firstCalls.Load() != 1 || secondCalls.Load() != 0 {
		t.Fatalf("upstream calls first=%d second=%d, want 1 and 0 (no attempt after the stop began)", firstCalls.Load(), secondCalls.Load())
	}
	if strings.Contains(output.String(), "f1070-second") {
		t.Fatalf("the command published after the stop began was handled: %s", output.String())
	}
}

// TestF1077EffectorFirstPullTimeoutFailsStart proves owner answer E-49 to
// F-997 (F-1077): an effector consumer whose first pull is not parked within
// the deadline makes startConsumer fail with "effector consumer did not park
// its first pull" - here the fetch gate stays closed because the role has not
// registered - and that start error makes the process exit 1.
func TestF1077EffectorFirstPullTimeoutFailsStart(t *testing.T) {
	previous := effectorFirstPullTimeout
	effectorFirstPullTimeout = 300 * time.Millisecond
	t.Cleanup(func() { effectorFirstPullTimeout = previous })
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer upstream.Close()
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", Operations: map[string]config.OperationConfig{}, YouTrack: &config.YouTrackConfig{BaseURL: upstream.URL, Token: ytToken, Projects: []string{"SRE"}, CreateGrace: 10 * time.Second, RepeatMax: 1}}
	service, closers, err := buildV2Effector(context.Background(), cfg, config.EffectorRole("youtrack"), "yt-f1077", slog.New(slog.DiscardHandler), zzObservability(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		for _, closeFn := range closers {
			closeFn()
		}
	}()
	role := service.(*effectorRole)
	manifest := role.implementation.Manifest()
	spec := effector.OperationConsumerSpec("youtrack", "get_issue", manifest.Ops["get_issue"])
	if err := ensureEffectorConsumer(context.Background(), role.conn.JetStream(), role.stream, spec, true); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	startErr := role.startConsumer(context.Background(), "get_issue", spec, role.handlers["get_issue"])
	elapsed := time.Since(started)
	stopCtx, cancelStop := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelStop()
	_ = role.Stop(stopCtx)
	if startErr == nil || startErr.Error() != "effector consumer did not park its first pull" {
		t.Fatalf("startConsumer = %v, want the first-pull timeout", startErr)
	}
	if elapsed < 300*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("startConsumer returned after %s, want about the 300 ms deadline", elapsed)
	}
	original := v2RoleRunner
	t.Cleanup(func() { v2RoleRunner = original })
	v2RoleRunner = func(context.Context, config.V2Config, []config.Role, *slog.Logger) error {
		return &host.StartError{Err: startErr}
	}
	if code := runV2RolesWithSignals(cfg, []config.Role{config.EffectorRole("youtrack")}, slog.New(slog.DiscardHandler)); code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
}
