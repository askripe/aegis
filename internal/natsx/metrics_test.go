package natsx

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

type busCall struct {
	kind, a, b string
	n          uint64
	published  time.Time
	delivered  time.Time
	data       []byte
}

type recordingBusMetrics struct {
	mu    sync.Mutex
	calls []busCall
}

func (r *recordingBusMetrics) add(call busCall) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, call)
}

func (r *recordingBusMetrics) Published(subject string, data []byte) {
	r.add(busCall{kind: "published", a: subject, data: append([]byte(nil), data...)})
}

func (r *recordingBusMetrics) Consumed(consumer, outcome string) {
	r.add(busCall{kind: "consumed", a: consumer, b: outcome})
}

func (r *recordingBusMetrics) QueueWait(consumer string, n uint64, published, delivered time.Time) {
	r.add(busCall{kind: "queue", a: consumer, n: n, published: published, delivered: delivered})
}

func (r *recordingBusMetrics) HookAge(unit, hookAt string, finished time.Time) {
	r.add(busCall{kind: "hook", a: unit, b: hookAt, delivered: finished})
}

func (r *recordingBusMetrics) find(kind, a, b string) []busCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []busCall
	for _, call := range r.calls {
		if call.kind == kind && (a == "" || call.a == a) && (b == "" || call.b == b) {
			out = append(out, call)
		}
	}
	return out
}

func openMeteredTest(t *testing.T, role Role) (*Conn, *recordingBusMetrics) {
	t.Helper()
	recorder := &recordingBusMetrics{}
	c, _, _ := openV2Test(t, role, func(cfg *Config) { cfg.Metrics = recorder })
	return c, recorder
}

func TestOBS10_PublicationsAreCountedOnceWithoutDuplicates(t *testing.T) {
	c, recorder := openMeteredTest(t, RoleHost)
	publishV2(t, c, bus.Publication{Subject: "aegis.metrics.one", MsgID: "metrics:one", Data: []byte(`{"a":1}`)})
	duplicate := publishV2(t, c, bus.Publication{Subject: "aegis.metrics.one", MsgID: "metrics:one", Data: []byte(`{"a":1}`)})
	if !duplicate.Duplicate {
		t.Fatal("second publication was not a duplicate")
	}
	if _, err := c.Bus().Publish(context.Background(), "aegis.metrics.two", "metrics:two", []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if got := recorder.find("published", "aegis.metrics.one", ""); len(got) != 1 || string(got[0].data) != `{"a":1}` {
		t.Fatalf("published calls = %+v", got)
	}
	if got := recorder.find("published", "aegis.metrics.two", ""); len(got) != 1 {
		t.Fatalf("legacy-signature publication calls = %+v", got)
	}
	if _, err := c.BusV2().PublishMessage(context.Background(), bus.Publication{Subject: "outside.stream", MsgID: "x"}); err == nil {
		t.Fatal("publication outside the stream must fail")
	}
	if got := recorder.find("published", "outside.stream", ""); len(got) != 0 {
		t.Fatalf("failed publication was counted: %+v", got)
	}
}

func TestOBS9_10_SettlementQueueWaitAndHookAge(t *testing.T) {
	c, recorder := openMeteredTest(t, RoleHost)
	failures := map[string]int{}
	var mu sync.Mutex
	handled := make(chan string, 16)
	spec := bus.ConsumerSpec{
		Name: "proc-metrics", Subject: "aegis.metrics.>", AckWait: 300 * time.Millisecond, MaxDeliver: 2,
		NakDelay: 10 * time.Millisecond, Heartbeat: true, DeadLetterSubject: "aegis.dlq.proc.metrics",
	}
	consume(t, c, spec, func(_ context.Context, m bus.Message) error {
		mu.Lock()
		defer mu.Unlock()
		defer func() { handled <- m.Subject() }()
		switch m.Subject() {
		case "aegis.metrics.slow":
			time.Sleep(350 * time.Millisecond)
			return nil
		case "aegis.metrics.fail":
			failures[m.Subject()]++
			return errors.New("always fails")
		default:
			return nil
		}
	})
	hookAt := strconv.FormatInt(time.Now().Add(-2*time.Second).UnixMilli(), 10)
	publishV2(t, c, bus.Publication{Subject: "aegis.metrics.ok", MsgID: "metrics:ok", Data: []byte(`{}`), Headers: map[string]string{HookAtHeader: hookAt}})
	publishV2(t, c, bus.Publication{Subject: "aegis.metrics.fail", MsgID: "metrics:fail", Data: []byte(`{}`)})
	publishV2(t, c, bus.Publication{Subject: "aegis.metrics.slow", MsgID: "metrics:slow", Data: []byte(`{}`)})
	eventuallyWithin(t, "every delivery settled", func() bool {
		return len(recorder.find("consumed", "proc-metrics", "ack")) == 2 && len(recorder.find("consumed", "proc-metrics", "term")) == 1
	})
	if got := recorder.find("consumed", "proc-metrics", "nak"); len(got) != 1 {
		t.Fatalf("nak settlements = %+v, want one before the dead letter", got)
	}
	if got := recorder.find("consumed", "proc-metrics", "in_progress"); len(got) == 0 {
		t.Fatal("heartbeat InProgress was not counted")
	}
	queue := recorder.find("queue", "proc-metrics", "")
	if len(queue) != 4 {
		t.Fatalf("queue observations = %d, want one per delivery (4)", len(queue))
	}
	for _, call := range queue {
		if call.published.IsZero() || call.delivered.Before(call.published.Add(-time.Second)) {
			t.Fatalf("queue observation has no publication time: %+v", call)
		}
	}
	redelivered := 0
	for _, call := range queue {
		if call.n == 2 {
			redelivered++
		}
	}
	if redelivered != 1 {
		t.Fatalf("delivery counts = %+v, want one redelivery", queue)
	}
	hooks := recorder.find("hook", "metrics", "")
	if len(hooks) != 3 {
		t.Fatalf("hook age observations = %+v, want one per final settlement", hooks)
	}
	carried := recorder.find("hook", "metrics", hookAt)
	if len(carried) != 1 {
		t.Fatalf("hook header was not passed through: %+v", hooks)
	}
	if got := recorder.find("published", "aegis.dlq.proc.metrics", ""); len(got) != 1 {
		t.Fatalf("dead letter publication = %+v", got)
	}
}

func TestOBS10_FailureWithoutNakDelayIsANak(t *testing.T) {
	c, recorder := openMeteredTest(t, RoleHost)
	var calls sync.WaitGroup
	calls.Add(2)
	var once sync.Once
	consume(t, c, bus.ConsumerSpec{Name: "proc-nodelay", Subject: "aegis.nodelay", AckWait: 200 * time.Millisecond}, func(_ context.Context, _ bus.Message) error {
		failed := false
		once.Do(func() { failed = true })
		calls.Done()
		if failed {
			return errors.New("first attempt fails")
		}
		return nil
	})
	publishV2(t, c, bus.Publication{Subject: "aegis.nodelay", MsgID: "nodelay", Data: []byte(`{}`)})
	calls.Wait()
	eventuallyWithin(t, "ack after redelivery", func() bool { return len(recorder.find("consumed", "proc-nodelay", "ack")) == 1 })
	if got := recorder.find("consumed", "proc-nodelay", "nak"); len(got) != 1 {
		t.Fatalf("nak settlements = %+v", got)
	}
}

func TestOBS9_HookUnit(t *testing.T) {
	for _, tc := range []struct{ consumer, subject, want string }{
		{"stage-ingest", "aegis.in.alertmanager.notification", "ingest"},
		{"shadow-stage-ingest", "aegis.shadow.in.alertmanager.notification", "ingest"},
		{"proc-link", "aegis.alert", "link"},
		{"shadow-link", "aegis.shadow.alert", "link"},
		{"eff-dryrun", "aegis.shadow.cmd.youtrack.comment", "youtrack.comment"},
		{"eff-youtrack-comment", "aegis.cmd.youtrack.comment", "youtrack.comment"},
		{"proc-enrich", "aegis.cmd.proc.enrich", "enrich"},
		{"ticket_now", "aegis.ticket", "ticket_now"},
	} {
		if got := hookUnit(tc.consumer, tc.subject); got != tc.want {
			t.Errorf("hookUnit(%q, %q) = %q, want %q", tc.consumer, tc.subject, got, tc.want)
		}
	}
}

func TestOBS12_ConsumerCountsAndStoreSizes(t *testing.T) {
	c, _ := openMeteredTest(t, RoleHost)
	if _, err := c.js.CreateConsumer(context.Background(), "AEGIS", jetstream.ConsumerConfig{
		Durable: "proc-pending", FilterSubject: "aegis.pending", AckPolicy: jetstream.AckExplicitPolicy,
	}); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		publishV2(t, c, bus.Publication{Subject: "aegis.pending", MsgID: "pending:" + strconv.Itoa(i), Data: []byte(`{"n":1}`)})
	}
	counts, err := c.ConsumerCounts(context.Background(), "AEGIS", []string{"proc-pending", "proc-absent"})
	if err != nil {
		t.Fatal(err)
	}
	if len(counts) != 1 || counts[0] != (ConsumerCount{Consumer: "proc-pending", Pending: 3, AckPending: 0}) {
		t.Fatalf("consumer counts = %+v", counts)
	}
	if _, err := c.ConsumerCounts(context.Background(), "NO_STREAM", []string{"proc-pending"}); err == nil {
		t.Fatal("consumer info of an absent stream must fail")
	}
	if _, err := c.Data().Create(context.Background(), "ticket.SIZE-1", []byte(`{"link":"x"}`)); err != nil {
		t.Fatal(err)
	}
	sizes, err := c.StoreSizes(context.Background(), "AEGIS")
	if err != nil {
		t.Fatal(err)
	}
	byStore := map[string]StoreSize{}
	for _, size := range sizes {
		byStore[size.Store] = size
	}
	for _, want := range []string{"stream", "data", "records", "aegis_proc", "aegis_effects", "aegis_outbox", "aegis_timers", "aegis_locks", "aegis_registry", "aegis_catalog", "aegis_blobs"} {
		if _, ok := byStore[want]; !ok {
			t.Errorf("store %s missing from %+v", want, sizes)
		}
	}
	if _, ok := byStore["aegis_rate"]; ok {
		t.Error("the host does not ensure aegis_rate and must not report it")
	}
	if stream := byStore["stream"]; stream.Bytes <= 0 || stream.MaxBytes != configuredMaxBytes(Config{}, "stream") {
		t.Errorf("stream size = %+v", stream)
	}
	if data := byStore["data"]; data.Bytes <= 0 || data.MaxBytes <= 0 {
		t.Errorf("data size = %+v", data)
	}
	if _, err := c.StoreSizes(context.Background(), "NO_STREAM"); err == nil {
		t.Fatal("store sizes of an absent stream must fail")
	}
}

func TestOBS12_EffectorStoreSizesAndLabels(t *testing.T) {
	c, _ := openMeteredTest(t, RoleEffector)
	sizes, err := c.StoreSizes(context.Background(), "AEGIS")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, size := range sizes {
		got[size.Store] = true
	}
	for _, want := range []string{"stream", "aegis_effects", "aegis_locks", "aegis_rate", "aegis_registry", "aegis_catalog", "aegis_blobs"} {
		if !got[want] {
			t.Errorf("effector store %s missing from %+v", want, sizes)
		}
	}
	for kind, want := range map[string]string{"stream": "stream", "data": "data", "records": "records", "proc": "aegis_proc", "blobs": "aegis_blobs", "shadow_effects": ""} {
		if label := storeLabel(kind); label != want {
			t.Errorf("storeLabel(%q) = %q, want %q", kind, label, want)
		}
	}
	if maxBytes(-1) != 0 || maxBytes(7) != 7 {
		t.Fatal("unlimited store limit must be reported as zero")
	}
}
