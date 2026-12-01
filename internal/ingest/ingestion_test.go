package ingest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
	"github.com/oklog/ulid/v2"
)

const testReceived = "2026-11-24T10:00:00.123Z"

func TestING_9_AlertmanagerFanoutStage(t *testing.T) {
	t.Run("Host crashes after the record write", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, err := newTestStage(records, publisher)
		if err != nil {
			t.Fatal(err)
		}
		message := makeHook(t, 41, "am:crash", testReceived, []byte(`{"alerts":[{},{}]}`))
		var crashed atomic.Bool
		publisher.hook = func(_ context.Context, p bus.Publication, _ int) (bus.PublishResult, error, bool) {
			if strings.HasSuffix(p.MsgID, ":1") && crashed.CompareAndSwap(false, true) {
				return bus.PublishResult{}, errors.New("host crashed"), true
			}
			return bus.PublishResult{}, nil, false
		}
		if err := stage.Handle(context.Background(), message); err == nil {
			t.Fatal("crash delivery was acknowledged")
		}
		if records.count() != 1 || len(publisher.alerts()) != 1 {
			t.Fatalf("after crash records = %d events = %d", records.count(), len(publisher.alerts()))
		}
		publisher.hook = nil
		message.delivered = 2
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatalf("redelivery: %v", err)
		}
		key := RecordKey(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC), "am:crash", 41)
		if len(records.created) != 2 || len(records.reads) != 1 || !records.has(key) {
			t.Fatalf("redelivery did not compare existing record: creates %v reads %v", records.created, records.reads)
		}
		alerts := publisher.alerts()
		if len(alerts) != 2 {
			t.Fatalf("events after recovery = %d", len(alerts))
		}
		for i, event := range alerts {
			if err := requireMessageID(event, key, i); err != nil {
				t.Error(err)
			}
		}
	})

	t.Run("Shared durable and NATS-only consumer", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, err := newTestStage(records, publisher)
		if err != nil {
			t.Fatal(err)
		}
		// Stage.Consumer is the spec cmd/aegis passes as host.Options.Ingest.
		consumer := stage.Consumer()
		wantSpec := host.ConsumerSpec{
			Name: "stage-ingest", Subjects: []string{"aegis.in.alertmanager.notification"},
			Concurrency: 2, MaxAckPending: 32, MaxDeliver: -1, NakDelay: time.Millisecond,
		}
		if !reflect.DeepEqual(consumer.Spec, wantSpec) {
			t.Fatalf("consumer spec = %+v, want %+v", consumer.Spec, wantSpec)
		}
		if consumer.Handler == nil {
			t.Fatal("stage consumer has no handler")
		}
		// The host's consumer driver creates or joins the durable through the
		// NATS bus alone (its legacy path, the one the ingest consumer takes).
		driver := host.NewEffectConsumerDriver(nil, "AEGIS", publisher, nil, nil)
		if err := driver.Start(context.Background(), consumer.Spec, consumer.Handler); err != nil {
			t.Fatal(err)
		}
		wantBusSpec := bus.ConsumerSpec{
			Name: "stage-ingest", Subject: "aegis.in.alertmanager.notification",
			MaxAckPending: 32, Concurrency: 2, MaxDeliver: -1, NakDelay: time.Millisecond,
		}
		if !reflect.DeepEqual(publisher.spec, wantBusSpec) {
			t.Fatalf("durable spec = %+v, want %+v", publisher.spec, wantBusSpec)
		}
		if publisher.handler == nil {
			t.Fatal("stage did not join durable consumer")
		}
		if err := publisher.handler(context.Background(), makeHook(t, 3, "am:joined", testReceived, []byte(`{"alerts":[{}]}`))); err != nil {
			t.Fatalf("durable delivery: %v", err)
		}
		if records.count() != 1 || len(publisher.alerts()) != 1 {
			t.Fatalf("durable handler is not Stage.Handle: records %d events %d", records.count(), len(publisher.alerts()))
		}
		shadow, err := New(records, newMemoryStore(), publisher, Options{SubjectPrefix: "aegis.shadow.", Concurrency: 2, NakDelay: time.Millisecond}, nil)
		if err != nil {
			t.Fatal(err)
		}
		shadowSpec := shadow.Consumer().Spec
		if shadowSpec.Name != "shadow-stage-ingest" || !reflect.DeepEqual(shadowSpec.Subjects, []string{"aegis.in.alertmanager.notification"}) || shadowSpec.MaxAckPending != 32 || shadowSpec.MaxDeliver != -1 {
			t.Fatalf("shadow consumer spec = %+v", shadowSpec)
		}
		// HST-9: the host maps the declared subject once, at the composition
		// boundary, onto the shadow subject the shadow stage consumes.
		mapper, err := host.NewSubjectMapper(host.ShadowMode)
		if err != nil {
			t.Fatal(err)
		}
		if mapped, err := mapper.Subject(shadowSpec.Subjects[0]); err != nil || mapped != "aegis.shadow.in.alertmanager.notification" {
			t.Fatalf("shadow subject = %q, %v", mapped, err)
		}
		// Stage dependencies are exactly store.Store and bus.V2; there is no
		// upstream HTTP, credential, or non-NATS client in this path.
	})
}

func TestMOD_1_OneRecordPerAcceptedWebhook(t *testing.T) {
	t.Run("Retry to another replica", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 7, "am:same", testReceived, []byte(`{"alerts":[{}]}`))
		for range 2 {
			if err := stage.Handle(context.Background(), message); err != nil {
				t.Fatal(err)
			}
		}
		if records.count() != 1 || len(publisher.alerts()) != 1 {
			t.Fatalf("retry produced records %d events %d", records.count(), len(publisher.alerts()))
		}
	})

	t.Run("Accepted webhook", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		for _, sequence := range []uint64{8, 9} {
			message := makeHook(t, sequence, fmt.Sprintf("am:%d", sequence), testReceived, []byte(`{"alerts":[{}]}`))
			if err := stage.Handle(context.Background(), message); err != nil {
				t.Fatal(err)
			}
		}
		if records.count() != 2 || len(publisher.alerts()) != 2 {
			t.Fatalf("two stored hooks produced records %d events %d", records.count(), len(publisher.alerts()))
		}
	})

	t.Run("Concurrent redeliveries converge", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 10, "am:race", testReceived, []byte(`{"alerts":[{},{}]}`))
		var wg sync.WaitGroup
		errorsSeen := make(chan error, 12)
		for range 12 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := stage.Handle(context.Background(), message); err != nil {
					errorsSeen <- err
				}
			}()
		}
		wg.Wait()
		close(errorsSeen)
		for err := range errorsSeen {
			t.Errorf("concurrent delivery: %v", err)
		}
		if records.count() != 1 || len(publisher.alerts()) != 2 {
			t.Fatalf("race produced records %d events %d", records.count(), len(publisher.alerts()))
		}
	})
}

func TestMOD_2_RepeatedWebhooksRemainIndependent(t *testing.T) {
	t.Run("Identical body inside the window", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		// One sequence represents the single hook retained by ingress dedup.
		message := makeHook(t, 20, "am:repeat", testReceived, []byte(`{"alerts":[{}]}`))
		for range 2 {
			if err := stage.Handle(context.Background(), message); err != nil {
				t.Fatal(err)
			}
		}
		if records.count() != 1 || len(publisher.alerts()) != 1 {
			t.Fatalf("inside-window records/events = %d/%d", records.count(), len(publisher.alerts()))
		}
	})

	t.Run("Repeat notification hours later", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		body := []byte(`{"alerts":[{},{}]}`)
		inside := makeHook(t, 30, "am:repeat", testReceived, body)
		afterWindow := makeHook(t, 31, "am:repeat", testReceived, body)
		for _, message := range []*fakeMessage{inside, afterWindow} {
			if err := stage.Handle(context.Background(), message); err != nil {
				t.Fatal(err)
			}
		}
		if records.count() != 2 || len(publisher.alerts()) != 4 {
			t.Fatalf("post-window records/events = %d/%d", records.count(), len(publisher.alerts()))
		}
		received := time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC)
		first, second := RecordKey(received, "am:repeat", 30), RecordKey(received, "am:repeat", 31)
		if first == second {
			t.Fatal("stream sequence did not separate post-window record")
		}
		alerts := publisher.alerts()
		for i, event := range alerts {
			key := first
			index := i
			if i >= 2 {
				key = second
				index -= 2
			}
			if err := requireMessageID(event, key, index); err != nil {
				t.Error(err)
			}
		}
	})

	t.Run("Byte-identical repeat", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		body := []byte(`{"alerts":[{}]}`)
		first := makeHook(t, 35, "am:byte-identical", testReceived, body)
		second := makeHook(t, 36, "am:byte-identical", testReceived, body)
		for _, message := range []*fakeMessage{first, second} {
			if err := stage.Handle(context.Background(), message); err != nil {
				t.Fatal(err)
			}
		}
		received := time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC)
		firstKey := RecordKey(received, "am:byte-identical", 35)
		secondKey := RecordKey(received, "am:byte-identical", 36)
		alerts := publisher.alerts()
		if records.count() != 2 || firstKey == secondKey || len(alerts) != 2 || alerts[0].MsgID == alerts[1].MsgID {
			t.Fatalf("repeat keys/events are not independent: %q %q, %+v", firstKey, secondKey, alerts)
		}
	})
}

func TestMOD_3_RecordKeyAndIdentifier(t *testing.T) {
	t.Run("Same id on redelivery", func(t *testing.T) {
		received := time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC)
		first := RecordID(received, "am:deterministic", 987)
		second := RecordID(received, "am:deterministic", 987)
		if first != second {
			t.Fatalf("redelivery ids = %s / %s", first, second)
		}
		if other := RecordID(received, "am:deterministic", 988); other == first {
			t.Fatal("different stream sequence reused id")
		}
	})

	t.Run("Record key is generated and timestamp entropy are exact", func(t *testing.T) {
		received := time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC)
		key := RecordKey(received, "am:golden", 42)
		if !regexp.MustCompile(`^record\.[0-9A-HJKMNP-TV-Z]{26}$`).MatchString(key) {
			t.Fatalf("record key = %q", key)
		}
		id, err := ulid.Parse(strings.TrimPrefix(key, "record."))
		if err != nil {
			t.Fatal(err)
		}
		if id.Time() != ulid.Timestamp(received) {
			t.Fatalf("ULID time = %d, want %d", id.Time(), ulid.Timestamp(received))
		}
		digest := sha256.Sum256([]byte("am:golden\n42"))
		if !bytes.Equal(id.Entropy(), digest[:10]) {
			t.Fatalf("ULID entropy = %x, want %x", id.Entropy(), digest[:10])
		}

		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 42, "am:golden", testReceived, []byte(`{"alerts":[]}`))
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatal(err)
		}
		record, err := decodeRecord(records.value(key))
		if err != nil || record.ReceivedAt != testReceived {
			t.Fatalf("stored received_at = %q, err %v", record.ReceivedAt, err)
		}
	})

	t.Run("ULID timestamp boundaries and malformed stored time", func(t *testing.T) {
		for _, milliseconds := range []int64{0, int64(ulid.MaxTime())} {
			received := time.UnixMilli(milliseconds).UTC()
			id, err := ulid.Parse(RecordID(received, "am:boundary", 43))
			if err != nil || id.Time() != uint64(milliseconds) {
				t.Errorf("timestamp %d produced time %d, err %v", milliseconds, id.Time(), err)
			}
		}

		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 44, "am:pre-epoch", "0000-01-01T00:00:00.000Z", []byte(`{"alerts":[{}]}`))
		var handleErr error
		func() {
			defer func() {
				if recovered := recover(); recovered != nil {
					t.Errorf("pre-epoch hook panicked instead of failing delivery: %v", recovered)
				}
			}()
			handleErr = stage.Handle(context.Background(), message)
		}()
		if handleErr == nil {
			t.Error("pre-epoch hook was acknowledged despite its unrepresentable ULID timestamp")
		}
		if records.count() != 0 || len(publisher.attempts) != 0 {
			t.Errorf("invalid timestamp produced records/publications: %d/%d", records.count(), len(publisher.attempts))
		}
	})
}

func TestMOD_4_CollisionRetry(t *testing.T) {
	t.Run("Previous execution wrote the record", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 50, "am:existing", testReceived, []byte(`{"alerts":[{}]}`))
		key := RecordKey(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC), "am:existing", 50)
		existing, _ := json.Marshal(Record{ID: key[7:], ReceivedAt: testReceived, Path: AlertPath, Body: json.RawMessage(` { "alerts" : [ {} ] } `)})
		records.putExisting(key, existing)
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatalf("equal existing record was treated as collision: %v", err)
		}
		if len(publisher.alerts()) != 1 || len(publisher.deadLetters()) != 0 {
			t.Fatalf("recovery events/DLQ = %d/%d", len(publisher.alerts()), len(publisher.deadLetters()))
		}
	})

	t.Run("Two consecutive collisions", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			body       string
			receivedAt string
		}{{"different body", `{"alerts":[{"different":true}]}`, testReceived}, {"different received_at", `{"alerts":[{}]}`, "2026-11-24T10:00:00.124Z"}} {
			t.Run(tc.name, func(t *testing.T) {
				var logs bytes.Buffer
				records, publisher := newMemoryStore(), newStageBus()
				stage, err := New(records, newMemoryStore(), publisher, Options{}, slog.New(slog.NewJSONHandler(&logs, nil)))
				if err != nil {
					t.Fatal(err)
				}
				message := makeHook(t, 51, "am:collision", testReceived, []byte(`{"alerts":[{}]}`))
				key := RecordKey(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC), "am:collision", 51)
				existing, _ := json.Marshal(Record{ID: key[7:], ReceivedAt: tc.receivedAt, Path: AlertPath, Body: json.RawMessage(tc.body)})
				records.putExisting(key, existing)
				if err := stage.Handle(context.Background(), message); !errors.Is(err, ErrTerminated) {
					t.Fatalf("terminal collision = %v, want ErrTerminated (AckTerm)", err)
				}
				if len(publisher.alerts()) != 0 {
					t.Fatal("collision published alert event")
				}
				dead := publisher.deadLetters()
				if len(dead) != 1 || dead[0].MsgID != "dlq:seq:51" || !bytes.Equal(dead[0].Data, message.data) {
					t.Fatalf("dead letter = %+v", dead)
				}
				if !strings.Contains(logs.String(), `"msg":"record collision"`) {
					t.Fatalf("collision log = %s", logs.String())
				}
			})
		}
	})

	t.Run("Dead-letter PubAck loss is safe on redelivery", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 53, "am:dlq-ack-loss", testReceived, []byte(`{"alerts":[{}]}`))
		key := RecordKey(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC), "am:dlq-ack-loss", 53)
		existing, _ := json.Marshal(Record{ID: key[7:], ReceivedAt: testReceived, Path: AlertPath, Body: json.RawMessage(`{"alerts":[{"different":true}]}`)})
		records.putExisting(key, existing)
		var lost atomic.Bool
		publisher.hook = func(_ context.Context, p bus.Publication, _ int) (bus.PublishResult, error, bool) {
			if p.Subject == "aegis.dlq.stage.ingest" && lost.CompareAndSwap(false, true) {
				result := publisher.persist(p)
				return result, context.DeadlineExceeded, true
			}
			return bus.PublishResult{}, nil, false
		}
		if err := stage.Handle(context.Background(), message); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("lost DLQ acknowledgement = %v", err)
		}
		if err := stage.Handle(context.Background(), message); !errors.Is(err, ErrTerminated) {
			t.Fatalf("DLQ redelivery = %v, want ErrTerminated after the deduplicated dead letter", err)
		}
		_, attempts := publisher.snapshot()
		if len(publisher.alerts()) != 0 || len(publisher.deadLetters()) != 1 || len(attempts) != 2 || attempts[0].MsgID != "dlq:seq:53" || attempts[1].MsgID != "dlq:seq:53" {
			t.Fatalf("DLQ recovery alerts/dead letters/attempts = %d/%d/%d", len(publisher.alerts()), len(publisher.deadLetters()), len(attempts))
		}
	})

	t.Run("Distinct large integer bodies cannot compare equal", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 52, "am:number-collision", testReceived, []byte(`{"alerts":[{}],"n":9007199254740993}`))
		key := RecordKey(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC), "am:number-collision", 52)
		existing, _ := json.Marshal(Record{ID: key[7:], ReceivedAt: testReceived, Path: AlertPath, Body: json.RawMessage(`{"alerts":[{}],"n":9007199254740992}`)})
		records.putExisting(key, existing)
		if err := stage.Handle(context.Background(), message); !errors.Is(err, ErrTerminated) {
			t.Fatalf("numeric collision = %v, want ErrTerminated (AckTerm)", err)
		}
		if len(publisher.alerts()) != 0 || len(publisher.deadLetters()) != 1 {
			t.Fatalf("distinct JSON numbers merged: alerts %d, dead letters %d", len(publisher.alerts()), len(publisher.deadLetters()))
		}
	})

	t.Run("JSON number comparison is exact without power expansion", func(t *testing.T) {
		for _, pair := range [][2]string{{"1", "1.0"}, {"1", "10e-1"}, {"0", "-0.0"}, {"1000", "1e3"}, {"9007199254740993", "9007199254740993.0"}, {"1e1000000000", "10e999999999"}} {
			if !equalJSONValue(json.Number(pair[0]), json.Number(pair[1])) {
				t.Errorf("equivalent JSON numbers %q and %q compared unequal", pair[0], pair[1])
			}
		}
		for _, pair := range [][2]string{{"9007199254740992", "9007199254740993"}, {"1e1000000000", "1e999999999"}, {"1", "-1"}} {
			if equalJSONValue(json.Number(pair[0]), json.Number(pair[1])) {
				t.Errorf("distinct JSON numbers %q and %q compared equal", pair[0], pair[1])
			}
		}
	})
}

func TestMOD_12_RecordStoreFailure(t *testing.T) {
	t.Run("Store timeout before commit", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		records.create = func(context.Context, string, []byte, int) (uint64, error, bool) {
			return 0, context.DeadlineExceeded, true
		}
		message := makeHook(t, 60, "am:timeout", testReceived, []byte(`{"alerts":[{}]}`))
		if err := stage.Handle(context.Background(), message); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("timeout = %v", err)
		}
		if len(publisher.attempts) != 0 || records.count() != 0 {
			t.Fatalf("timeout attempts/events = %d records = %d", len(publisher.attempts), records.count())
		}
		records.create = nil
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatal(err)
		}
		if records.count() != 1 || len(publisher.alerts()) != 1 {
			t.Fatal("retry did not converge")
		}
	})

	t.Run("Timed-out write reached storage", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		var once atomic.Bool
		records.create = func(_ context.Context, key string, value []byte, _ int) (uint64, error, bool) {
			if once.CompareAndSwap(false, true) {
				records.putExisting(key, value)
				return 0, context.DeadlineExceeded, true
			}
			return 0, nil, false
		}
		message := makeHook(t, 61, "am:timeout-commit", testReceived, []byte(`{"alerts":[{}]}`))
		if err := stage.Handle(context.Background(), message); err == nil {
			t.Fatal("ambiguous timeout acknowledged")
		}
		if len(publisher.alerts()) != 0 {
			t.Fatal("event published before record outcome known")
		}
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatal(err)
		}
		if records.count() != 1 || len(publisher.alerts()) != 1 {
			t.Fatalf("committed timeout duplicates = %d records %d events", records.count(), len(publisher.alerts()))
		}
	})

	t.Run("Store returns an error", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		records.create = func(context.Context, string, []byte, int) (uint64, error, bool) {
			return 0, errStageStore, true
		}
		message := makeHook(t, 62, "am:failure", testReceived, []byte(`{"alerts":[{},{}]}`))
		if err := stage.Handle(context.Background(), message); !errors.Is(err, errStageStore) {
			t.Fatalf("store failure = %v", err)
		}
		if len(publisher.attempts) != 0 {
			t.Fatalf("store failure attempted %d publications", len(publisher.attempts))
		}
	})

	t.Run("Existing-record read failure retries before fan-out", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 63, "am:read-failure", testReceived, []byte(`{"alerts":[{}]}`))
		key := RecordKey(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC), "am:read-failure", 63)
		existing, _ := json.Marshal(Record{ID: key[7:], ReceivedAt: testReceived, Path: AlertPath, Body: json.RawMessage(`{"alerts":[{}]}`)})
		records.putExisting(key, existing)
		var failRead atomic.Bool
		failRead.Store(true)
		records.get = func(context.Context, string, int) (store.Entry, error, bool) {
			if failRead.CompareAndSwap(true, false) {
				return store.Entry{}, errStageStore, true
			}
			return store.Entry{}, nil, false
		}
		if err := stage.Handle(context.Background(), message); !errors.Is(err, errStageStore) {
			t.Fatalf("existing-record read failure = %v", err)
		}
		if len(publisher.attempts) != 0 {
			t.Fatal("event publication followed an unresolved existing record")
		}
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatalf("redelivery after read recovery: %v", err)
		}
		if records.count() != 1 || len(publisher.alerts()) != 1 || len(records.reads) != 2 {
			t.Fatalf("read recovery records/events/reads = %d/%d/%d", records.count(), len(publisher.alerts()), len(records.reads))
		}
	})
}

func TestMOD_18_PersistBeforePublishOrdering(t *testing.T) {
	t.Run("Ordering", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 70, "am:order", testReceived, []byte(`{"alerts":[{},{}]}`))
		key := RecordKey(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC), "am:order", 70)
		publisher.hook = func(_ context.Context, _ bus.Publication, _ int) (bus.PublishResult, error, bool) {
			if !records.has(key) {
				t.Error("event published before record write was acknowledged")
			}
			return bus.PublishResult{}, nil, false
		}
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatal(err)
		}
		id := key[7:]
		want := []string{
			"create:start:" + key, "create:ack:" + key,
			"publish:start:alertmanager:" + id + ":0", "publish:ack:alertmanager:" + id + ":0",
			"publish:start:alertmanager:" + id + ":1", "publish:ack:alertmanager:" + id + ":1",
		}
		got := append(append([]string{}, records.operations...), publisher.operations...)
		// Each component has its own log; publication callbacks above prove the
		// record barrier, while these sequences prove per-index PubAck ordering.
		if len(records.operations) != 2 || strings.Join(records.operations, ",") != strings.Join(want[:2], ",") {
			t.Fatalf("record operations = %v", records.operations)
		}
		if strings.Join(publisher.operations, ",") != strings.Join(want[2:], ",") {
			t.Fatalf("event operations = %v (combined %v)", publisher.operations, got)
		}
	})

	t.Run("Multi-alert request", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 72, "am:multi", testReceived, []byte(`{"alerts":[{},{},{}]}`))
		key := RecordKey(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC), "am:multi", 72)
		publisher.hook = func(_ context.Context, _ bus.Publication, _ int) (bus.PublishResult, error, bool) {
			if !records.has(key) {
				t.Error("record absent at alert publication")
			}
			return bus.PublishResult{}, nil, false
		}
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatal(err)
		}
		alerts := publisher.alerts()
		if len(alerts) != 3 {
			t.Fatalf("multi-alert events = %d", len(alerts))
		}
		for index, event := range alerts {
			if err := requireMessageID(event, key, index); err != nil {
				t.Error(err)
			}
		}
	})

	t.Run("Blocked first PubAck prevents second publication", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 71, "am:block", testReceived, []byte(`{"alerts":[{},{}]}`))
		started, release := make(chan struct{}), make(chan struct{})
		publisher.hook = func(ctx context.Context, p bus.Publication, _ int) (bus.PublishResult, error, bool) {
			if strings.HasSuffix(p.MsgID, ":0") {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
					return bus.PublishResult{}, ctx.Err(), true
				}
			}
			return bus.PublishResult{}, nil, false
		}
		done := make(chan error, 1)
		go func() { done <- stage.Handle(context.Background(), message) }()
		<-started
		publisher.mu.Lock()
		attempts := len(publisher.attempts)
		publisher.mu.Unlock()
		if attempts != 1 {
			t.Fatalf("event 1 started before event 0 acknowledgement: %d attempts", attempts)
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if len(publisher.alerts()) != 2 {
			t.Fatal("serial fan-out did not finish")
		}
	})
}

func TestMOD_19_ZeroAlertSuccess(t *testing.T) {
	t.Run("Missing alerts", func(t *testing.T) {
		for _, body := range []string{`{}`, `{"alerts":null}`, `{"alerts":{}}`, `{"alerts":[]}`, `{"alerts":"not-array"}`} {
			t.Run(body, func(t *testing.T) {
				records, publisher := newMemoryStore(), newStageBus()
				stage, _ := newTestStage(records, publisher)
				message := makeHook(t, 80, "am:zero", testReceived, []byte(body))
				if err := stage.Handle(context.Background(), message); err != nil {
					t.Fatalf("zero-alert delivery NAKed: %v", err)
				}
				if records.count() != 1 || len(publisher.attempts) != 0 {
					t.Fatalf("zero-alert records/events = %d/%d", records.count(), len(publisher.attempts))
				}
			})
		}
	})

	t.Run("Last duplicate alerts member wins", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 81, "am:duplicate-member", testReceived, []byte(`{"alerts":[{},{}],"alerts":[]}`))
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatal(err)
		}
		if records.count() != 1 || len(publisher.alerts()) != 0 {
			t.Fatal("last duplicate alerts member did not determine count")
		}
	})
}

func TestMOD_20_EventPublicationFailure(t *testing.T) {
	t.Run("Second event fails", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 90, "am:event-failure", testReceived, []byte(`{"alerts":[{},{},{}]}`))
		var failed atomic.Bool
		publisher.hook = func(_ context.Context, p bus.Publication, _ int) (bus.PublishResult, error, bool) {
			if strings.HasSuffix(p.MsgID, ":1") && failed.CompareAndSwap(false, true) {
				return bus.PublishResult{}, errors.New("publish failed"), true
			}
			return bus.PublishResult{}, nil, false
		}
		if err := stage.Handle(context.Background(), message); err == nil {
			t.Fatal("failed middle event was acknowledged")
		}
		if records.count() != 1 || len(publisher.alerts()) != 1 {
			t.Fatalf("retained writes = %d records %d events", records.count(), len(publisher.alerts()))
		}
		_, attempts := publisher.snapshot()
		if len(attempts) != 2 || !strings.HasSuffix(attempts[1].MsgID, ":1") {
			t.Fatalf("later event was attempted after failure: %+v", attempts)
		}
		publisher.hook = nil
		message.delivered++
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatalf("redelivery: %v", err)
		}
		alerts := publisher.alerts()
		if len(alerts) != 3 {
			t.Fatalf("event set after redelivery = %d", len(alerts))
		}
		key := RecordKey(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC), "am:event-failure", 90)
		for i, event := range alerts {
			if err := requireMessageID(event, key, i); err != nil {
				t.Error(err)
			}
		}
	})

	t.Run("Middle event fails", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 91, "am:middle-failure", testReceived, []byte(`{"alerts":[{},{},{}]}`))
		publisher.hook = func(_ context.Context, p bus.Publication, _ int) (bus.PublishResult, error, bool) {
			if strings.HasSuffix(p.MsgID, ":1") {
				return bus.PublishResult{}, errors.New("middle publish failed"), true
			}
			return bus.PublishResult{}, nil, false
		}
		if err := stage.Handle(context.Background(), message); err == nil {
			t.Fatal("middle failure did not request redelivery")
		}
		_, attempts := publisher.snapshot()
		if records.count() != 1 || len(publisher.alerts()) != 1 || len(attempts) != 2 {
			t.Fatalf("failure did not retain only prior writes: records %d events %d attempts %d", records.count(), len(publisher.alerts()), len(attempts))
		}
	})

	t.Run("Middle event PubAck lost after storage", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 92, "am:lost-event-ack", testReceived, []byte(`{"alerts":[{},{},{}]}`))
		var lost atomic.Bool
		publisher.hook = func(_ context.Context, p bus.Publication, _ int) (bus.PublishResult, error, bool) {
			if strings.HasSuffix(p.MsgID, ":1") && lost.CompareAndSwap(false, true) {
				result := publisher.persist(p)
				return result, context.DeadlineExceeded, true
			}
			return bus.PublishResult{}, nil, false
		}
		if err := stage.Handle(context.Background(), message); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("lost event acknowledgement = %v", err)
		}
		_, firstAttempts := publisher.snapshot()
		if len(firstAttempts) != 2 || len(publisher.alerts()) != 2 {
			t.Fatalf("failure did not stop after stored event 1: attempts %+v", firstAttempts)
		}
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatalf("redelivery after stored event acknowledgement loss: %v", err)
		}
		stored, attempts := publisher.snapshot()
		if len(stored) != 3 || len(attempts) != 3 {
			t.Fatalf("recovered event set/attempts = %d/%d, want 3/3", len(stored), len(attempts))
		}
		if stored[1].Trace.Traceparent != firstAttempts[1].Trace.Traceparent {
			t.Fatal("deduplicated event 1 replaced its first trace")
		}
		key := RecordKey(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC), "am:lost-event-ack", 92)
		for index, event := range stored {
			if err := requireMessageID(event, key, index); err != nil {
				t.Error(err)
			}
		}
	})
}

func TestMOD_23_TraceContextThroughIngestStage(t *testing.T) {
	t.Run("Alert events in the hook trace", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 100, "am:trace", testReceived, []byte(`{"alerts":[{},{}]}`))
		message.trace = bus.TraceContext{Traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", Tracestate: "vendor=value"}
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatal(err)
		}
		alerts := publisher.alerts()
		if len(alerts) != 2 {
			t.Fatal("missing events")
		}
		spanIDs := map[string]bool{}
		for _, event := range alerts {
			if event.Trace.TraceID() != message.trace.TraceID() || event.Trace.Tracestate != "vendor=value" {
				t.Errorf("event trace = %+v", event.Trace)
			}
			parts := strings.Split(event.Trace.Traceparent, "-")
			spanIDs[parts[2]] = true
			if parts[2] == "00f067aa0ba902b7" {
				t.Error("stage did not create a child span")
			}
		}
		if len(spanIDs) != 1 {
			t.Errorf("events were not published by one stage span: %v", spanIDs)
		}
	})

	t.Run("Export-disabled stage span is a hook child", func(t *testing.T) {
		runtime, err := telemetry.New(context.Background(), telemetry.Options{Config: telemetry.Config{Exporter: "none", Protocol: "grpc", SampleRatio: 1, ServiceName: "aegis"}, Kind: "host", InstanceID: "host-test"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = runtime.Shutdown(context.Background()) })
		records, publisher := newMemoryStore(), newStageBus()
		stage, err := New(records, newMemoryStore(), publisher, Options{Telemetry: runtime}, nil)
		if err != nil {
			t.Fatal(err)
		}
		message := makeHook(t, 103, "am:telemetry", testReceived, []byte(`{"alerts":[{}]}`))
		message.trace = bus.TraceContext{Traceparent: "00-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb-bbbbbbbbbbbbbbbb-01", Tracestate: "vendor=value"}
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatal(err)
		}
		trace := publisher.alerts()[0].Trace
		if trace.TraceID() != strings.Repeat("b", 32) || trace.Traceparent == message.trace.Traceparent || trace.Tracestate != "vendor=value" {
			t.Fatalf("stage telemetry context = %+v", trace)
		}
	})

	t.Run("Redelivery and duplicate event retain stored trace", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 101, "am:redelivery-trace", testReceived, []byte(`{"alerts":[{},{}]}`))
		message.trace = bus.TraceContext{Traceparent: "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-aaaaaaaaaaaaaaaa-01"}
		var failed atomic.Bool
		publisher.hook = func(_ context.Context, p bus.Publication, _ int) (bus.PublishResult, error, bool) {
			if strings.HasSuffix(p.MsgID, ":1") && failed.CompareAndSwap(false, true) {
				return bus.PublishResult{}, errors.New("lost event acknowledgement"), true
			}
			return bus.PublishResult{}, nil, false
		}
		if err := stage.Handle(context.Background(), message); err == nil {
			t.Fatal("first delivery unexpectedly succeeded")
		}
		_, firstAttempts := publisher.snapshot()
		firstTrace := firstAttempts[0].Trace.Traceparent
		publisher.hook = nil
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatal(err)
		}
		stored, attempts := publisher.snapshot()
		if attempts[2].Trace.TraceID() != message.trace.TraceID() {
			t.Fatalf("redelivery trace = %+v", attempts[2].Trace)
		}
		if stored[0].Trace.Traceparent != firstTrace {
			t.Fatal("duplicate event replaced first publication headers")
		}
	})

	t.Run("Legacy message starts a new trace", func(t *testing.T) {
		records, publisher := newMemoryStore(), newStageBus()
		stage, _ := newTestStage(records, publisher)
		message := makeHook(t, 102, "am:legacy", testReceived, []byte(`{"alerts":[{}]}`))
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatal(err)
		}
		if trace := publisher.alerts()[0].Trace; !bus.ValidTraceparent(trace.Traceparent) || trace.TraceID() == "" {
			t.Fatalf("legacy trace = %+v", trace)
		}
	})

	t.Run("Malformed stored trace is replaced without rejection or disclosure", func(t *testing.T) {
		var logs bytes.Buffer
		records, publisher := newMemoryStore(), newStageBus()
		stage, err := New(records, newMemoryStore(), publisher, Options{}, slog.New(slog.NewJSONHandler(&logs, nil)))
		if err != nil {
			t.Fatal(err)
		}
		message := makeHook(t, 104, "am:malformed-trace", testReceived, []byte(`{"alerts":[{}]}`))
		message.trace = bus.TraceContext{Traceparent: "secret-malformed-trace", Tracestate: "secret-state"}
		if err := stage.Handle(context.Background(), message); err != nil {
			t.Fatalf("malformed stored trace rejected hook: %v", err)
		}
		if len(publisher.alerts()) != 1 {
			t.Fatalf("malformed trace produced %d events, want one", len(publisher.alerts()))
		}
		trace := publisher.alerts()[0].Trace
		if !bus.ValidTraceparent(trace.Traceparent) || trace.TraceID() == "" || trace.Tracestate != "" {
			t.Fatalf("malformed parent was not replaced by a clean root: %+v", trace)
		}
		if strings.Contains(logs.String(), "secret-malformed-trace") || strings.Contains(logs.String(), "secret-state") {
			t.Fatalf("malformed trace value reached logs: %s", logs.String())
		}
	})
}

func TestRecordValueSchemaAndEventPayloadBoundaries(t *testing.T) {
	records, publisher := newMemoryStore(), newStageBus()
	stage, _ := newTestStage(records, publisher)
	body := []byte(`{"alerts":[{"labels":{"secret-label":"body-only"}}],"extra":1}`)
	message := makeHook(t, 110, "am:schema", testReceived, body)
	if err := stage.Handle(context.Background(), message); err != nil {
		t.Fatal(err)
	}
	key := RecordKey(time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC), "am:schema", 110)
	var stored map[string]json.RawMessage
	if err := json.Unmarshal(records.value(key), &stored); err != nil {
		t.Fatal(err)
	}
	if len(stored) != 4 || stored["id"] == nil || stored["received_at"] == nil || stored["path"] == nil || stored["body"] == nil {
		t.Fatalf("record schema = %v", stored)
	}
	var event map[string]any
	if err := json.Unmarshal(publisher.alerts()[0].Data, &event); err != nil {
		t.Fatal(err)
	}
	labels, _ := event["labels"].(map[string]any)
	if len(event) != 4 || event["schema_version"] != float64(2) || event["record"] != key || event["alert"] != float64(0) || len(labels) != 1 || labels["secret-label"] != "body-only" {
		t.Fatalf("event schema = %v", event)
	}
	if bytes.Contains(publisher.alerts()[0].Data, []byte("extra")) {
		t.Fatal("non-alert notification member copied into event payload")
	}
}
