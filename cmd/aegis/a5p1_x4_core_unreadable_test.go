package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/nats-io/nats.go/jetstream"
)

// TestF1150CoreTargetDeliveryWithoutMetadataTerminated proves the rule of
// D-233 (owner answer E-72 to blocker F-1146, P-153) on the host core-target
// path (F-1150): the store.get core consumer, started through
// coreTargetService.startConsumer, receives three commands, the second of
// them without readable JetStream metadata. That delivery is terminated once
// and logged once as ERROR `consumer message without metadata` naming the
// consumer and the subject, it is never handled, the two others are handled
// and acknowledged, and no WARN `core consumer pull failed` is written. The
// record comes from the logger startConsumer hands to the source, so a core
// target without it fails here.
func TestF1150CoreTargetDeliveryWithoutMetadataTerminated(t *testing.T) {
	seen := &atomic.Int64{}
	badCh := make(chan *unreadableMsg, 4)
	previous := sourceConsumerHook
	sourceConsumerHook = func(consumer jetstream.Consumer) jetstream.Consumer {
		return unreadableSecondConsumer{Consumer: consumer, seen: seen, bad: badCh}
	}
	t.Cleanup(func() { sourceConsumerHook = previous })
	conn, spec, registryMetrics := coreDrainSetup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	logs := &recordingHandler{}
	work, workCancel := context.WithCancelCause(context.Background())
	service := &coreTargetService{conn: conn, stream: "AEGIS", logger: slog.New(logs),
		workers: make(map[string]context.CancelFunc), workerErrors: make(chan error, 1), metrics: registryMetrics.Role("host")}
	service.SetWork(work)
	var mu sync.Mutex
	handled := map[int]int{}
	var acked atomic.Int64
	handler := funcHandler(func(ctx context.Context, delivery effector.Delivery) error {
		var body struct {
			N int `json:"n"`
		}
		if err := json.Unmarshal(delivery.Data(), &body); err != nil {
			return err
		}
		mu.Lock()
		handled[body.N]++
		mu.Unlock()
		if err := delivery.Ack(context.WithoutCancel(ctx)); err != nil {
			return err
		}
		acked.Add(1)
		return nil
	})
	defer service.Stop()
	defer workCancel(nil)
	if err := service.startConsumer(ctx, spec, handler); err != nil {
		t.Fatal(err)
	}
	for n := 0; n < 3; n++ {
		if _, err := conn.JetStream().Publish(ctx, spec.FilterSubject, []byte(fmt.Sprintf(`{"n":%d}`, n))); err != nil {
			t.Fatal(err)
		}
	}
	waitCondition(t, 5*time.Second, func() bool { return acked.Load() == 2 },
		"the two good deliveries were not handled and acknowledged")
	var bad *unreadableMsg
	select {
	case bad = <-badCh:
	case <-time.After(5 * time.Second):
		t.Fatal("no delivery was replaced by one without metadata")
	}
	waitCondition(t, 5*time.Second, func() bool {
		count, _ := logs.countRecords("consumer message without metadata", slog.LevelError)
		return count == 1
	}, "the core-target delivery without metadata was not logged")
	if bad.terms.Load() != 1 || bad.naks.Load() != 0 {
		t.Fatalf("bad delivery terms=%d naks=%d, want 1 and 0", bad.terms.Load(), bad.naks.Load())
	}
	_, records := logs.countRecords("consumer message without metadata", slog.LevelError)
	if recordAttr(records[0], "consumer") != spec.Name || recordAttr(records[0], "subject") != spec.FilterSubject {
		t.Fatalf("record %v, want consumer %q and subject %q", records[0], spec.Name, spec.FilterSubject)
	}
	mu.Lock()
	if handled[0] != 1 || handled[2] != 1 || handled[1] != 0 {
		mu.Unlock()
		t.Fatalf("handled %v, want n=0 and n=2 once each and n=1 never", handled)
	}
	mu.Unlock()
	if count, failures := logs.countRecords("core consumer pull failed", slog.LevelWarn); count != 0 {
		t.Fatalf("pull failures logged %v, want none", failures)
	}
	if count, _ := logs.countRecords("core effect settlement failed", slog.LevelWarn); count != 0 {
		t.Fatalf("%d settlement failures logged, want none", count)
	}
}
