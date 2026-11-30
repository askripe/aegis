package natsx

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
)

// TestHST6ProcedureHandlerFinishesWithinDrain checks HST-6 as amended by
// P-117 (owner answer E-59, F-749 (c)) for a procedure consumer: with a work
// context attached, the end of the consumer's own context stops the fetching
// while the handler of the fetched delivery keeps its context and its
// success is acknowledged; once the work context ends, a handler failure
// caused by it is left for redelivery without a handler-failure record.
func TestHST6ProcedureHandlerFinishesWithinDrain(t *testing.T) {
	run := func(t *testing.T, name string, endWork bool) {
		c, _, lb := openV2Test(t, RoleHost, nil)
		work, cancelWork := context.WithCancel(context.Background())
		defer cancelWork()
		fetch, cancelFetch := context.WithCancel(bus.ContextWithWork(context.Background(), work))
		defer cancelFetch()
		entered := make(chan struct{})
		release := make(chan struct{})
		result := make(chan error, 1)
		spec := bus.ConsumerSpec{Name: name, Subject: "aegis." + name, AckWait: 30 * time.Second}
		if err := c.Bus().Consume(fetch, spec, func(ctx context.Context, _ bus.Message) error {
			close(entered)
			select {
			case <-release:
				result <- ctx.Err()
				return nil
			case <-ctx.Done():
				result <- ctx.Err()
				return ctx.Err()
			}
		}); err != nil {
			t.Fatal(err)
		}
		publishV2(t, c, bus.Publication{Subject: spec.Subject, MsgID: name + ":1", Data: []byte(`{}`)})
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("the procedure delivery was not handled")
		}
		cancelFetch()
		if endWork {
			cancelWork()
		} else {
			select {
			case err := <-result:
				t.Fatalf("the stop of fetching ended the handler: %v", err)
			case <-time.After(200 * time.Millisecond):
			}
			close(release)
		}
		select {
		case err := <-result:
			if endWork && !errors.Is(err, context.Canceled) {
				t.Fatalf("handler context error = %v, want canceled at the end of the drain", err)
			}
			if !endWork && err != nil {
				t.Fatalf("handler context ended before the drain: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("the handler did not return")
		}
		if endWork {
			eventuallyWithin(t, "the cancelled delivery stays pending", func() bool { return consumerInfo(t, c.js, spec.Name).NumAckPending == 1 })
		} else {
			eventuallyWithin(t, "the drained delivery is acknowledged", func() bool { return consumerInfo(t, c.js, spec.Name).NumAckPending == 0 })
		}
		if lines := lb.find("handler failed, message will be redelivered"); len(lines) != 0 {
			t.Fatalf("a drain handler was logged as failed: %v", lines)
		}
	}
	t.Run("stop_of_fetching_lets_the_handler_finish", func(t *testing.T) { run(t, "drainfinish", false) })
	t.Run("end_of_drain_cancels_without_a_failure_record", func(t *testing.T) { run(t, "drainend", true) })
}
