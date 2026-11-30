package natsx

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

// TestConsumeFirstPullParked: Consume returns, and writes `consumer started`,
// only once the server holds the loop's first pull request, so a consumer
// deleted right after Consume returns ends the loop with `consumer loop
// stopped` and a terminal failure.
// See openspec/specs/process-lifecycle/spec.md, IF-22.
func TestConsumeFirstPullParked(t *testing.T) {
	for i := range 20 {
		c, s, lb := openTest(t)
		js := inspect(t, s)
		name := "bcfp" + string(rune('a'+i))
		spec := bus.ConsumerSpec{Name: name, Subject: "aegis." + name}
		consume(t, c, spec, func(context.Context, bus.Message) error { return nil })

		// Delete the consumer at once: the loop must see 409 Consumer Deleted.
		if err := js.DeleteConsumer(context.Background(), "AEGIS", name); err != nil {
			t.Fatalf("round %d: delete consumer: %v", i, err)
		}
		select {
		case err := <-c.Failed():
			if !strings.Contains(err.Error(), name) {
				t.Fatalf("round %d: terminal failure %v does not name the consumer", i, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("round %d: no terminal failure within 10s after the deletion; log:\n%s", i, lb.String())
		}
		if lines := lb.find("consumer started"); len(lines) != 1 || lines[0].String("consumer") != name {
			t.Fatalf("round %d: consumer started lines %v, want one for %s", i, lines, name)
		}
		stopped := lb.find("consumer loop stopped")
		if len(stopped) != 1 || stopped[0].String("consumer") != name || stopped[0].Level != "ERROR" ||
			!strings.Contains(stopped[0].String("error"), "consumer deleted") {
			t.Fatalf("round %d: consumer loop stopped lines %v, want one ERROR for %s naming consumer deleted", i, stopped, name)
		}
		lb.checkTable(t)
	}
}

// neverParked is a consumer whose info never shows a waiting pull request; it
// counts the info requests. Only Info is used by waitPullParked.
type neverParked struct {
	jetstream.Consumer
	calls atomic.Int32
}

func (n *neverParked) Info(ctx context.Context) (*jetstream.ConsumerInfo, error) {
	n.calls.Add(1)
	return &jetstream.ConsumerInfo{NumWaiting: 0}, nil
}

// TestWaitPullParkedStops covers the failed wait of Consume. When the start
// context ends during the wait, waitPullParked returns that context's cause,
// not a timeout; it polls the server more than once before.
func TestWaitPullParkedStops(t *testing.T) {
	cause := errors.New("start stopped")
	ctx, cancel := context.WithCancelCause(context.Background())
	n := &neverParked{}
	done := make(chan error, 1)
	go func() { done <- waitPullParked(ctx, n) }()
	time.Sleep(5 * pullPollInterval)
	cancel(cause)
	select {
	case err := <-done:
		if !errors.Is(err, cause) {
			t.Fatalf("waitPullParked returned %v, want the start context's cause", err)
		}
	case <-time.After(CallTimeout / 2):
		t.Fatal("waitPullParked did not return after the start context ended")
	}
	if c := n.calls.Load(); c < 2 {
		t.Fatalf("info requested %d times, want a poll of at least 2", c)
	}
}

// failingInfo is a consumer whose info request always fails.
type failingInfo struct{ jetstream.Consumer }

var errInfo = errors.New("info refused")

func (failingInfo) Info(context.Context) (*jetstream.ConsumerInfo, error) { return nil, errInfo }

// TestWaitPullParkedTimeout covers the timeout branch of the wait. When the
// server never shows the pull request within CallTimeout, waitPullParked
// fails naming the bound and wraps the last info error.
func TestWaitPullParkedTimeout(t *testing.T) {
	start := time.Now()
	err := waitPullParked(context.Background(), failingInfo{})
	if err == nil || !strings.Contains(err.Error(), "not held by the server within "+CallTimeout.String()) || !errors.Is(err, errInfo) {
		t.Fatalf("waitPullParked returned %v, want the timeout naming %s and wrapping the info error", err, CallTimeout)
	}
	if d := time.Since(start); d < CallTimeout-500*time.Millisecond || d > CallTimeout+2*time.Second {
		t.Fatalf("the wait took %s, want about CallTimeout %s", d, CallTimeout)
	}
	err = waitPullParked(context.Background(), &neverParked{})
	if err == nil || !strings.Contains(err.Error(), "not held by the server within "+CallTimeout.String()) {
		t.Fatalf("waitPullParked without info error returned %v, want the timeout", err)
	}
}
