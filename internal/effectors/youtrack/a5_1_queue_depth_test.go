package youtrack

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
)

// depthCalls records the inConsumer flag of every QueueDepth call and answers
// like the production reader on a durable with five deliveries outstanding:
// 4 for a delivery of the operation's own durable, 5 for a recheck command.
type depthCalls struct {
	mu    sync.Mutex
	flags []bool
	now   func() time.Time
}

func (d *depthCalls) depth(_ context.Context, op string, inConsumer bool) (int, time.Time, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.flags = append(d.flags, inConsumer)
	if inConsumer {
		return 4, d.now(), true
	}
	return 5, d.now(), true
}

func (d *depthCalls) snapshot() []bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]bool(nil), d.flags...)
}

// TestF1043RecheckPathDoesNotSubtractItself pins the owner's answer E-70 to
// F-1043 (amendment P-143): queued_ahead is NumAckPending − 1 of the
// operation's own durable for a delivery of that durable, and on the recheck
// path (EFC-19), whose command comes from eff-youtrack-recheck and is not
// counted in the operation's durable, the waiting input asks the depth source
// without the subtraction. An ordinary comment delivery asks with it.
func TestF1043RecheckPathDoesNotSubtractItself(t *testing.T) {
	t.Run("Recheck asks without subtraction", func(t *testing.T) {
		rig := newTestRig(t)
		calls := &depthCalls{now: func() time.Time { return *rig.now }}
		e := rig.effector(t, withPageRate(rig), func(cfg *Config) { cfg.QueueDepth = calls.depth })
		processor := rig.processor(t, e, "comment")
		marker := "v2:cmd:recheck-depth"
		cmd := rig.command(t, "comment", 1, commentArgs(marker))
		createSentRevisionForTest(t, rig, cmd, effector.Identity{Issue: "ITI-1", Marker: marker}, rig.now.Add(-11*time.Second), rig.now.Add(-11*time.Second))
		rig.server.Set(primitiveCommentsPath("ITI-1", 0), testAnswer(jsonBody(t, fullPlainCommentPage())))
		rig.server.Set(primitiveCommentsPath("ITI-1", 100), testAnswer("[]"))
		rechecker, err := NewRechecker(e, map[string]*Processor{"comment": processor}, nil)
		if err != nil {
			t.Fatal(err)
		}
		frame, err := recheckFrame(cmd.CmdID, "depth-recheck", *rig.now)
		if err != nil {
			t.Fatal(err)
		}
		if err := rechecker.Handle(context.Background(), &testDelivery{data: frame, delivered: 1}); err != nil {
			t.Fatal(err)
		}
		flags := calls.snapshot()
		if len(flags) == 0 {
			t.Fatal("the recheck path never built a waiting input")
		}
		for i, flag := range flags {
			if flag {
				t.Fatalf("recheck depth call %d asked with the subtraction: %v", i, flags)
			}
		}
		input := processor.waitingInput(context.Background(), cmd, 1, false)
		if input.QueuedAhead == nil || *input.QueuedAhead != 5 {
			t.Fatalf("recheck waiting input queued_ahead = %v, want 5", input.QueuedAhead)
		}
	})

	t.Run("Ordinary delivery asks with subtraction", func(t *testing.T) {
		rig := newTestRig(t)
		calls := &depthCalls{now: func() time.Time { return *rig.now }}
		e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate; cfg.Publisher = rig.pub; cfg.QueueDepth = calls.depth })
		processor := rig.processor(t, e, "comment")
		seedRateRecord(t, rig, WriteRateKey, 4000, 35*time.Second)
		cmd := waitingCommand(rig, "c7", nil)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		flags := calls.snapshot()
		if len(flags) == 0 {
			t.Fatal("the ordinary path never built a waiting input")
		}
		for i, flag := range flags {
			if !flag {
				t.Fatalf("ordinary depth call %d asked without the subtraction: %v", i, flags)
			}
		}
		input := processor.waitingInput(context.Background(), cmd, 1, true)
		if input.QueuedAhead == nil || *input.QueuedAhead != 4 {
			t.Fatalf("ordinary waiting input queued_ahead = %v, want 4", input.QueuedAhead)
		}
	})
}
