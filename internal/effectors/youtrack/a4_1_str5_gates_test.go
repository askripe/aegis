package youtrack

import (
	"context"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
)

// skewedClocks gives the effector a local clock one hour ahead of the server
// estimate, so a decision on the local clock and one on the server clock
// differ (STR-5).
func skewedClocks(server time.Time) func(*Config) {
	return func(cfg *Config) {
		cfg.Now = func() time.Time { return server.Add(time.Hour) }
		cfg.ServerNow = func() time.Time { return server }
	}
}

func withPageRate(rig *testRig) func(*Config) {
	return func(cfg *Config) {
		cfg.Rate = rig.rate
		cfg.RatePolicies = pageRatePolicies()
	}
}

// TestSTR5YouTrackGenericProcessorUsesServerClock proves F-927: the generic
// effector processor of the YouTrack effector judges a fresh own sent
// revision on the server clock (Config.ServerNow), not on the local clock that
// runs an hour ahead: the delivery defers by the rest of the grace without a
// request and without a result.
func TestSTR5YouTrackGenericProcessorUsesServerClock(t *testing.T) {
	rig := newTestRig(t)
	server := *rig.now
	e := rig.effector(t, skewedClocks(server))
	processor := rig.processor(t, e, "comment")
	marker := "v2:cmd:generic-server-clock"
	cmd := rig.command(t, "comment", 1, commentArgs(marker))
	createSentRevisionForTest(t, rig, cmd, effector.Identity{Issue: "ITI-1", Marker: marker}, server.Add(-5*time.Second), server.Add(-5*time.Second))
	delivery := rig.delivery(t, cmd, 2)
	if err := processor.Handle(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	_, _, naks := delivery.state()
	if len(rig.pub.results(t)) != 0 || len(rig.server.Requests()) != 0 || len(naks) != 1 || naks[0] != 5*time.Second {
		t.Fatalf("results=%d requests=%d naks=%v, want one 5s NAK and nothing else", len(rig.pub.results(t)), len(rig.server.Requests()), naks)
	}
}

// TestSTR5YouTrackOwnSentGateTakesNoLockOrToken proves F-928: inside the
// grace of its own sent revision a delivery is handed to the generic
// processor before the yt.<issue> lock and the limiter, so no token of
// youtrack.write is taken; a revision without a server timestamp defers for
// the full grace, and the gate runs on the server clock.
func TestSTR5YouTrackOwnSentGateTakesNoLockOrToken(t *testing.T) {
	for _, test := range []struct {
		name    string
		skew    bool
		sentAt  time.Duration
		created *time.Duration
		want    time.Duration
	}{
		{name: "Fresh revision with old sent_at", sentAt: -time.Hour, created: durationPointer(0), want: 10 * time.Second},
		{name: "Zero revision timestamp", sentAt: -time.Hour, want: 10 * time.Second},
		{name: "Server clock behind the local clock", skew: true, sentAt: -5 * time.Second, created: durationPointer(-5 * time.Second), want: 5 * time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			rig := newTestRig(t)
			server := *rig.now
			mutate := []func(*Config){withPageRate(rig)}
			if test.skew {
				mutate = append(mutate, skewedClocks(server))
			}
			e := rig.effector(t, mutate...)
			processor := rig.processor(t, e, "comment")
			marker := "v2:cmd:own-sent-gate"
			cmd := rig.command(t, "comment", 1, commentArgs(marker))
			created := time.Time{}
			if test.created != nil {
				created = server.Add(*test.created)
			}
			createSentRevisionForTest(t, rig, cmd, effector.Identity{Issue: "ITI-1", Marker: marker}, server.Add(test.sentAt), created)
			delivery := rig.delivery(t, cmd, 2)
			if err := processor.Handle(context.Background(), delivery); err != nil {
				t.Fatal(err)
			}
			_, _, naks := delivery.state()
			if len(naks) != 1 || naks[0] != test.want || len(rig.pub.results(t)) != 0 || len(rig.server.Requests()) != 0 {
				t.Fatalf("naks=%v results=%d requests=%d, want one %s NAK only", naks, len(rig.pub.results(t)), len(rig.server.Requests()), test.want)
			}
			if rig.rate.exists("rl." + WriteRateKey) {
				t.Fatalf("the own-sent gate took a %s token: %s", WriteRateKey, rig.rate.value(t, "rl."+WriteRateKey))
			}
			if rig.locks.exists("yt.ITI-1") {
				t.Fatal("the own-sent gate left the issue lock")
			}
		})
	}
}

func durationPointer(value time.Duration) *time.Duration { return &value }

// TestSTR5YouTrackDuplicateCreateDefersByServerClock proves F-929: a second
// create_issue with the marker of a live owner waits for the owner's grace
// judged on the server clock: 5 s are left of the 10 s grace although the local
// clock runs an hour ahead.
func TestSTR5YouTrackDuplicateCreateDefersByServerClock(t *testing.T) {
	rig := newTestRig(t)
	server := *rig.now
	e := rig.effector(t, skewedClocks(server))
	processor := rig.processor(t, e, "create_issue")
	marker := validMarker()
	owner := rig.command(t, "create_issue", 1, createArgsForTest(marker))
	intent := createIntent{V: 1, Marker: marker, CmdID: owner.CmdID, Project: "ITI", CreatedAt: server.Add(-time.Hour).UTC().Format("2006-01-02T15:04:05.000Z")}
	createIntentRevisionForTest(t, rig, intent, server.Add(-5*time.Second))
	createSentRevisionForTest(t, rig, owner, effector.Identity{Project: "ITI", Marker: marker}, server.Add(-time.Hour), server.Add(-5*time.Second))
	duplicate := rig.command(t, "create_issue", 2, createArgsForTest(marker))
	plan, failure := processor.prepareCreate(context.Background(), duplicate)
	if failure != nil || plan.wait != 5*time.Second || len(rig.server.Requests()) != 0 {
		t.Fatalf("plan.wait=%s failure=%#v requests=%d, want 5s, nil and no request", plan.wait, failure, len(rig.server.Requests()))
	}
}

// TestSTR5YouTrackRecheckGateTakesNoToken proves F-930: a recheck inside the
// grace of the sent revision is handed to the generic rechecker before the
// rechecker's lock and its limiter token, judged on the server clock and never
// on sent_at.
func TestSTR5YouTrackRecheckGateTakesNoToken(t *testing.T) {
	for _, test := range []struct {
		name    string
		skew    bool
		sentAt  time.Duration
		created *time.Duration
		want    time.Duration
	}{
		{name: "Server clock behind the local clock", skew: true, sentAt: -5 * time.Second, created: durationPointer(-5 * time.Second), want: 5 * time.Second},
		{name: "Zero revision timestamp", sentAt: -time.Hour, want: 10 * time.Second},
		{name: "Old sent_at with a fresh revision", sentAt: -time.Hour, created: durationPointer(0), want: 10 * time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			rig := newTestRig(t)
			server := *rig.now
			mutate := []func(*Config){withPageRate(rig)}
			if test.skew {
				mutate = append(mutate, skewedClocks(server))
			}
			e := rig.effector(t, mutate...)
			processor := rig.processor(t, e, "comment")
			marker := "v2:cmd:recheck-gate"
			cmd := rig.command(t, "comment", 1, commentArgs(marker))
			created := time.Time{}
			if test.created != nil {
				created = server.Add(*test.created)
			}
			createSentRevisionForTest(t, rig, cmd, effector.Identity{Issue: "ITI-1", Marker: marker}, server.Add(test.sentAt), created)
			rechecker, err := NewRechecker(e, map[string]*Processor{"comment": processor}, nil)
			if err != nil {
				t.Fatal(err)
			}
			frame, err := recheckFrame(cmd.CmdID, "gate-test", server)
			if err != nil {
				t.Fatal(err)
			}
			delivery := &testDelivery{data: frame, delivered: 2}
			if err := rechecker.Handle(context.Background(), delivery); err != nil {
				t.Fatal(err)
			}
			_, _, naks := delivery.state()
			if len(naks) != 1 || naks[0] != test.want || len(rig.pub.results(t)) != 0 || len(rig.server.Requests()) != 0 {
				t.Fatalf("naks=%v results=%d requests=%d, want one %s NAK only", naks, len(rig.pub.results(t)), len(rig.server.Requests()), test.want)
			}
			if rig.rate.exists("rl." + WriteRateKey) {
				t.Fatalf("the recheck gate took a %s token", WriteRateKey)
			}
		})
	}
}

// TestF979YouTrackDeliveryEndForgetsWaitingDedup proves the YouTrack wiring
// of F-979: a comment delivery deferred by a paused bucket publishes its
// waiting signal, and the limiter holds no deduplication entry once the
// delivery has ended.
func TestF979YouTrackDeliveryEndForgetsWaitingDedup(t *testing.T) {
	rig := newTestRig(t)
	e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate; cfg.Publisher = rig.pub })
	processor := rig.processor(t, e, "comment")
	seedRateRecord(t, rig, WriteRateKey, 4000, 35*time.Second)
	cmd := waitingCommand(rig, "c-dedup", nil)
	if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
		t.Fatal(err)
	}
	if got := len(waitingMessages(t, rig.pub)); got != 1 {
		t.Fatalf("waiting signals = %d, want 1", got)
	}
	if got := e.Limiter().TrackedSignalDeliveries(); got != 0 {
		t.Fatalf("tracked waiting-signal deliveries = %d after the delivery ended, want 0", got)
	}
}
