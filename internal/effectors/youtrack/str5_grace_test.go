package youtrack

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

func createSentRevisionForTest(t *testing.T, rig *testRig, cmd effector.Command, identity effector.Identity, sentAt, created time.Time) store.Entry {
	t.Helper()
	marker := effector.NewSentMarker(cmd, identity, sentAt)
	marker.CommandSeq = 1
	encoded, err := effector.EncodeSent(marker)
	if err != nil {
		t.Fatal(err)
	}
	previous := rig.effects.now
	rig.effects.now = func() time.Time { return created }
	if _, err := rig.effects.Create(context.Background(), "sent."+cmd.CmdID, encoded); err != nil {
		t.Fatal(err)
	}
	rig.effects.now = previous
	entry, err := rig.effects.Get(context.Background(), "sent."+cmd.CmdID)
	if err != nil {
		t.Fatal(err)
	}
	return entry
}

func createIntentRevisionForTest(t *testing.T, rig *testRig, intent createIntent, created time.Time) {
	t.Helper()
	previous := rig.effects.now
	rig.effects.now = func() time.Time { return created }
	if _, err := rig.effects.Create(context.Background(), intentKey(intent.Marker), encodeIntent(intent)); err != nil {
		t.Fatal(err)
	}
	rig.effects.now = previous
}

func TestYTE7IntentTakeoverUsesRevisionServerTime(t *testing.T) {
	for _, test := range []struct {
		name         string
		revision     time.Duration
		payload      time.Duration
		localSkew    time.Duration
		wantTakeover bool
	}{
		{name: "Young revision with hour-old payload", revision: -5 * time.Second, payload: -time.Hour, localSkew: time.Hour, wantTakeover: false},
		{name: "Stale revision with future payload", revision: -31 * time.Second, payload: time.Hour, localSkew: -time.Hour, wantTakeover: true},
		{name: "Exactly thirty seconds defers", revision: -30 * time.Second, payload: -time.Hour, wantTakeover: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			rig := newTestRig(t)
			server := *rig.now
			e := rig.effector(t, func(cfg *Config) {
				cfg.Now = func() time.Time { return server.Add(test.localSkew) }
				cfg.ServerNow = func() time.Time { return server }
			})
			marker := validMarker()
			intent := createIntent{V: 1, Marker: marker, CmdID: "old-command", Project: "ITI", CreatedAt: server.Add(test.payload).UTC().Format("2006-01-02T15:04:05.000Z")}
			createIntentRevisionForTest(t, rig, intent, server.Add(test.revision))
			cmd := rig.command(t, "create_issue", 2, createArgsForTest(marker))
			args, parseFailure := parseCreateArgs(cmd.Args)
			if parseFailure != nil {
				t.Fatal(parseFailure)
			}
			stored, _, failure := e.acquireIntent(context.Background(), cmd, args)
			if test.wantTakeover {
				if failure != nil || stored.CmdID != cmd.CmdID {
					t.Fatalf("intent=%#v failure=%#v, want takeover", stored, failure)
				}
			} else {
				if failure == nil || failure.Code != primitive.CodeLockBusy || stored.CmdID != "old-command" {
					t.Fatalf("intent=%#v failure=%#v, want the original owner and lock_busy", stored, failure)
				}
			}
		})
	}

	t.Run("Zero revision timestamp defers without payload fallback", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t)
		marker := validMarker()
		intent := createIntent{V: 1, Marker: marker, CmdID: "old-command", Project: "ITI", CreatedAt: rig.now.Add(-time.Hour).UTC().Format("2006-01-02T15:04:05.000Z")}
		createIntentRevisionForTest(t, rig, intent, time.Time{})
		cmd := rig.command(t, "create_issue", 2, createArgsForTest(marker))
		args, _ := parseCreateArgs(cmd.Args)
		stored, _, failure := e.acquireIntent(context.Background(), cmd, args)
		if failure == nil || failure.Code != primitive.CodeLockBusy || stored.CmdID != "old-command" {
			t.Fatalf("intent=%#v failure=%#v", stored, failure)
		}
	})

	t.Run("Real effects bucket uses the connection server estimate", func(t *testing.T) {
		ctx := context.Background()
		server := testnats.Start(t)
		conn, err := natsx.OpenRole(ctx, natsx.Config{URL: server.URL(), User: testnats.User, Password: testnats.Password, Stream: "AEGIS", Replicas: 1}, natsx.RoleEffector)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		effects, err := conn.Store(store.KindEffects)
		if err != nil {
			t.Fatal(err)
		}
		marker := validMarker()
		intent := createIntent{V: 1, Marker: marker, CmdID: "old-command", Project: "ITI", CreatedAt: time.Now().Add(-time.Hour).UTC().Format("2006-01-02T15:04:05.000Z")}
		if _, err := effects.Create(ctx, intentKey(marker), encodeIntent(intent)); err != nil {
			t.Fatal(err)
		}
		entry, err := effects.Get(ctx, intentKey(marker))
		if err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for conn.ServerTime().Before(entry.Created) && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if conn.ServerTime().Before(entry.Created) {
			t.Fatalf("server estimate %v never covered revision %v", conn.ServerTime(), entry.Created)
		}
		e, err := New(Config{BaseURL: "http://127.0.0.1:1", Effects: effects, Projects: []string{"ITI"}, ServerNow: conn.ServerTime, Logger: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		cmd := effector.Command{CmdID: "new-command"}
		stored, _, failure := e.acquireIntent(ctx, cmd, createArgs{Marker: marker, Project: "ITI"})
		if failure == nil || failure.Code != primitive.CodeLockBusy || stored.CmdID != "old-command" {
			t.Fatalf("fresh real revision was taken over: intent=%#v failure=%#v", stored, failure)
		}
	})
}

func TestSTR5YouTrackGraceUsesSentRevision(t *testing.T) {
	t.Run("Duplicate create waits on fresh owner revision", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t)
		processor := rig.processor(t, e, "create_issue")
		marker := validMarker()
		owner := rig.command(t, "create_issue", 1, createArgsForTest(marker))
		intent := createIntent{V: 1, Marker: marker, CmdID: owner.CmdID, Project: "ITI", CreatedAt: rig.now.Add(-time.Hour).UTC().Format("2006-01-02T15:04:05.000Z")}
		createIntentRevisionForTest(t, rig, intent, *rig.now)
		createSentRevisionForTest(t, rig, owner, effector.Identity{Project: "ITI", Marker: marker}, rig.now.Add(-time.Hour), *rig.now)
		duplicate := rig.command(t, "create_issue", 2, createArgsForTest(marker))
		plan, failure := processor.prepareCreate(context.Background(), duplicate)
		if failure != nil || plan.wait != 10*time.Second || len(rig.server.Requests()) != 0 {
			t.Fatalf("plan=%#v failure=%#v requests=%d", plan, failure, len(rig.server.Requests()))
		}
	})

	t.Run("Duplicate create reconciles stale owner revision despite future sent_at", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t)
		processor := rig.processor(t, e, "create_issue")
		marker := validMarker()
		owner := rig.command(t, "create_issue", 1, createArgsForTest(marker))
		intent := createIntent{V: 1, Marker: marker, CmdID: owner.CmdID, Project: "ITI", CreatedAt: rig.now.Add(time.Hour).UTC().Format("2006-01-02T15:04:05.000Z")}
		createIntentRevisionForTest(t, rig, intent, *rig.now)
		createSentRevisionForTest(t, rig, owner, effector.Identity{Project: "ITI", Marker: marker}, rig.now.Add(time.Hour), rig.now.Add(-11*time.Second))
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, []any{ownSearchIssue("ITI-77", marker, 100)})))
		duplicate := rig.command(t, "create_issue", 2, createArgsForTest(marker))
		plan, failure := processor.prepareCreate(context.Background(), duplicate)
		if failure != nil || plan.wait != 0 || len(plan.matches) != 1 || len(rig.server.RequestsOf(searchPath("ITI", marker, 0))) != 1 {
			t.Fatalf("plan=%#v failure=%#v", plan, failure)
		}
	})

	for _, test := range []struct {
		name       string
		sentAt     time.Duration
		created    time.Duration
		wantResult bool
	}{
		{name: "Own fresh revision defers", sentAt: -time.Hour, created: 0, wantResult: false},
		{name: "Own stale revision reconciles", sentAt: time.Hour, created: -11 * time.Second, wantResult: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			rig := newTestRig(t)
			e := rig.effector(t)
			processor := rig.processor(t, e, "comment")
			marker := "v2:cmd:revision-grace"
			cmd := rig.command(t, "comment", 1, commentArgs(marker))
			createSentRevisionForTest(t, rig, cmd, effector.Identity{Issue: "ITI-1", Marker: marker}, rig.now.Add(test.sentAt), rig.now.Add(test.created))
			rig.server.Set(primitiveCommentsPath("ITI-1", 0), testAnswer("["+commentPostBody("c1", marker)+"]"))
			delivery := rig.delivery(t, cmd, 2)
			if err := processor.Handle(context.Background(), delivery); err != nil {
				t.Fatal(err)
			}
			results := rig.pub.results(t)
			if test.wantResult {
				if len(results) != 1 || results[0].Status != effector.StatusOK || len(rig.server.RequestsOf(primitiveCommentsPath("ITI-1", 0))) != 1 {
					t.Fatalf("results=%#v requests=%d", results, len(rig.server.RequestsOf(primitiveCommentsPath("ITI-1", 0))))
				}
			} else {
				_, _, naks := delivery.state()
				if len(results) != 0 || len(naks) != 1 || naks[0] != 10*time.Second || len(rig.server.Requests()) != 0 {
					t.Fatalf("results=%#v naks=%v requests=%d", results, naks, len(rig.server.Requests()))
				}
			}
		})
	}

	for _, test := range []struct {
		name       string
		sentAt     time.Duration
		created    time.Duration
		wantResult bool
	}{
		{name: "Recheck fresh revision defers", sentAt: -time.Hour, created: 0, wantResult: false},
		{name: "Recheck stale revision reconciles", sentAt: time.Hour, created: -11 * time.Second, wantResult: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			rig := newTestRig(t)
			e := rig.effector(t)
			processor := rig.processor(t, e, "comment")
			marker := "v2:cmd:recheck-revision"
			cmd := rig.command(t, "comment", 1, commentArgs(marker))
			createSentRevisionForTest(t, rig, cmd, effector.Identity{Issue: "ITI-1", Marker: marker}, rig.now.Add(test.sentAt), rig.now.Add(test.created))
			rig.server.Set(primitiveCommentsPath("ITI-1", 0), testAnswer("["+commentPostBody("c1", marker)+"]"))
			rechecker, err := NewRechecker(e, map[string]*Processor{"comment": processor}, nil)
			if err != nil {
				t.Fatal(err)
			}
			frame, err := recheckFrame(cmd.CmdID, "revision-test", *rig.now)
			if err != nil {
				t.Fatal(err)
			}
			delivery := &testDelivery{data: frame, delivered: 2}
			if err := rechecker.Handle(context.Background(), delivery); err != nil {
				t.Fatal(err)
			}
			results := rig.pub.results(t)
			if test.wantResult {
				if len(results) != 1 || results[0].Status != effector.StatusOK {
					t.Fatalf("results=%#v", results)
				}
			} else {
				_, _, naks := delivery.state()
				if len(results) != 0 || len(naks) != 1 || naks[0] != 10*time.Second || len(rig.server.Requests()) != 0 {
					t.Fatalf("results=%#v naks=%v requests=%d", results, naks, len(rig.server.Requests()))
				}
			}
		})
	}
}
