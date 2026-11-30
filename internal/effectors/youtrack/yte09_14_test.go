package youtrack

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/limiter"
	"github.com/askripe/aegis/internal/testyt"
)

func issueWithFields(issue, state, priority string) map[string]any {
	body := ownSearchIssue(issue, validMarker(), 100)
	body["customFields"] = []any{
		map[string]any{"name": "State", "value": map[string]any{"name": state}},
		map[string]any{"name": "Priority", "value": map[string]any{"name": priority}},
	}
	body["links"] = []any{}
	return body
}

func updatePath(issue string) string {
	return uri("/api/issues/"+issue, map[string][]string{"fields": {"id"}})
}

func TestYTE_9_UpdateFields(t *testing.T) {
	t.Run("Human change after a lost answer", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, issueWithFields("ITI-1", "Open", "Normal"))), testAnswer(jsonBody(t, issueWithFields("ITI-1", "Open", "Critical"))))
		rig.server.Set(updatePath("ITI-1"), testyt.Answer{Body: `{"id":"2-1"}`, Delay: 80 * time.Millisecond})
		e := rig.effector(t, func(cfg *Config) { cfg.Client = boundOnly(20*time.Millisecond, updatePath("ITI-1")) })
		cmd := rig.command(t, "update_fields", 1, map[string]any{"issue": "ITI-1", "fields": map[string]any{"Priority": "Major"}})
		first := executeOperation(t, e, cmd)
		requireFailure(t, first, effector.ClassTimeout, primitive.CodeTimeout)
		second := executeOperation(t, e, cmd)
		requireFailure(t, second, effector.ClassPrecondition, primitive.CodeConcurrentChange)
		if len(rig.server.RequestsOf(updatePath("ITI-1"))) != 1 {
			t.Fatal("concurrent human value was overwritten")
		}
		if rig.effects.exists("sent."+cmd.CmdID) || !rig.effects.exists("pre."+cmd.CmdID) {
			t.Fatal("idempotent write used sent or lost pre-read")
		}
	})

	t.Run("Nothing to change", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, issueWithFields("ITI-1", "Open", "Major"))))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "update_fields", 1, map[string]any{"issue": "ITI-1", "fields": map[string]any{"Priority": "Major"}})))
		if changed := output["changed"].([]string); len(changed) != 0 || output["reused"] != false {
			t.Fatalf("output = %#v", output)
		}
		if len(rig.server.RequestsOf(updatePath("ITI-1"))) != 0 {
			t.Fatal("no-op update sent a write")
		}
	})
}

func TestYTE_10_SetState(t *testing.T) {
	t.Run("Close only when still open", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(issuePath("ITI-5"), testAnswer(jsonBody(t, issueWithFields("ITI-5", "Fixed", "Normal"))))
		result := executeOperation(t, rig.effector(t), rig.command(t, "set_state", 1, map[string]any{"issue": "ITI-5", "state": "Done", "only_if": []any{"Open", "In Progress"}}))
		requireFailure(t, result, effector.ClassPrecondition, primitive.CodeStateMismatch)
		if result.Failure.Message != "Fixed" {
			t.Fatalf("state mismatch message = %q", result.Failure.Message)
		}
		if len(rig.server.RequestsOf(updatePath("ITI-5"))) != 0 {
			t.Fatal("mismatched state sent a write")
		}
	})

	t.Run("Processor retains current state in the final error", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(issuePath("ITI-5"), testAnswer(jsonBody(t, issueWithFields("ITI-5", "Fixed", "Normal"))))
		e := rig.effector(t)
		processor := rig.processor(t, e, "set_state")
		cmd := rig.command(t, "set_state", 1, map[string]any{"issue": "ITI-5", "state": "Done", "only_if": []any{"Open"}})
		delivery := rig.delivery(t, cmd, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		ack, term, naks := delivery.state()
		if ack != 0 || term != 1 || len(naks) != 0 {
			t.Fatalf("settlement ack=%d term=%d naks=%v", ack, term, naks)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Error == nil || results[0].Error.Message != "Fixed" {
			t.Fatalf("state error = %#v", results)
		}
		stored, err := effector.DecodeResult(rig.effects.value(t, "done."+cmd.CmdID))
		if err != nil || stored.Error.Message != "Fixed" || rig.effects.exists("sent."+cmd.CmdID) {
			t.Fatalf("stored state error = %#v, %v", stored.Error, err)
		}
	})

	t.Run("Already in the requested state", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(issuePath("ITI-5"), testAnswer(jsonBody(t, issueWithFields("ITI-5", "Done", "Normal"))))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "set_state", 1, map[string]any{"issue": "ITI-5", "state": "Done"})))
		if output["changed"] != false || len(rig.server.RequestsOf(updatePath("ITI-5"))) != 0 {
			t.Fatalf("state no-op = %#v", output)
		}
	})

	t.Run("Workflow rejection is permanent", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(issuePath("ITI-5"), testAnswer(jsonBody(t, issueWithFields("ITI-5", "Open", "Normal"))))
		rig.server.Set(updatePath("ITI-5"), testAnswerWithStatus(http.StatusUnprocessableEntity, `{}`))
		result := executeOperation(t, rig.effector(t), rig.command(t, "set_state", 1, map[string]any{"issue": "ITI-5", "state": "Done"}))
		requireFailure(t, result, effector.ClassPermanent, primitive.CodeHTTP4xx)
	})

	t.Run("Resolution time read back after the write", func(t *testing.T) {
		rig := newTestRig(t)
		resolvedAt := rig.now.Add(-time.Hour).UnixMilli()
		open := issueWithFields("ITI-5", "Open", "Normal")
		done := issueWithFields("ITI-5", "Done", "Normal")
		done["resolved"] = resolvedAt
		rig.server.Set(issuePath("ITI-5"), testAnswer(jsonBody(t, open)), testAnswer(jsonBody(t, open)), testAnswer(jsonBody(t, done)))
		rig.server.Set(updatePath("ITI-5"), testAnswer(`{"id":"2-5"}`))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "set_state", 1, map[string]any{"issue": "ITI-5", "state": "Done"})))
		if output["changed"] != true || output["reused"] != false {
			t.Fatalf("state write output = %#v", output)
		}
		if output["resolved"] != resolvedAt {
			t.Fatalf("resolved = %#v, want the issue's resolution time %d", output["resolved"], resolvedAt)
		}
		if reads := len(rig.server.RequestsOf(issuePath("ITI-5"))); reads != 3 {
			t.Fatalf("issue reads = %d, want 3 (only_if read, write-compare read, resolution read)", reads)
		}
	})

	t.Run("Resolution time is null while unresolved", func(t *testing.T) {
		rig := newTestRig(t)
		open := issueWithFields("ITI-5", "Open", "Normal")
		done := issueWithFields("ITI-5", "Done", "Normal")
		rig.server.Set(issuePath("ITI-5"), testAnswer(jsonBody(t, open)), testAnswer(jsonBody(t, open)), testAnswer(jsonBody(t, done)))
		rig.server.Set(updatePath("ITI-5"), testAnswer(`{"id":"2-5"}`))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "set_state", 1, map[string]any{"issue": "ITI-5", "state": "Done"})))
		resolved, present := output["resolved"]
		if !present || resolved != nil {
			t.Fatalf("resolved = %#v (present=%t), want an explicit null", resolved, present)
		}
	})

	t.Run("Current state carries the resolution time without a write", func(t *testing.T) {
		rig := newTestRig(t)
		resolvedAt := rig.now.Add(-2 * time.Hour).UnixMilli()
		done := issueWithFields("ITI-5", "Done", "Normal")
		done["resolved"] = resolvedAt
		rig.server.Set(issuePath("ITI-5"), testAnswer(jsonBody(t, done)))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "set_state", 1, map[string]any{"issue": "ITI-5", "state": "Done"})))
		if output["changed"] != false || output["resolved"] != resolvedAt {
			t.Fatalf("state no-op output = %#v", output)
		}
		if len(rig.server.RequestsOf(issuePath("ITI-5"))) != 1 || len(rig.server.RequestsOf(updatePath("ITI-5"))) != 0 {
			t.Fatal("state no-op read the issue more than once or sent a write")
		}
	})

	t.Run("Declared output schema admits the carried resolution time", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t)
		schema := e.Manifest().Ops["set_state"].OutputSchema
		if schema == nil {
			t.Fatal("set_state declares no output schema")
		}
		valid := map[string]any{"outcome": "ok", "changed": true, "reused": false, "resolved": rig.now.Add(-time.Hour).UnixMilli()}
		if err := effector.ValidateValue(schema, valid); err != nil {
			t.Fatalf("schema rejects a carried resolution time: %v", err)
		}
		unresolved := map[string]any{"outcome": "ok", "changed": false, "reused": false, "resolved": nil}
		if err := effector.ValidateValue(schema, unresolved); err != nil {
			t.Fatalf("schema rejects an unresolved null: %v", err)
		}
		missing := map[string]any{"outcome": "ok", "changed": false, "reused": false}
		if err := effector.ValidateValue(schema, missing); err == nil {
			t.Fatal("schema admits a result without resolved")
		}
		text := map[string]any{"outcome": "ok", "changed": false, "reused": false, "resolved": "2026-11-24T11:00:00Z"}
		if err := effector.ValidateValue(schema, text); err == nil {
			t.Fatal("schema admits a non-integer resolved value")
		}
	})

	t.Run("Processor result passes the declared schema", func(t *testing.T) {
		rig := newTestRig(t)
		resolvedAt := rig.now.Add(-time.Hour).UnixMilli()
		open := issueWithFields("ITI-5", "Open", "Normal")
		done := issueWithFields("ITI-5", "Done", "Normal")
		done["resolved"] = resolvedAt
		rig.server.Set(issuePath("ITI-5"), testAnswer(jsonBody(t, open)), testAnswer(jsonBody(t, open)), testAnswer(jsonBody(t, done)))
		rig.server.Set(updatePath("ITI-5"), testAnswer(`{"id":"2-5"}`))
		e := rig.effector(t)
		processor := rig.processor(t, e, "set_state")
		cmd := rig.command(t, "set_state", 1, map[string]any{"issue": "ITI-5", "state": "Done"})
		delivery := rig.delivery(t, cmd, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		ack, term, naks := delivery.state()
		if ack != 1 || term != 0 || len(naks) != 0 {
			t.Fatalf("settlement ack=%d term=%d naks=%v", ack, term, naks)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusOK {
			t.Fatalf("results = %#v", results)
		}
		// The published result carries the epoch milliseconds as a JSON number.
		resolved, ok := results[0].Output["resolved"].(json.Number)
		if !ok || resolved.String() != strconv.FormatInt(resolvedAt, 10) {
			t.Fatalf("published resolved = %#v, want %d", results[0].Output["resolved"], resolvedAt)
		}
	})
}

func TestYTE_11_LinkIssues(t *testing.T) {
	t.Run("Link already present", func(t *testing.T) {
		rig := newTestRig(t)
		body := issueWithFields("ITI-1", "Open", "Normal")
		body["links"] = []any{map[string]any{"direction": "OUTWARD", "linkType": map[string]any{"name": "Relates", "sourceToTarget": "Relates", "targetToSource": "Relates"}, "issues": []any{map[string]any{"idReadable": "ITI-2"}}}}
		rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, body)))
		rig.server.Set(linkTypesPath(0), testAnswer(`[{"id":"relates","name":"Relates","sourceToTarget":"Relates","targetToSource":"Relates"}]`))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "link_issues", 1, map[string]any{"issue": "ITI-1", "other": "ITI-2", "link_type": "Relates", "direction": "outward"})))
		if output["changed"] != false {
			t.Fatalf("output = %#v", output)
		}
		if len(rig.server.RequestsOf(uri("/api/issues/ITI-1/links/relatess/issues", map[string][]string{"fields": {"id"}}))) != 0 {
			t.Fatal("existing link was posted again")
		}
	})

	t.Run("Missing other issue", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, issueWithFields("ITI-1", "Open", "Normal"))))
		rig.server.Set(linkTypesPath(0), testAnswer(`[{"id":"relates","name":"Relates","sourceToTarget":"Relates","targetToSource":"Relates"}]`))
		path := uri("/api/issues/ITI-1/links/relatess/issues", map[string][]string{"fields": {"id"}})
		rig.server.Set(path, testAnswerWithStatus(http.StatusNotFound, `{}`))
		result := executeOperation(t, rig.effector(t), rig.command(t, "link_issues", 1, map[string]any{"issue": "ITI-1", "other": "ITI-404", "link_type": "Relates", "direction": "outward"}))
		requireFailure(t, result, effector.ClassPrecondition, primitive.CodeIssueNotFound)
	})

	t.Run("Lost answer then observed link", func(t *testing.T) {
		rig := newTestRig(t)
		body := issueWithFields("ITI-1", "Open", "Normal")
		linked := issueWithFields("ITI-1", "Open", "Normal")
		linked["links"] = []any{map[string]any{"direction": "OUTWARD", "linkType": map[string]any{"name": "Relates", "sourceToTarget": "Relates", "targetToSource": "Relates"}, "issues": []any{map[string]any{"idReadable": "ITI-2"}}}}
		rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, body)), testAnswer(jsonBody(t, linked)))
		rig.server.Set(linkTypesPath(0), testAnswer(`[{"id":"relates","name":"Relates","sourceToTarget":"Relates","targetToSource":"Relates"}]`))
		path := uri("/api/issues/ITI-1/links/relatess/issues", map[string][]string{"fields": {"id"}})
		rig.server.Set(path, testyt.Answer{Body: `{"id":"link"}`, Delay: 80 * time.Millisecond})
		e := rig.effector(t, func(cfg *Config) { cfg.Client = boundOnly(20*time.Millisecond, path) })
		cmd := rig.command(t, "link_issues", 1, map[string]any{"issue": "ITI-1", "other": "ITI-2", "link_type": "Relates", "direction": "outward"})
		requireFailure(t, executeOperation(t, e, cmd), effector.ClassTimeout, primitive.CodeTimeout)
		output := requireOK(t, executeOperation(t, e, cmd))
		if output["changed"] != true || output["reused"] != true || len(rig.server.RequestsOf(path)) != 1 {
			t.Fatalf("reconciled link output = %#v", output)
		}
	})
}

func primitiveCommentsPath(issue string, skip int) string {
	return uri("/api/issues/"+issue+"/comments", map[string][]string{"fields": {"id,text,created,deleted,author(login)"}, "$top": {"100"}, "$skip": {itoa(skip)}})
}

func primitivePostCommentPath(issue string) string {
	return uri("/api/issues/"+issue+"/comments", map[string][]string{"fields": {"id,text,created,deleted,author(login)"}})
}

func commentArgs(marker string) map[string]any {
	return map[string]any{"issue": "ITI-1", "text": "note", "marker": marker, "marker_kind": "Comment"}
}

func commentPostBody(id, marker string) string {
	text := "note\n" + primitive.MarkerLine("Comment", marker)
	encoded, _ := json.Marshal(map[string]any{"id": id, "text": text, "created": 1, "deleted": false, "author": map[string]any{"login": "aegis-bot"}})
	return string(encoded)
}

func TestYTE_12_RateKeysAndCrossInstanceIssueLock(t *testing.T) {
	t.Run("Same-issue comments on two instances", func(t *testing.T) {
		rig := newTestRig(t)
		m1, m2 := "v2:cmd:one", "v2:cmd:two"
		listPath := primitiveCommentsPath("ITI-1", 0)
		rig.server.Set(listPath, testyt.Answer{Body: "[]", Delay: 150 * time.Millisecond}, testAnswer(jsonBody(t, []any{map[string]any{"id": "c1", "text": "note\n" + primitive.MarkerLine("Comment", m1), "created": 1, "deleted": false, "author": map[string]any{"login": "aegis-bot"}}})))
		postPath := primitivePostCommentPath("ITI-1")
		rig.server.Set(postPath, testAnswer(commentPostBody("c1", m1)), testAnswer(commentPostBody("c2", m2)))
		e1 := rig.effector(t, func(cfg *Config) { cfg.Instance = "yt-a" })
		fakeNow := *rig.now
		e2 := rig.effector(t, func(cfg *Config) {
			cfg.Instance = "yt-b"
			cfg.Now = func() time.Time { return fakeNow }
			cfg.Sleep = func(_ context.Context, delay time.Duration) error { fakeNow = fakeNow.Add(delay); return nil }
		})
		p1, p2 := rig.processor(t, e1, "comment"), rig.processor(t, e2, "comment")
		c1, c2 := rig.command(t, "comment", 1, commentArgs(m1)), rig.command(t, "comment", 2, commentArgs(m2))
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := p1.Handle(context.Background(), rig.delivery(t, c1, 1)); err != nil {
				t.Errorf("first comment: %v", err)
			}
		}()
		deadline := time.Now().Add(time.Second)
		for len(rig.server.RequestsOf(listPath)) == 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		blocked := rig.delivery(t, c2, 1)
		if err := p2.Handle(context.Background(), blocked); err != nil {
			t.Fatal(err)
		}
		_, _, naks := blocked.state()
		if len(naks) != 1 || naks[0] != 2*time.Second {
			t.Fatalf("second instance did not defer on the lock: %#v", naks)
		}
		wg.Wait()
		e2.sleep = sleepContext
		if err := p2.Handle(context.Background(), rig.delivery(t, c2, 2)); err != nil {
			t.Fatal(err)
		}
		if len(rig.server.RequestsOf(listPath)) != 2 || len(rig.server.RequestsOf(postPath)) != 2 {
			t.Fatalf("list/post counts = %d/%d", len(rig.server.RequestsOf(listPath)), len(rig.server.RequestsOf(postPath)))
		}
	})

	t.Run("Lock deferrals are not attempts", func(t *testing.T) {
		rig := newTestRig(t)
		fakeNow := *rig.now
		e := rig.effector(t, func(cfg *Config) {
			cfg.Rate = rig.rate
			cfg.Now = func() time.Time { return fakeNow }
			cfg.Sleep = func(_ context.Context, delay time.Duration) error { fakeNow = fakeNow.Add(delay); return nil }
		})
		holder := rig.effector(t, func(cfg *Config) { cfg.Instance = "yt-holder" })
		lease, lockFailure := holder.acquireLock(context.Background(), "yt.ITI-1", "other")
		if lockFailure != nil {
			t.Fatal(lockFailure)
		}
		processor := rig.processor(t, e, "comment")
		cmd := rig.command(t, "comment", 1, commentArgs("v2:cmd:attempt"))
		cmd.Retry.MaxAttempts = 3
		for number := uint64(1); number <= 2; number++ {
			if err := processor.Handle(context.Background(), rig.delivery(t, cmd, number)); err != nil {
				t.Fatal(err)
			}
		}
		record, _, err := e.limiter.LoadDefer(context.Background(), cmd.CmdID)
		if err != nil || record.LockCount != 2 {
			t.Fatalf("lock record = %#v, err=%v", record, err)
		}
		if _, err := e.limiter.RecordLimiterDeferral(context.Background(), cmd.CmdID, 3, nil, WriteRateKey); err != nil {
			t.Fatal(err)
		}
		record, _, _ = e.limiter.LoadDefer(context.Background(), cmd.CmdID)
		if record.Count != 1 || record.LockCount != 2 || limiter.EffectiveAttempt(4, record) != 1 {
			t.Fatalf("delivery accounting = %#v", record)
		}
		lease.release()
		e.sleep = sleepContext
		rig.server.Set(primitiveCommentsPath("ITI-1", 0), testAnswer("[]"))
		rig.server.Set(primitivePostCommentPath("ITI-1"), testAnswer(commentPostBody("c1", "v2:cmd:attempt")))
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 4)); err != nil {
			t.Fatal(err)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Attempts != 1 {
			t.Fatalf("attempt number = %#v", results)
		}
	})
	t.Run("Upstream 429 pauses both YouTrack rate keys", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate })
		rig.server.Set(primitiveCommentsPath("ITI-1", 0), testAnswer("[]"))
		rig.server.Set(primitivePostCommentPath("ITI-1"), testyt.Answer{Status: http.StatusTooManyRequests, Body: `{}`, Header: http.Header{"Retry-After": []string{"5"}}})
		processor := rig.processor(t, e, "comment")
		cmd := rig.command(t, "comment", 1, commentArgs("v2:cmd:pause"))
		delivery := rig.delivery(t, cmd, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		_, _, naks := delivery.state()
		if len(naks) != 1 || len(rig.pub.results(t)) != 0 {
			t.Fatal("429 did not remain retryable without a final result")
		}
		for _, key := range []string{ReadRateKey, WriteRateKey} {
			var record limiter.BucketRecord
			if err := json.Unmarshal(rig.rate.value(t, "rl."+key), &record); err != nil {
				t.Fatal(err)
			}
			if record.BlockUntilMS != rig.now.Add(5*time.Second).UnixMilli() || record.BlockReason == nil {
				t.Fatalf("pause for %s = %#v, want block %d, now %s", key, record, rig.now.Add(5*time.Second).UnixMilli(), rig.now.Format(time.RFC3339Nano))
			}
		}
		if rig.effects.exists("sent." + cmd.CmdID) {
			t.Fatal("definite 429 retained sent")
		}
	})
	t.Run("Stale lock is taken over by revision", testStaleLockTakeover)
	t.Run("Recheck lock budget finishes lock busy", testRecheckLockBudgetProducesLockBusy)
}

func TestYTE_13_OwnIdentityForLoopGuards(t *testing.T) {
	t.Run("Own login in the manifest", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t)
		if got := e.Manifest().Identity.(map[string]any)["youtrack_login"]; got != "aegis-bot" {
			t.Fatalf("login = %#v", got)
		}
		cfg := rig.config()
		unknown, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		rig.server.Set(uri("/api/users/me", map[string][]string{"fields": {"login"}}), testAnswer(`{}`))
		result := executeOperation(t, unknown, rig.command(t, "comment", 1, commentArgs("v2:cmd:unknown")))
		requireFailure(t, result, effector.ClassTransient, primitive.CodeOwnUserUnknown)
		manifest := unknown.Manifest()
		if manifest.Gates["own_user"] != "unknown" || manifest.Identity.(map[string]any)["youtrack_login"] != "" {
			t.Fatalf("unknown identity manifest = %#v", manifest)
		}
		if len(rig.server.RequestsOf(primitiveCommentsPath("ITI-1", 0))) != 0 {
			t.Fatal("write continued with unknown own user")
		}
	})
}

type duplicateCounter struct {
	atomic.Int64
	mu     sync.Mutex
	labels []string
}

func (c *duplicateCounter) IncDuplicateIssues(target, op string) {
	c.mu.Lock()
	c.labels = append(c.labels, target+"/"+op)
	c.mu.Unlock()
	c.Add(1)
}

func TestYTE_14_NewCodes(t *testing.T) {
	t.Run("Field not writable", func(t *testing.T) {
		rig := newTestRig(t)
		result := executeOperation(t, rig.effector(t), rig.command(t, "update_fields", 1, map[string]any{"issue": "ITI-1", "fields": map[string]any{"Assignee": "aegis-bot"}}))
		requireFailure(t, result, effector.ClassInvalid, primitive.CodeBadField)
		if len(rig.server.Requests()) != 0 {
			t.Fatal("unwritable field sent a request")
		}
	})

	t.Run("Duplicate issue observability", func(t *testing.T) {
		rig := newTestRig(t)
		var logs bytes.Buffer
		counter := &duplicateCounter{}
		e := rig.effector(t, func(cfg *Config) {
			cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))
			cfg.Metrics = counter
		})
		openCreateGate(e, "ITI")
		marker := validMarker()
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, []any{ownSearchIssue("ITI-8", marker, 2), ownSearchIssue("ITI-7", marker, 1)})))
		output := requireOK(t, executeOperation(t, e, rig.command(t, "create_issue", 1, createArgsForTest(marker))))
		if output["issue"] != "ITI-7" || len(output["duplicates"].([]string)) != 1 || counter.Load() != 1 {
			t.Fatalf("duplicates = %#v, metric=%d", output, counter.Load())
		}
		counter.mu.Lock()
		labels := append([]string(nil), counter.labels...)
		counter.mu.Unlock()
		if len(labels) != 1 || labels[0] != "youtrack/create_issue" {
			t.Fatalf("duplicate counter labels = %v, want [youtrack/create_issue] (E-56, F-642)", labels)
		}
		if !strings.Contains(logs.String(), "duplicate_issues") || !strings.Contains(logs.String(), markerHash(marker)) {
			t.Fatalf("duplicate log = %s", logs.String())
		}
	})
}
