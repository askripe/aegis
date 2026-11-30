package youtrack

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/testyt"
)

func testStaleLockTakeover(t *testing.T) {
	rig := newTestRig(t)
	fakeNow := *rig.now
	e := rig.effector(t, func(cfg *Config) {
		cfg.Now = func() time.Time { return fakeNow }
		cfg.Sleep = func(_ context.Context, delay time.Duration) error {
			fakeNow = fakeNow.Add(delay)
			return nil
		}
	})
	stale := lockRecord{V: 1, Instance: "crashed", CmdID: "old", Renewed: fakeNow.Add(-40 * time.Second).UTC().Format("2006-01-02T15:04:05.000Z")}
	encoded, err := json.Marshal(stale)
	if err != nil {
		t.Fatal(err)
	}
	// The last renewal revision carries a server timestamp 40 s in the past
	// (STR-5); the takeover is judged by it.
	rig.locks.now = func() time.Time { return fakeNow.Add(-40 * time.Second) }
	if _, err := rig.locks.Create(context.Background(), "yt.ITI-1", encoded); err != nil {
		t.Fatal(err)
	}
	rig.locks.now = func() time.Time { return fakeNow }
	lease, lockFailure := e.acquireLock(context.Background(), "yt.ITI-1", "new-command")
	if lockFailure != nil {
		t.Fatalf("stale lock was not taken over: %#v", lockFailure)
	}
	defer lease.release()
	entry, err := rig.locks.Get(context.Background(), "yt.ITI-1")
	if err != nil {
		t.Fatal(err)
	}
	var current lockRecord
	if err := json.Unmarshal(entry.Value, &current); err != nil {
		t.Fatal(err)
	}
	if current.Instance != e.cfg.Instance || current.CmdID != "new-command" {
		t.Fatalf("lock owner after takeover = %#v", current)
	}
}

func testInvalidCreateIsRejectedBeforeGateProbe(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(map[string]any)
		code   string
	}{
		{name: "summary", mutate: func(args map[string]any) { args["summary"] = "two\nlines" }, code: primitive.CodeBadSummary},
		{name: "marker", mutate: func(args map[string]any) { args["marker"] = "derived" }, code: primitive.CodeBadMarker},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newTestRig(t)
			e := rig.effector(t)
			processor := rig.processor(t, e, "create_issue")
			args := createArgsForTest(validMarker())
			tc.mutate(args)
			cmd := rig.command(t, "create_issue", 1, args)
			delivery := rig.delivery(t, cmd, 1)
			if err := processor.Handle(context.Background(), delivery); err != nil {
				t.Fatal(err)
			}
			results := rig.pub.results(t)
			if len(results) != 1 || results[0].Error == nil || results[0].Error.Class != effector.ClassInvalid || results[0].Error.Code != tc.code {
				t.Fatalf("invalid create results = %#v", results)
			}
			if len(rig.server.Requests()) != 0 {
				t.Fatalf("invalid create caused upstream requests: %#v", rig.server.Requests())
			}
			if rig.locks.exists("ytc."+markerHash(validMarker())) || rig.effects.exists(intentKey(validMarker())) || rig.effects.exists("sent."+cmd.CmdID) {
				t.Fatal("invalid create caused lock or record side effects")
			}
		})
	}
}

func testSearchRejectsMistypedArguments(t *testing.T) {
	marker := validMarker()
	cases := []struct {
		name string
		args map[string]any
	}{
		{name: "marker project", args: map[string]any{"marker": marker, "project": float64(1)}},
		{name: "filter project", args: map[string]any{"filter": map[string]any{"project": float64(1)}}},
		{name: "own only", args: map[string]any{"filter": map[string]any{"own_only": "true"}}},
		{name: "resolved", args: map[string]any{"filter": map[string]any{"resolved": "false"}}},
		{name: "null resolved", args: map[string]any{"filter": map[string]any{"resolved": nil}}},
		{name: "updated since", args: map[string]any{"filter": map[string]any{"updated_since": float64(1)}}},
		{name: "summary prefix", args: map[string]any{"filter": map[string]any{"summary_prefix": true}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newTestRig(t)
			result := executeOperation(t, rig.effector(t), rig.command(t, "search_issues", 1, tc.args))
			requireFailure(t, result, effector.ClassInvalid, primitive.CodeBadArgs)
			if len(rig.server.Requests()) != 0 {
				t.Fatalf("mistyped search arguments sent requests: %#v", rig.server.Requests())
			}
		})
	}
}

func testCountRejectsMistypedMarkerFilters(t *testing.T) {
	for _, args := range []map[string]any{
		{"issue": "ITI-1", "marker_kind": float64(1)},
		{"issue": "ITI-1", "marker_prefix": true},
	} {
		rig := newTestRig(t)
		result := executeOperation(t, rig.effector(t), rig.command(t, "count_comments", 1, args))
		requireFailure(t, result, effector.ClassInvalid, primitive.CodeBadArgs)
		if len(rig.server.Requests()) != 0 {
			t.Fatalf("mistyped count arguments sent requests: %#v", rig.server.Requests())
		}
	}
}

func testUndirectedLinkNameDoesNotChooseDirection(t *testing.T) {
	rig := newTestRig(t)
	rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, issueWithFields("ITI-1", "Open", "Normal"))))
	rig.server.Set(linkTypesPath(0), testAnswer(`[{"id":"relates","name":"Relates","sourceToTarget":"Relates","targetToSource":"Relates"}]`))
	cmd := rig.command(t, "link_issues", 1, map[string]any{"issue": "ITI-1", "other": "ITI-2", "link_type": "Relates"})
	requireFailure(t, executeOperation(t, rig.effector(t), cmd), effector.ClassInvalid, primitive.CodeBadArgs)
	post := uri("/api/issues/ITI-1/links/relatess/issues", map[string][]string{"fields": {"id"}})
	if len(rig.server.RequestsOf(post)) != 0 {
		t.Fatal("an undirected type name silently selected an outward write")
	}
}

func testDeleteTruncationIsTerminalPrecondition(t *testing.T) {
	rig := newTestRig(t)
	for page := 0; page < 10; page++ {
		comments := make([]any, 100)
		for i := range comments {
			comments[i] = rawOwnComment("c-"+itoa(page)+"-"+itoa(i), "v2:agg:batch", int64(page*100+i+1))
		}
		rig.server.Set(commentsPath("ITI-1", page*100), testAnswer(jsonBody(t, comments)))
	}
	cmd := rig.command(t, "delete_comments", 1, map[string]any{"issue": "ITI-1", "comment_ids": []any{"c-0-0"}})
	requireFailure(t, executeOperation(t, rig.effector(t), cmd), effector.ClassPrecondition, primitive.CodeListTruncated)
	if len(rig.server.RequestsOf(rawCommentDeletePath("ITI-1", "c-0-0"))) != 0 {
		t.Fatal("a truncated comment list permitted a delete")
	}
}

func testCreateRateLimitRemovesIntent(t *testing.T) {
	rig := newTestRig(t)
	e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate })
	openCreateGate(e, "ITI")
	marker := validMarker()
	setCreateDefaults(t, rig, marker, testyt.Answer{Status: http.StatusTooManyRequests, Body: `{}`, Header: http.Header{"Retry-After": []string{"5"}}})
	processor := rig.processor(t, e, "create_issue")
	cmd := rig.command(t, "create_issue", 1, createArgsForTest(marker))
	delivery := rig.delivery(t, cmd, 1)
	if err := processor.Handle(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	if len(rig.pub.results(t)) != 0 {
		t.Fatal("429 produced a final create result instead of a deferral")
	}
	if rig.effects.exists("sent." + cmd.CmdID) {
		t.Fatal("429 retained the sent marker")
	}
	if rig.effects.exists(intentKey(marker)) {
		t.Fatal("429 retained the create intent after definite non-execution")
	}
}

func testCountOutputIsCapped(t *testing.T) {
	rig := newTestRig(t)
	marker := "v2:agg:" + strings.Repeat("m", 90)
	for page := 0; page < 10; page++ {
		comments := make([]any, 100)
		for i := range comments {
			comments[i] = rawOwnComment("c-"+itoa(page)+"-"+itoa(i), marker, int64(page*100+i+1))
		}
		rig.server.Set(commentsPath("ITI-1", page*100), testAnswer(jsonBody(t, comments)))
	}
	output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "count_comments", 1, map[string]any{"issue": "ITI-1", "marker_kind": "Comment"})))
	encoded, err := json.Marshal(output)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > primitive.OutputCap || output["truncated"] != true || output["outcome"] != "ok" {
		t.Fatalf("count output cap = %d bytes, truncated=%#v outcome=%#v", len(encoded), output["truncated"], output["outcome"])
	}
}

func testSearchOutputIsCapped(t *testing.T) {
	rig := newTestRig(t)
	marker := validMarker()
	for page := 0; page < 5; page++ {
		issues := make([]any, 100)
		for i := range issues {
			issue := ownSearchIssue("ITI-"+itoa(page*100+i+1), marker, int64(page*100+i+1))
			issue["summary"] = strings.Repeat("s", 255)
			issues[i] = issue
		}
		rig.server.Set(searchPath("ITI", marker, page*100), testAnswer(jsonBody(t, issues)))
	}
	output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "search_issues", 1, map[string]any{"marker": marker, "project": "ITI", "limit": float64(500)})))
	encoded, err := json.Marshal(output)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > primitive.OutputCap || output["truncated"] != true || output["outcome"] != "ok" {
		t.Fatalf("search output cap = %d bytes, truncated=%#v outcome=%#v", len(encoded), output["truncated"], output["outcome"])
	}
}

func testIssueOutputIsCapped(t *testing.T) {
	rig := newTestRig(t)
	body := issueWithFields("ITI-1", "Open", "Normal")
	links := make([]any, 4000)
	for i := range links {
		links[i] = map[string]any{"direction": "OUTWARD", "linkType": map[string]any{"name": "Relates", "sourceToTarget": "Relates", "targetToSource": "Relates"}, "issues": []any{map[string]any{"idReadable": "ITI-" + itoa(i+2)}}}
	}
	body["links"] = links
	rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, body)))
	output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "get_issue", 1, map[string]any{"issue": "ITI-1"})))
	encoded, err := json.Marshal(output)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > primitive.OutputCap || output["truncated"] != true || output["outcome"] != "ok" {
		t.Fatalf("issue output cap = %d bytes, truncated=%#v outcome=%#v", len(encoded), output["truncated"], output["outcome"])
	}
}

func testReadCallBoundIsTenSeconds(t *testing.T) {
	rig := newTestRig(t)
	rig.server.Set(issuePath("ITI-1"), testyt.Answer{Body: jsonBody(t, issueWithFields("ITI-1", "Open", "Normal")), Delay: 10*time.Second + 500*time.Millisecond})
	started := time.Now()
	result := executeOperation(t, rig.effector(t), rig.command(t, "get_issue", 1, map[string]any{"issue": "ITI-1"}))
	requireFailure(t, result, effector.ClassTimeout, primitive.CodeTimeout)
	if elapsed := time.Since(started); elapsed > 12*time.Second {
		t.Fatalf("read call exceeded its ten-second bound: %s", elapsed)
	}
}

func testAttachmentRepeatDoesNotListAgain(t *testing.T) {
	rig := newTestRig(t)
	data := []byte("loopback-png")
	blobs := &testBlobStore{}
	ref := primitive.MakeBlobRef(primitive.BlobBucket, "picture", "image/png", data)
	blobs.object = primitive.BlobObject{Ref: ref, Data: data}
	e := rig.effector(t, func(cfg *Config) {
		cfg.Blobs = blobs
		cfg.Client = boundFirst(20*time.Millisecond, uri("/api/issues/ITI-1/attachments", map[string][]string{"fields": {"id,name,size,mimeType,removed,author(login)"}}))
	})
	listPath := uri("/api/issues/ITI-1/attachments", map[string][]string{"fields": {"id,name,size,mimeType,removed,author(login)"}, "$top": {"100"}, "$skip": {"0"}})
	attached := `{"id":"a1","name":"aegis-shot-1.png","size":12,"mimeType":"image/png","removed":false,"author":{"login":"aegis-bot"}}`
	rig.server.Set(listPath, testAnswer("[]"), testAnswer("[]"), testAnswer("["+attached+"]"))
	postPath := uri("/api/issues/ITI-1/attachments", map[string][]string{"fields": {"id,name,size,mimeType,removed,author(login)"}})
	rig.server.Set(postPath, testyt.Answer{Body: attached, Delay: 80 * time.Millisecond}, testAnswer(attached))
	processor := rig.processor(t, e, "attach")
	cmd := rig.command(t, "attach", 1, map[string]any{"issue": "ITI-1", "name": "aegis-shot-1.png", "blob": ref})
	if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
		t.Fatal(err)
	}
	*rig.now = rig.now.Add(10 * time.Second)
	if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 2)); err != nil {
		t.Fatal(err)
	}
	if len(rig.pub.results(t)) != 0 {
		t.Fatal("attachment repeat published an intermediate result")
	}
	*rig.now = rig.now.Add(10 * time.Second)
	if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 3)); err != nil {
		t.Fatal(err)
	}
	if len(rig.server.RequestsOf(postPath)) != 2 || len(rig.server.RequestsOf(listPath)) != 3 {
		t.Fatalf("attachment repeat requests: posts=%d lists=%d, want 2/3", len(rig.server.RequestsOf(postPath)), len(rig.server.RequestsOf(listPath)))
	}
	results := rig.pub.results(t)
	if len(results) != 1 || results[0].Status != effector.StatusOK || results[0].Output["reused"] != true {
		t.Fatalf("attachment reconciliation results = %#v", results)
	}
}

func testRecheckLockBudgetProducesLockBusy(t *testing.T) {
	rig := newTestRig(t)
	fakeNow := *rig.now
	e := rig.effector(t, func(cfg *Config) {
		cfg.Rate = rig.rate
		cfg.Now = func() time.Time { return fakeNow }
		cfg.Sleep = func(_ context.Context, delay time.Duration) error {
			fakeNow = fakeNow.Add(delay)
			return nil
		}
	})
	processor := rig.processor(t, e, "comment")
	cmd := rig.command(t, "comment", 1, commentArgs("v2:cmd:locked"))
	marker := effector.NewSentMarker(cmd, effector.Identity{Issue: "ITI-1", Marker: "v2:cmd:locked"}, rig.now.Add(-time.Minute))
	marker.CommandSeq = 1
	encoded, err := effector.EncodeSent(marker)
	if err != nil {
		t.Fatal(err)
	}
	rig.effects.now = func() time.Time { return marker.SentAt }
	if _, err := rig.effects.Create(context.Background(), "sent."+cmd.CmdID, encoded); err != nil {
		t.Fatal(err)
	}
	rig.effects.now = func() time.Time { return *rig.now }
	deferRecord, err := effector.EncodeDefer(effector.DeferRecord{V: 1, LockCount: processor.manifest.Limits.LockMax, Reservations: []effector.Reservation{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rig.effects.Create(context.Background(), "defer."+cmd.CmdID, deferRecord); err != nil {
		t.Fatal(err)
	}
	holder := rig.effector(t, func(cfg *Config) { cfg.Instance = "lock-holder" })
	lease, lockFailure := holder.acquireLock(context.Background(), "yt.ITI-1", "other")
	if lockFailure != nil {
		t.Fatal(lockFailure)
	}
	defer lease.release()
	rechecker, err := NewRechecker(e, map[string]*Processor{"comment": processor}, nil)
	if err != nil {
		t.Fatal(err)
	}
	frame, err := recheckFrame(cmd.CmdID, "lock-test", *rig.now)
	if err != nil {
		t.Fatal(err)
	}
	delivery := &testDelivery{data: frame, delivered: 1}
	if err := rechecker.Handle(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	results := rig.pub.results(t)
	if len(results) != 1 || results[0].Error == nil || results[0].Error.Class != effector.ClassTransient || results[0].Error.Code != primitive.CodeLockBusy {
		t.Fatalf("recheck lock-budget results = %#v", results)
	}
	_, term, naks := delivery.state()
	if term != 1 || len(naks) != 0 {
		t.Fatalf("recheck lock-budget settlement: term=%d naks=%v", term, naks)
	}
}

func testSecondCreateCommandUsesOwnerSendTime(t *testing.T) {
	rig, _, firstProcessor, first, marker := lostCreateProcessor(t, 3)
	if err := firstProcessor.Handle(context.Background(), rig.delivery(t, first, 1)); err != nil {
		t.Fatal(err)
	}
	second := rig.command(t, "create_issue", 2, createArgsForTest(marker))
	secondEffector := rig.effector(t, func(cfg *Config) { cfg.Instance = "yt-second" })
	openCreateGate(secondEffector, "ITI")
	secondProcessor := rig.processor(t, secondEffector, "create_issue")
	rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, []any{ownSearchIssue("ITI-77", marker, 100)})))
	*rig.now = rig.now.Add(10 * time.Second)
	second.NotAfter = rig.now.Add(-time.Second)
	delivery := rig.delivery(t, second, 1)
	if err := secondProcessor.Handle(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	results := rig.pub.results(t)
	if len(results) != 1 || results[0].CmdID != second.CmdID || results[0].Status != effector.StatusOK || results[0].Output["reused"] != true {
		t.Fatalf("second create did not reconcile on the owner's schedule: %#v", results)
	}
	if rig.effects.exists("sent." + second.CmdID) {
		t.Fatal("second create created a sent marker without sending a write")
	}
	postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
	if len(rig.server.RequestsOf(postPath)) != 1 || len(rig.server.RequestsOf(searchPath("ITI", marker, 0))) != 2 {
		t.Fatalf("second create requests: posts=%d searches=%d", len(rig.server.RequestsOf(postPath)), len(rig.server.RequestsOf(searchPath("ITI", marker, 0))))
	}
}

func testReusedCreateDoesNotCreateSentMarker(t *testing.T) {
	rig := newTestRig(t)
	e := rig.effector(t)
	openCreateGate(e, "ITI")
	marker := validMarker()
	rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, []any{ownSearchIssue("ITI-79", marker, 100)})))
	processor := rig.processor(t, e, "create_issue")
	cmd := rig.command(t, "create_issue", 1, createArgsForTest(marker))
	if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
		t.Fatal(err)
	}
	results := rig.pub.results(t)
	if len(results) != 1 || results[0].Status != effector.StatusOK || results[0].Output["reused"] != true {
		t.Fatalf("reused create results = %#v", results)
	}
	if rig.effects.exists("sent." + cmd.CmdID) {
		t.Fatal("pre-create search reuse created a sent marker")
	}
}

type fixedTokenSource string

func (s fixedTokenSource) Token() string         { return string(s) }
func (s fixedTokenSource) Reload() (bool, error) { return false, nil }

func testFailureRecordsAndLogsAreSecretSafe(t *testing.T) {
	const token = "loopback-secret-token"
	const addition = "sensitive append payload"
	const original = "sensitive original comment"
	rig := newTestRig(t)
	comment := map[string]any{"id": "c3", "text": original + "\n" + primitive.MarkerLine("Comment", "v2:agg:yt_repeat-ITI-1"), "created": 1, "updated": 2, "deleted": false, "author": map[string]any{"login": "aegis-bot"}}
	rig.server.Set(rawCommentPath("ITI-1", "c3"), testAnswer(jsonBody(t, comment)))
	writePath := uri("/api/issues/ITI-1/comments/c3", map[string][]string{"fields": {"id,updated"}})
	rig.server.Set(writePath, testAnswerWithStatus(http.StatusForbidden, `{"error":"sensitive upstream body"}`))
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	e := rig.effector(t, func(cfg *Config) {
		cfg.Tokens = fixedTokenSource(token)
		cfg.Logger = logger
	})
	processor, err := NewProcessor(e, "append_comment", rig.pub, logger)
	if err != nil {
		t.Fatal(err)
	}
	cmd := rig.command(t, "append_comment", 1, map[string]any{"issue": "ITI-1", "comment_id": "c3", "text": addition, "part": "v2:agg:p4"})
	if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
		t.Fatal(err)
	}
	results := rig.pub.results(t)
	if len(results) != 1 || results[0].Error == nil || results[0].Error.Class != effector.ClassUnauthorized || results[0].Error.Code != primitive.CodeHTTP403 {
		t.Fatalf("append failure results = %#v", results)
	}
	for _, request := range rig.server.Requests() {
		if request.Header.Get("Authorization") != "Bearer "+token {
			t.Fatal("loopback request did not use the configured token source")
		}
	}
	rig.effects.mu.Lock()
	stored := make([]string, 0, len(rig.effects.entries))
	for _, entry := range rig.effects.entries {
		stored = append(stored, string(entry.value))
	}
	rig.effects.mu.Unlock()
	rig.pub.mu.Lock()
	published := append([]published(nil), rig.pub.messages...)
	rig.pub.mu.Unlock()
	for _, material := range []string{logs.String(), strings.Join(stored, "\n")} {
		for _, forbidden := range []string{token, addition, original, "sensitive upstream body", "Authorization"} {
			if strings.Contains(material, forbidden) {
				t.Fatalf("secret or payload leaked into records/logs: %q", forbidden)
			}
		}
	}
	for _, message := range published {
		for _, forbidden := range []string{token, addition, original, "sensitive upstream body", "Authorization"} {
			if strings.Contains(string(message.data), forbidden) {
				t.Fatalf("secret or payload leaked into a published envelope: %q", forbidden)
			}
		}
	}
	// PRIM-18 "YouTrack error log": the record names the route template, the
	// issue and http_403 (the negative half is asserted above on all logs).
	var record string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, `msg="effect upstream failure"`) {
			if record != "" {
				t.Fatalf("more than one upstream failure record:\n%s", logs.String())
			}
			record = line
		}
	}
	for _, want := range []string{"level=WARN", "op=append_comment", "method=POST", "route=/api/issues/{issue}/comments/{id}", "issue=ITI-1", "status=403", "class=unauthorized", "code=http_403"} {
		if !strings.Contains(record, want) {
			t.Fatalf("upstream failure record %q lacks %q\nlogs:\n%s", record, want, logs.String())
		}
	}
	if strings.Contains(record, "comments/c3") || strings.Contains(record, "ITI-1/") {
		t.Fatalf("upstream failure record carries the request path instead of the route template: %q", record)
	}
}
