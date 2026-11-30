package youtrack

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/testyt"
)

func rawCommentPath(issue, id string) string {
	return uri("/api/issues/"+issue+"/comments/"+id, map[string][]string{"fields": {"id,text,deleted,updated,author(login)"}})
}

func rawCommentDeletePath(issue, id string) string {
	return "/api/issues/" + issue + "/comments/" + id
}

func TestYTE_16_CountComments(t *testing.T) {
	t.Run("Module asks how many comments there are", func(t *testing.T) {
		rig := newTestRig(t)
		comments := make([]any, 0, 7)
		for i := 0; i < 5; i++ {
			marker := "v2:agg:batch-" + string(rune('a'+i))
			text := "note\n" + partLine("v2:agg:p1") + "\n" + primitive.MarkerLine("Comment", marker)
			comments = append(comments, map[string]any{"id": "c" + itoa(i+1), "text": text, "created": int64(i + 1), "updated": int64(i + 2), "deleted": false, "author": map[string]any{"login": "aegis-bot"}})
		}
		comments = append(comments,
			map[string]any{"id": "c6", "text": "own but unmarked", "created": 6, "updated": 6, "deleted": false, "author": map[string]any{"login": "aegis-bot"}},
			map[string]any{"id": "c7", "text": "human\n" + primitive.MarkerLine("Comment", "v2:agg:batch-z"), "created": 7, "updated": 7, "deleted": false, "author": map[string]any{"login": "human"}})
		rig.server.Set(commentsPath("ITI-1", 0), testAnswer(jsonBody(t, comments)))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "count_comments", 1, map[string]any{"issue": "ITI-1", "marker_kind": "Comment", "marker_prefix": "v2:agg:"})))
		if output["total"] != 7 || output["own"] != 5 {
			t.Fatalf("counts = %#v", output)
		}
		items := output["items"].([]map[string]any)
		if len(items) != 5 {
			t.Fatalf("items = %d, want 5", len(items))
		}
		for i, item := range items {
			if item["comment_id"] != "c"+itoa(i+1) || item["marker_kind"] != "Comment" || item["parts"] != 1 || item["size"].(int) == 0 {
				t.Fatalf("item %d = %#v", i, item)
			}
			if _, leaked := item["text"]; leaked {
				t.Fatal("count_comments returned text")
			}
		}
	})

	t.Run("Ten full pages are truncated", func(t *testing.T) {
		rig := newTestRig(t)
		for page := 0; page < 10; page++ {
			comments := make([]any, 100)
			for i := range comments {
				id := "c-" + itoa(page) + "-" + itoa(i)
				comments[i] = rawOwnComment(id, "v2:agg:batch", int64(page*100+i+1))
			}
			rig.server.Set(commentsPath("ITI-1", page*100), testAnswer(jsonBody(t, comments)))
		}
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "count_comments", 1, map[string]any{"issue": "ITI-1", "marker_prefix": "v1:enrichment:"})))
		if output["total"] != 1000 || output["own"] != 1000 || output["truncated"] != true || len(output["items"].([]map[string]any)) != 0 {
			t.Fatalf("truncated count output = %#v", output)
		}
	})

	t.Run("Absent issue", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(commentsPath("ITI-404", 0), testAnswerWithStatus(http.StatusNotFound, `{}`))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "count_comments", 1, map[string]any{"issue": "ITI-404"})))
		if output["outcome"] != "not_found" {
			t.Fatalf("output = %#v", output)
		}
	})
	t.Run("Mistyped marker filters never reach upstream", testCountRejectsMistypedMarkerFilters)
	t.Run("Output remains within the shared cap", testCountOutputIsCapped)
}

func TestYTE_17_DeleteComments(t *testing.T) {
	t.Run("Delete after a lost answer", func(t *testing.T) {
		rig := newTestRig(t)
		comments := []any{rawOwnComment("c1", "v2:agg:one", 1), rawOwnComment("c2", "v2:agg:two", 2)}
		rig.server.Set(commentsPath("ITI-1", 0), testAnswer(jsonBody(t, comments)))
		rig.server.Set(rawCommentDeletePath("ITI-1", "c1"), testAnswer(`{}`))
		rig.server.Set(rawCommentDeletePath("ITI-1", "c2"), testyt.Answer{Body: `{}`, Delay: 80 * time.Millisecond})
		e := rig.effector(t, func(cfg *Config) { cfg.Client = boundOnly(20*time.Millisecond, rawCommentDeletePath("ITI-1", "c2")) })
		cmd := rig.command(t, "delete_comments", 1, map[string]any{"issue": "ITI-1", "comment_ids": []any{"c1", "c2"}})
		requireFailure(t, executeOperation(t, e, cmd), effector.ClassTimeout, primitive.CodeTimeout)
		rig.server.Set(commentsPath("ITI-1", 0), testAnswer("[]"))
		output := requireOK(t, executeOperation(t, e, cmd))
		absent := output["already_absent"].([]string)
		if len(absent) != 2 || absent[1] != "c2" {
			t.Fatalf("already_absent = %#v", absent)
		}
		if len(rig.server.RequestsOf(rawCommentDeletePath("ITI-1", "c1"))) != 1 || len(rig.server.RequestsOf(rawCommentDeletePath("ITI-1", "c2"))) != 1 {
			t.Fatal("deleted comments were deleted again")
		}
	})

	t.Run("Human comment refused", func(t *testing.T) {
		rig := newTestRig(t)
		comment := rawOwnComment("c9", "v2:agg:human", 1)
		comment["author"] = map[string]any{"login": "human"}
		rig.server.Set(commentsPath("ITI-1", 0), testAnswer(jsonBody(t, []any{comment})))
		result := executeOperation(t, rig.effector(t), rig.command(t, "delete_comments", 1, map[string]any{"issue": "ITI-1", "comment_ids": []any{"c9"}}))
		requireFailure(t, result, effector.ClassPrecondition, primitive.CodeNotOwnComment)
		if result.Failure.Message != "c9" || len(rig.server.RequestsOf(rawCommentDeletePath("ITI-1", "c9"))) != 0 {
			t.Fatalf("human comment outcome = %#v", result.Failure)
		}
		e := rig.effector(t)
		processor := rig.processor(t, e, "delete_comments")
		cmd := rig.command(t, "delete_comments", 2, map[string]any{"issue": "ITI-1", "comment_ids": []any{"c9"}})
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Error == nil || results[0].Error.Message != "c9" {
			t.Fatalf("final not-own error = %#v", results)
		}
		stored, err := effector.DecodeResult(rig.effects.value(t, "done."+cmd.CmdID))
		if err != nil || stored.Error.Message != "c9" {
			t.Fatalf("stored not-own error = %#v, %v", stored.Error, err)
		}
	})
	t.Run("Fifty ids use per-request tokens", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate })
		rig.server.Set(commentsPath("ITI-1", 0), testAnswer(jsonBody(t, []any{rawOwnComment("c0", "v2:agg:zero", 1), rawOwnComment("c1", "v2:agg:one", 2)})))
		rig.server.Set(rawCommentDeletePath("ITI-1", "c0"), testAnswer(`{}`))
		rig.server.Set(rawCommentDeletePath("ITI-1", "c1"), testAnswer(`{}`))
		ids := make([]any, 50)
		for i := range ids {
			ids[i] = "c" + itoa(i)
		}
		processor := rig.processor(t, e, "delete_comments")
		cmd := rig.command(t, "delete_comments", 1, map[string]any{"issue": "ITI-1", "comment_ids": ids})
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusOK {
			t.Fatalf("50-id delete results = %#v", results)
		}
		deleted, _ := results[0].Output["deleted"].([]any)
		absent, _ := results[0].Output["already_absent"].([]any)
		if len(deleted) != 2 || len(absent) != 48 {
			t.Fatalf("delete output = %#v", results[0].Output)
		}
	})
	t.Run("Truncated list is a terminal precondition", testDeleteTruncationIsTerminalPrecondition)
}

func TestYTE_18_AppendComment(t *testing.T) {
	t.Run("Append after a lost answer", func(t *testing.T) {
		rig := newTestRig(t)
		text := "note\n" + partLine("v2:agg:p4") + "\n" + primitive.MarkerLine("Comment", "v2:agg:yt_repeat-ITI-1")
		comment := map[string]any{"id": "c3", "text": text, "created": 1, "updated": 2, "deleted": false, "author": map[string]any{"login": "aegis-bot"}}
		rig.server.Set(rawCommentPath("ITI-1", "c3"), testAnswer(jsonBody(t, comment)))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "append_comment", 1, map[string]any{"issue": "ITI-1", "comment_id": "c3", "text": "addition", "part": "v2:agg:p4"})))
		if output["reused"] != true || len(rig.server.RequestsOf(uri("/api/issues/ITI-1/comments/c3", map[string][]string{"fields": {"id,updated"}}))) != 0 {
			t.Fatalf("append was not reused: %#v", output)
		}
	})

	t.Run("Concurrent edit after a lost answer", func(t *testing.T) {
		rig := newTestRig(t)
		text := "note\n" + primitive.MarkerLine("Comment", "v2:agg:yt_repeat-ITI-1")
		first := map[string]any{"id": "c3", "text": text, "created": 1, "updated": 2, "deleted": false, "author": map[string]any{"login": "aegis-bot"}}
		second := map[string]any{"id": "c3", "text": text, "created": 1, "updated": 3, "deleted": false, "author": map[string]any{"login": "aegis-bot"}}
		rig.server.Set(rawCommentPath("ITI-1", "c3"), testAnswer(jsonBody(t, first)), testAnswer(jsonBody(t, second)))
		path := uri("/api/issues/ITI-1/comments/c3", map[string][]string{"fields": {"id,updated"}})
		rig.server.Set(path, testyt.Answer{Body: `{"id":"c3","updated":3}`, Delay: 80 * time.Millisecond})
		e := rig.effector(t, func(cfg *Config) { cfg.Client = boundOnly(20*time.Millisecond, path) })
		cmd := rig.command(t, "append_comment", 1, map[string]any{"issue": "ITI-1", "comment_id": "c3", "text": "addition", "part": "v2:agg:p4"})
		requireFailure(t, executeOperation(t, e, cmd), effector.ClassTimeout, primitive.CodeTimeout)
		requireFailure(t, executeOperation(t, e, cmd), effector.ClassPrecondition, primitive.CodeConcurrentChange)
		if len(rig.server.RequestsOf(path)) != 1 {
			t.Fatal("concurrent append overwrote an edited comment")
		}
	})

	t.Run("Comment full", func(t *testing.T) {
		rig := newTestRig(t)
		text := strings.Repeat("x", 16_200) + "\n" + primitive.MarkerLine("Comment", "v2:agg:yt_repeat-ITI-1")
		comment := map[string]any{"id": "c3", "text": text, "created": 1, "updated": 2, "deleted": false, "author": map[string]any{"login": "aegis-bot"}}
		rig.server.Set(rawCommentPath("ITI-1", "c3"), testAnswer(jsonBody(t, comment)))
		cmd := rig.command(t, "append_comment", 1, map[string]any{"issue": "ITI-1", "comment_id": "c3", "text": strings.Repeat("y", 300), "part": "v2:agg:p4"})
		requireFailure(t, executeOperation(t, rig.effector(t), cmd), effector.ClassPrecondition, primitive.CodeCommentFull)
		if len(rig.server.RequestsOf(uri("/api/issues/ITI-1/comments/c3", map[string][]string{"fields": {"id,updated"}}))) != 0 || rig.effects.exists("pre."+cmd.CmdID) {
			t.Fatal("full append caused a write or pre-read record")
		}
	})

	t.Run("Append writes one bounded part", func(t *testing.T) {
		rig := newTestRig(t)
		text := "note\n" + primitive.MarkerLine("Comment", "v2:agg:yt_repeat-ITI-1")
		comment := map[string]any{"id": "c3", "text": text, "created": 1, "updated": 2, "deleted": false, "author": map[string]any{"login": "aegis-bot"}}
		rig.server.Set(rawCommentPath("ITI-1", "c3"), testAnswer(jsonBody(t, comment)))
		path := uri("/api/issues/ITI-1/comments/c3", map[string][]string{"fields": {"id,updated"}})
		rig.server.Set(path, testAnswer(`{"id":"c3","updated":3}`))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "append_comment", 1, map[string]any{"issue": "ITI-1", "comment_id": "c3", "text": "addition", "part": "v2:agg:p4"})))
		if output["reused"] != false {
			t.Fatalf("output = %#v", output)
		}
		requests := rig.server.RequestsOf(path)
		if len(requests) != 1 {
			t.Fatalf("append posts = %d", len(requests))
		}
		var body map[string]string
		if err := json.Unmarshal(requests[0].Body, &body); err != nil {
			t.Fatal(err)
		}
		if len(body["text"]) > 16<<10 || !strings.HasSuffix(body["text"], partLine("v2:agg:p4")+"\n"+primitive.MarkerLine("Comment", "v2:agg:yt_repeat-ITI-1")) || !strings.Contains(body["text"], "\n\naddition\n") {
			t.Fatalf("appended text = %q", body["text"])
		}
	})
}

func TestYTE_19_AegisIDFieldAndCreateGate(t *testing.T) {
	t.Run("Field missing in one project", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(fieldCheckPath("ITI"), testAnswer(`[{"field":{"name":"Aegis ID"}}]`))
		rig.server.Set(fieldCheckPath("OPS"), testAnswer(`[{"field":{"name":"Other"}}]`))
		e := rig.effector(t, func(cfg *Config) { cfg.Projects = []string{"ITI", "OPS"} })
		e.Preflight(context.Background())
		if e.Manifest().Gates["aegis_id_field"] != "closed" {
			t.Fatal("missing OPS field did not close the global create gate")
		}
		before := len(rig.server.Requests())
		result := executeOperation(t, e, rig.command(t, "create_issue", 1, createArgsForTest(validMarker())))
		requireFailure(t, result, effector.ClassPrecondition, primitive.CodeCreateGateClosed)
		if len(rig.server.Requests()) != before {
			t.Fatal("closed gate sent a create-related request")
		}
		rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, issueWithFields("ITI-1", "Open", "Normal"))))
		if output := requireOK(t, executeOperation(t, e, rig.command(t, "get_issue", 1, map[string]any{"issue": "ITI-1"}))); output["issue"] != "ITI-1" {
			t.Fatalf("read was gated: %#v", output)
		}
	})

	t.Run("Grace default used", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		rig.server.Set(fieldCheckPath("ITI"), testAnswer(`[{"field":{"name":"Aegis ID"}}]`))
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer("[]"))
		rig.server.Set(uri("/api/admin/projects/ITI", map[string][]string{"fields": {"id"}}), testAnswer(`{"id":"project-1"}`))
		postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
		rig.server.Set(postPath, testyt.Answer{Body: `{"id":"2-77","idReadable":"ITI-77"}`, Delay: 80 * time.Millisecond})
		e := rig.effector(t, func(cfg *Config) {
			cfg.CreateGrace = 0
			cfg.Client = boundOnly(20*time.Millisecond, postPath)
		})
		e.Preflight(context.Background())
		if e.Manifest().Gates["aegis_id_field"] != "open" || e.Manifest().Ops["create_issue"].Reconcile.Grace != 60*time.Second {
			t.Fatal("default grace or open gate missing")
		}
		processor := rig.processor(t, e, "create_issue")
		cmd := rig.command(t, "create_issue", 1, createArgsForTest(marker))
		first := rig.delivery(t, cmd, 1)
		if err := processor.Handle(context.Background(), first); err != nil {
			t.Fatal(err)
		}
		_, _, naks := first.state()
		if len(naks) != 1 || naks[0] != 60*time.Second {
			t.Fatalf("lost answer delay = %#v", naks)
		}
		early := rig.delivery(t, cmd, 2)
		if err := processor.Handle(context.Background(), early); err != nil {
			t.Fatal(err)
		}
		if len(rig.server.RequestsOf(searchPath("ITI", marker, 0))) != 1 {
			t.Fatal("post-loss search ran before 60 seconds")
		}
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, []any{ownSearchIssue("ITI-77", marker, 100)})))
		*rig.now = rig.now.Add(60 * time.Second)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 3)); err != nil {
			t.Fatal(err)
		}
		if len(rig.pub.results(t)) != 1 {
			t.Fatal("issue was not reconciled after the default grace")
		}
	})
	t.Run("Probe failure preserves the prior gate", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(fieldCheckPath("ITI"), testAnswer(`[{"field":{"name":"Aegis ID"}}]`))
		rig.server.Set(fieldCheckPath("OPS"), testAnswer(`[{"field":{"name":"Aegis ID"}}]`), testAnswerWithStatus(http.StatusServiceUnavailable, `{}`))
		e := rig.effector(t, func(cfg *Config) { cfg.Projects = []string{"ITI", "OPS"} })
		e.Preflight(context.Background())
		if e.Manifest().Gates["aegis_id_field"] != "open" {
			t.Fatal("initial preflight did not open the gate")
		}
		e.Preflight(context.Background())
		if e.Manifest().Gates["aegis_id_field"] != "open" {
			t.Fatal("a failed probe closed the prior open gate")
		}
	})
	t.Run("Not attached in one project closes the gate despite a failed probe", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(fieldCheckPath("ITI"), testAnswer(`[{"field":{"name":"Aegis ID"}}]`), testAnswerWithStatus(http.StatusServiceUnavailable, `{}`))
		rig.server.Set(fieldCheckPath("OPS"), testAnswer(`[{"field":{"name":"Aegis ID"}}]`), testAnswer(`[{"field":{"name":"Other"}}]`))
		e := rig.effector(t, func(cfg *Config) { cfg.Projects = []string{"ITI", "OPS"} })
		e.Preflight(context.Background())
		if e.Manifest().Gates["aegis_id_field"] != "open" {
			t.Fatal("initial preflight did not open the gate")
		}
		e.Preflight(context.Background())
		if e.Manifest().Gates["aegis_id_field"] != "closed" {
			t.Fatal("a definite not-attached answer in OPS did not close the gate")
		}
		marker := validMarker()
		processor := rig.processor(t, e, "create_issue")
		delivery := rig.delivery(t, rig.command(t, "create_issue", 1, createArgsForTest(marker)), 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Error == nil || results[0].Error.Class != effector.ClassPrecondition || results[0].Error.Code != primitive.CodeCreateGateClosed {
			t.Fatalf("create for ITI results = %#v", results)
		}
		if requests := len(rig.server.Requests()); requests != 4 {
			t.Fatalf("requests = %d, want the 4 preflight probes only: %#v", requests, rig.server.Requests())
		}
		if rig.effects.exists(intentKey(marker)) {
			t.Fatal("gated create stored an intent")
		}
	})
}

func TestYTE_20_WhatAegisMayWrite(t *testing.T) {
	t.Run("State not listed", func(t *testing.T) {
		rig := newTestRig(t)
		result := executeOperation(t, rig.effector(t), rig.command(t, "set_state", 1, map[string]any{"issue": "ITI-1", "state": "Fixed"}))
		requireFailure(t, result, effector.ClassInvalid, primitive.CodeBadState)
		if len(rig.server.Requests()) != 0 {
			t.Fatal("unlisted state sent a request")
		}
	})

	t.Run("Relink writes the duplicates link", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(issuePath("ITI-5"), testAnswer(jsonBody(t, issueWithFields("ITI-5", "Open", "Normal"))))
		rig.server.Set(linkTypesPath(0), testAnswer(`[{"id":"dup","name":"Duplicate","sourceToTarget":"duplicates","targetToSource":"is duplicated by"}]`))
		path := uri("/api/issues/ITI-5/links/dups/issues", map[string][]string{"fields": {"id"}})
		rig.server.Set(path, testAnswer(`{"id":"link-1"}`))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "link_issues", 1, map[string]any{"issue": "ITI-5", "other": "ITI-3", "link_type": "duplicates"})))
		if output["changed"] != true || len(rig.server.RequestsOf(path)) != 1 {
			t.Fatalf("relink output = %#v", output)
		}
		if !strings.Contains(string(rig.server.RequestsOf(path)[0].Body), `"idReadable":"ITI-3"`) {
			t.Fatalf("link body = %s", rig.server.RequestsOf(path)[0].Body)
		}
	})

	t.Run("Tag not listed", func(t *testing.T) {
		rig := newTestRig(t)
		args := createArgsForTest(validMarker())
		args["tags"] = []any{"unlisted"}
		result := executeOperation(t, rig.effector(t), rig.command(t, "create_issue", 1, args))
		requireFailure(t, result, effector.ClassInvalid, primitive.CodeBadTag)
		if len(rig.server.Requests()) != 0 {
			t.Fatal("unlisted tag sent a request")
		}
	})
	t.Run("Undirected type name does not choose a direction", testUndirectedLinkNameDoesNotChooseDirection)
}

func TestYTE_21_OwnCommentRecognition(t *testing.T) {
	t.Run("Forged marker by another user", func(t *testing.T) {
		rig := newTestRig(t)
		comment := rawOwnComment("c9", "v2:cmd:x", 1)
		comment["author"] = map[string]any{"login": "human"}
		rig.server.Set(commentsPath("ITI-1", 0), testAnswer(jsonBody(t, []any{comment})))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "count_comments", 1, map[string]any{"issue": "ITI-1", "marker_kind": "Comment"})))
		if output["total"] != 1 || output["own"] != 0 || len(output["items"].([]map[string]any)) != 0 {
			t.Fatalf("forged comment counted: %#v", output)
		}
	})

	t.Run("Marker line moved by an edit", func(t *testing.T) {
		rig := newTestRig(t)
		comment := rawOwnComment("c3", "v2:agg:x", 1)
		comment["text"] = "note\n" + primitive.MarkerLine("Comment", "v2:agg:x") + "\nedited"
		rig.server.Set(rawCommentPath("ITI-1", "c3"), testAnswer(jsonBody(t, comment)))
		result := executeOperation(t, rig.effector(t), rig.command(t, "append_comment", 1, map[string]any{"issue": "ITI-1", "comment_id": "c3", "text": "addition", "part": "v2:agg:p4"}))
		requireFailure(t, result, effector.ClassPrecondition, primitive.CodeNotOwnComment)
	})
}

func TestYTE_22_EventualOutcomeOfEveryWrite(t *testing.T) {
	t.Run("Comment lost and not stored", func(t *testing.T) {
		rig := newTestRig(t)
		marker := "v2:cmd:lost"
		listPath := primitiveCommentsPath("ITI-1", 0)
		rig.server.Set(listPath, testAnswer("[]"), testAnswer("[]"), testAnswer(jsonBody(t, []any{map[string]any{"id": "c1", "text": "note\n" + primitive.MarkerLine("Comment", marker), "created": 1, "deleted": false, "author": map[string]any{"login": "aegis-bot"}}})))
		postPath := primitivePostCommentPath("ITI-1")
		rig.server.Set(postPath, testyt.Answer{Body: commentPostBody("c1", marker), Delay: 80 * time.Millisecond}, testAnswer(commentPostBody("c1", marker)))
		e := rig.effector(t, func(cfg *Config) { cfg.Client = boundFirst(20*time.Millisecond, postPath) })
		processor := rig.processor(t, e, "comment")
		cmd := rig.command(t, "comment", 1, commentArgs(marker))
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		*rig.now = rig.now.Add(10 * time.Second)
		second := rig.delivery(t, cmd, 2)
		if err := processor.Handle(context.Background(), second); err != nil {
			t.Fatal(err)
		}
		if len(rig.pub.results(t)) != 0 {
			t.Fatal("repeat published an intermediate comment result")
		}
		*rig.now = rig.now.Add(10 * time.Second)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 3)); err != nil {
			t.Fatal(err)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusOK || results[0].Output["comment_id"] != "c1" {
			t.Fatalf("comment results = %#v", results)
		}
		posts := rig.server.RequestsOf(postPath)
		if len(posts) != 2 || string(posts[0].Body) != string(posts[1].Body) {
			t.Fatalf("comment repeat changed its marker/body: %d posts", len(posts))
		}
	})

	t.Run("Caller sees one result", func(t *testing.T) {
		rig, _, processor, cmd, marker := lostCreateProcessor(t, 3)
		postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
		rig.server.Set(postPath, testyt.Answer{Body: `{"id":"2-77","idReadable":"ITI-77"}`, Delay: 80 * time.Millisecond}, testAnswer(`{"id":"2-77","idReadable":"ITI-77"}`))
		for number := uint64(1); number <= 3; number++ {
			if number > 1 {
				*rig.now = rig.now.Add(10 * time.Second)
			}
			if err := processor.Handle(context.Background(), rig.delivery(t, cmd, number)); err != nil {
				t.Fatal(err)
			}
			if len(rig.pub.results(t)) != 0 {
				t.Fatalf("intermediate result after delivery %d", number)
			}
		}
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, []any{ownSearchIssue("ITI-77", marker, 100)})))
		*rig.now = rig.now.Add(10 * time.Second)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 4)); err != nil {
			t.Fatal(err)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusOK || results[0].Output["issue"] != "ITI-77" {
			t.Fatalf("final results = %#v", results)
		}
	})
	t.Run("Attachment repeat does not perform another list", testAttachmentRepeatDoesNotListAgain)
	t.Run("Failure records and logs are secret safe", testFailureRecordsAndLogsAreSecretSafe)
}
