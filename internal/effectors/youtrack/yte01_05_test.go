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

func TestYTE_1_OperationSetAndClasses(t *testing.T) {
	t.Run("Manifest mapping", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(fieldCheckPath("ITI"), testAnswer(`[{"field":{"name":"Aegis ID"}}]`))
		e := rig.effector(t)
		e.Preflight(context.Background())
		manifest := e.Manifest()
		// The binary registers this manifest through registry.Agent.RegisterEffector
		// (REG-3 validation, cmd/aegis registryManifest); that the real YouTrack
		// manifest passes it is asserted by cmd/aegis.TestRLM_1_LiveManifestPoliciesMergeIntoBothLimiters
		// and, for a running effector role, cmd/aegis.TestYTE_14_LiveDuplicateIssuesCounted.
		if len(manifest.Ops) != len(operationClasses) || len(operationClasses) != 13 {
			t.Fatalf("operations = %d, want 13", len(manifest.Ops))
		}
		for name, wanted := range map[string]effector.OperationClass{
			"create_issue": effector.WriteNonIdempotent, "count_comments": effector.Read,
			"delete_comments": effector.WriteIdempotent, "append_comment": effector.WriteIdempotent,
		} {
			if got := manifest.Ops[name].Class; got != wanted {
				t.Errorf("%s class = %s, want %s", name, got, wanted)
			}
		}
		op := manifest.Ops["comment"]
		policies := op.Limits.Rate.Policies
		if len(policies) != 2 || policies[0].KeyTemplate != ReadRateKey || policies[0].Rate != 5 || policies[0].Burst != 10 || policies[0].ReserveMax != 10 ||
			policies[1].KeyTemplate != WriteRateKey || policies[1].Rate != 2 || policies[1].Burst != 4 || policies[1].ReserveMax != 4 {
			t.Fatalf("policies = %#v", policies)
		}
		if strings.Join(op.Limits.Rate.PauseGroup, ",") != ReadRateKey+","+WriteRateKey {
			t.Fatalf("pause group = %#v", op.Limits.Rate.PauseGroup)
		}
		identity := manifest.Identity.(map[string]any)
		if identity["youtrack_login"] != "aegis-bot" || manifest.Gates["aegis_id_field"] != "open" || manifest.Gates["own_user"] != "known" || manifest.ReplicasMax != 3 {
			t.Fatalf("identity/gates = %#v %#v", manifest.Identity, manifest.Gates)
		}
		encoded, err := json.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(encoded), "live_instance") || strings.Contains(string(encoded), "instance_count") {
			t.Fatalf("manifest contains a live count: %s", encoded)
		}
		for name, operation := range manifest.Ops {
			if operation.Class == effector.Read && operation.Limits.LockMax != 0 {
				t.Errorf("read operation %s declares lock_max %d", name, operation.Limits.LockMax)
			}
		}
	})

	t.Run("Comment limits match the RLM-6 delivery bound", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t)
		e.Preflight(context.Background())
		manifest := e.Manifest()
		limits := manifest.Ops["comment"].Limits
		// RLM-6's scenario fixes the comment manifest limits; with them the
		// consumer derivation MaxDeliver = 5 + 3*(1+3) + 3 + 30 is 50.
		if limits.MaxAttempts != 5 || limits.RepeatMax != 3 || limits.DeferMax != 3 || limits.LockMax != 30 {
			t.Fatalf("comment limits = attempts %d repeat %d defer %d lock %d, want 5/3/3/30 (RLM-6)",
				limits.MaxAttempts, limits.RepeatMax, limits.DeferMax, limits.LockMax)
		}
		if got := effector.OperationConsumerSpec("youtrack", "comment", manifest.Ops["comment"]).MaxDeliver; got != 50 {
			t.Fatalf("comment consumer MaxDeliver = %d, want 50 (RLM-6)", got)
		}
	})

	t.Run("Removed verb", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t)
		if _, ok := e.Operation("delete_issue"); ok {
			t.Fatal("delete_issue was registered")
		}
		result := executeOperation(t, e, rig.command(t, "delete_issue", 1, map[string]any{"issue": "ITI-1"}))
		requireFailure(t, result, effector.ClassInvalid, effector.CodeUnknownOperation)
		if requests := rig.server.Requests(); len(requests) != 0 {
			t.Fatalf("removed verb sent %d requests", len(requests))
		}
	})

	t.Run("Retained enrichment verbs", func(t *testing.T) {
		rig := newTestRig(t)
		data := []byte("loopback-png")
		blobs := &testBlobStore{}
		ref := primitive.MakeBlobRef(primitive.BlobBucket, "picture", "image/png", data)
		blobs.object = primitive.BlobObject{Ref: ref, Data: data}
		e := rig.effector(t, func(cfg *Config) { cfg.Blobs = blobs })
		attachmentList := uri("/api/issues/ITI-1/attachments", map[string][]string{"fields": {"id,name,size,mimeType,removed,author(login)"}, "$top": {"100"}, "$skip": {"0"}})
		rig.server.Set(attachmentList, testAnswer("[]"), testAnswer("[]"))
		rig.server.Set(primitiveCommentsPath("ITI-1", 0), testAnswer("[]"))
		list := requireOK(t, executeOperation(t, e, rig.command(t, "list_attachments", 1, map[string]any{"issue": "ITI-1"})))
		comments := requireOK(t, executeOperation(t, e, rig.command(t, "list_comments", 1, map[string]any{"issue": "ITI-1"})))
		if list["outcome"] != "empty" || comments["outcome"] != "empty" {
			t.Fatalf("list outcomes = %#v / %#v", list, comments)
		}
		postPath := uri("/api/issues/ITI-1/attachments", map[string][]string{"fields": {"id,name,size,mimeType,removed,author(login)"}})
		rig.server.Set(postPath, testAnswer(`{"id":"a1","name":"aegis-shot-1.png","size":12,"mimeType":"image/png","removed":false,"author":{"login":"aegis-bot"}}`))
		output := requireOK(t, executeOperation(t, e, rig.command(t, "attach", 1, map[string]any{"issue": "ITI-1", "name": "aegis-shot-1.png", "blob": ref})))
		if output["attachment_id"] != "a1" || output["reused"] != false {
			t.Fatalf("attach output = %#v", output)
		}
		posts := rig.server.RequestsOf(postPath)
		if len(posts) != 1 || !strings.Contains(posts[0].Header.Get("Content-Type"), "multipart/form-data") || !strings.Contains(string(posts[0].Body), `filename="aegis-shot-1.png"`) {
			t.Fatalf("attachment request = %#v", posts)
		}
	})
}

func TestYTE_2_AegisMarkerFormats(t *testing.T) {
	t.Run("Issue marker token", func(t *testing.T) {
		// The token aegis2i<link hash>e<episode> is built by ticket.yaml
		// (asserted literally on the real engine by
		// internal/modules/ticket.TestTKM_2_IdentityAndSummaryOnRealEngine);
		// here a real create_issue with link hash 3f2a…9be4 and episode 4868
		// writes it as the Aegis ID field value and not into the description.
		const marker = "aegis2i3f2a000000000000000000000000000000000000000000000000000000009be4e4868"
		rig := newTestRig(t)
		e := rig.effector(t)
		openCreateGate(e, "ITI")
		setCreateDefaults(t, rig, marker, testAnswer(`{"id":"2-80","idReadable":"ITI-80"}`))
		args := createArgsForTest(marker)
		output := requireOK(t, executeOperation(t, e, rig.command(t, "create_issue", 1, args)))
		if output["issue"] != "ITI-80" || output["reused"] != false {
			t.Fatalf("create output = %#v", output)
		}
		posts := rig.server.RequestsOf(uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}}))
		if len(posts) != 1 {
			t.Fatalf("create posts = %d, want 1", len(posts))
		}
		var body struct {
			Description  string `json:"description"`
			CustomFields []struct {
				Name  string `json:"name"`
				Value any    `json:"value"`
			} `json:"customFields"`
		}
		if err := json.Unmarshal(posts[0].Body, &body); err != nil {
			t.Fatal(err)
		}
		if len(body.CustomFields) != 1 || body.CustomFields[0].Name != "Aegis ID" || body.CustomFields[0].Value != marker {
			t.Fatalf("custom fields = %#v, want only Aegis ID %s", body.CustomFields, marker)
		}
		if body.Description != "http://am/x\n\nfiring  AegisRoute  since noon" || strings.Contains(body.Description, "aegis2i") {
			t.Fatalf("description = %q carries a marker or was changed", body.Description)
		}
	})

	t.Run("Malformed issue marker tokens are rejected before any request", func(t *testing.T) {
		hash := "3f2a" + strings.Repeat("0", 56) + "9be4"
		for name, marker := range map[string]string{
			"uppercase hash":           "aegis2i" + strings.ToUpper("3f2a"+strings.Repeat("0", 56)+"9be4") + "e4868",
			"short hash":               "aegis2i" + hash[:63] + "e4868",
			"leading zero episode":     "aegis2i" + hash + "e04868",
			"negative episode":         "aegis2i" + hash + "e-1",
			"missing episode":          "aegis2i" + hash + "e",
			"v1 prefix":                "aegis1i" + hash + "e4868",
			"non-alphanumeric":         "aegis2i" + hash + "e48_68",
			"description-style marker": "Aegis-ID: aegis2i" + hash + "e4868",
		} {
			t.Run(name, func(t *testing.T) {
				rig := newTestRig(t)
				e := rig.effector(t)
				openCreateGate(e, "ITI")
				requireFailure(t, executeOperation(t, e, rig.command(t, "create_issue", 1, createArgsForTest(marker))), effector.ClassInvalid, "bad_marker")
				if requests := rig.server.Requests(); len(requests) != 0 {
					t.Fatalf("malformed marker %q sent %d requests", marker, len(requests))
				}
			})
		}
	})

	t.Run("Part line inside an appended comment", func(t *testing.T) {
		old := "first\n" + primitive.MarkerLine("Comment", "v2:agg:yt_repeat-ITI-1")
		updated, appendFailure := appendPartText(old, "third", "v2:agg:p3")
		if appendFailure != nil {
			t.Fatal(appendFailure)
		}
		lines := strings.Split(updated, "\n")
		if lines[len(lines)-2] != partLine("v2:agg:p3") || lines[len(lines)-1] != primitive.MarkerLine("Comment", "v2:agg:yt_repeat-ITI-1") {
			t.Fatalf("append format = %q", updated)
		}
		if markerFailure := validateText("safe\naEgIs-Fake-ID: forged", 100); markerFailure == nil || markerFailure.Code != primitive.CodeMarkerInText {
			t.Fatalf("marker-like input failure = %#v", markerFailure)
		}
	})
}

func TestYTE_3_MarkerSuppliedByCaller(t *testing.T) {
	t.Run("Re-armed creation keeps the marker", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		args := map[string]any{"project": "ITI", "summary": "firing", "description": "details", "marker": marker}
		first := rig.command(t, "create_issue", 1, args)
		second := rig.command(t, "create_issue", 2, args)
		// The identities of generations 1 and 2 as the effect runtime derives
		// them (EFR-11, internal/effectrt CommandIdentity), pinned as literals:
		// cmd_id differs, effect_key and args.marker stay.
		if first.CmdID != "e0207b341c1731375a22e356340718e9bec422c8" || second.CmdID != "028385bb28634f5cc738091e8b59ca53534a1c71" {
			t.Fatalf("cmd ids = %s / %s", first.CmdID, second.CmdID)
		}
		if first.EffectKey != "ac3cb7e23d2d9b5643426cb82427056de07ff4db" || second.EffectKey != first.EffectKey ||
			first.Args["marker"] != marker || second.Args["marker"] != marker {
			t.Fatalf("semantic identity changed across generations: %s/%s %v/%v", first.EffectKey, second.EffectKey, first.Args["marker"], second.Args["marker"])
		}
		handler, _ := rig.effector(t).Operation("create_issue")
		for _, cmd := range []effector.Command{first, second} {
			identity, identifyFailure := handler.(effector.IdentityProvider).Identify(cmd)
			if identifyFailure != nil || identity.Marker != marker {
				t.Fatalf("identity = %#v, failure = %#v", identity, identifyFailure)
			}
		}
		bad := rig.command(t, "create_issue", 3, map[string]any{"project": "ITI", "summary": "firing", "marker": "derived-from-command"})
		_, identifyFailure := handler.(effector.IdentityProvider).Identify(bad)
		if identifyFailure == nil || identifyFailure.Code != primitive.CodeBadMarker {
			t.Fatalf("bad marker failure = %#v", identifyFailure)
		}
	})

	// EFC-11 on the production YouTrack processor: the caller-supplied
	// attachment name is the identity of the effect, validated against the
	// documented format before any marker or upload, and effect_key/cmd_id
	// never replace it.
	const filename = "aegis-0123456789abcdef-latency.png"
	attachRig := func(t *testing.T) (*testRig, *Processor, map[string]any, string, string) {
		t.Helper()
		rig := newTestRig(t)
		data := []byte("loopback-png")
		blobs := &testBlobStore{}
		ref := primitive.MakeBlobRef(primitive.BlobBucket, "picture", "image/png", data)
		blobs.object = primitive.BlobObject{Ref: ref, Data: data}
		e := rig.effector(t, func(cfg *Config) { cfg.Blobs = blobs })
		listPath := attachmentsPath("ITI-1", 0)
		postPath := uri("/api/issues/ITI-1/attachments", map[string][]string{"fields": {"id,name,size,mimeType,removed,author(login)"}})
		attached := `{"id":"a1","name":"` + filename + `","size":12,"mimeType":"image/png","removed":false,"author":{"login":"aegis-bot"}}`
		rig.server.Set(listPath, testAnswer("[]"), testAnswer("["+attached+"]"))
		rig.server.Set(postPath, testAnswer(attached))
		return rig, rig.processor(t, e, "attach"), map[string]any{"issue": "ITI-1", "name": filename, "blob": ref}, listPath, postPath
	}
	handle := func(t *testing.T, rig *testRig, processor *Processor, cmd effector.Command, number uint64) {
		t.Helper()
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, number)); err != nil {
			t.Fatal(err)
		}
	}
	requireReused := func(t *testing.T, rig *testRig, postPath string, cmd effector.Command) {
		t.Helper()
		if posts := rig.server.RequestsOf(postPath); len(posts) != 1 {
			t.Fatalf("uploads = %d, want 1 (no second upload)", len(posts))
		}
		var found *effector.Result
		results := rig.pub.results(t)
		for index := range results {
			if results[index].CmdID == cmd.CmdID {
				found = &results[index]
			}
		}
		if found == nil || found.Status != effector.StatusOK || found.Output["reused"] != true || found.Output["attachment_id"] != "a1" {
			t.Fatalf("result of %s = %#v, want ok reused a1", cmd.CmdID, results)
		}
	}

	t.Run("EFC-11 re-armed attach after timeout", func(t *testing.T) {
		rig, processor, args, _, postPath := attachRig(t)
		first := rig.command(t, "attach", 1, args)
		handle(t, rig, processor, first, 1)
		second := rig.command(t, "attach", 2, args)
		if second.CmdID == first.CmdID {
			t.Fatal("the re-armed command kept cmd_id")
		}
		handle(t, rig, processor, second, 1)
		requireReused(t, rig, postPath, second)
	})

	t.Run("EFC-11 re-arm two levels up does not duplicate the attachment", func(t *testing.T) {
		rig, processor, args, _, postPath := attachRig(t)
		first := rig.command(t, "attach", 1, args)
		handle(t, rig, processor, first, 1)
		// A new context_alert child: new pid, so cmd_id and effect_key both
		// differ from C1 while the caller-supplied name is the same.
		third := rig.command(t, "attach", 1, args)
		third.Caller.PID = "new-context-alert-pid"
		third.CmdID = "0c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c"
		third.EffectKey = "1d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d"
		third.Corr = "new-context-alert-pid.slot.1"
		if third.EffectKey == first.EffectKey {
			t.Fatal("C3 must carry another effect_key")
		}
		handle(t, rig, processor, third, 1)
		requireReused(t, rig, postPath, third)
	})

	t.Run("EFC-11 crash after external write", func(t *testing.T) {
		rig, processor, args, listPath, postPath := attachRig(t)
		cmd := rig.command(t, "attach", 1, args)
		// The upload happened (the attachment is listed) and the effector
		// crashed after sent.<cmd_id> but before done.<cmd_id>.
		attached := `{"id":"a1","name":"` + filename + `","size":12,"mimeType":"image/png","removed":false,"author":{"login":"aegis-bot"}}`
		rig.server.Set(listPath, testAnswer("["+attached+"]"))
		marker := effector.NewSentMarker(cmd, effector.Identity{Issue: "ITI-1", Name: filename}, rig.now.Add(-time.Minute))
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
		handle(t, rig, processor, cmd, 2)
		if posts := rig.server.RequestsOf(postPath); len(posts) != 0 {
			t.Fatalf("redelivery uploaded again: %d posts", len(posts))
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusOK || results[0].Output["reused"] != true || !rig.effects.exists("done."+cmd.CmdID) {
			t.Fatalf("redelivery results = %#v", results)
		}
	})

	t.Run("EFC-11 caller identity is validated before marker or upload", func(t *testing.T) {
		rig, processor, args, _, _ := attachRig(t)
		args["name"] = "../admin.png"
		cmd := rig.command(t, "attach", 1, args)
		handle(t, rig, processor, cmd, 1)
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusFailed || results[0].Error == nil ||
			results[0].Error.Class != effector.ClassInvalid || results[0].Error.Code != "bad_name" {
			t.Fatalf("invalid identity results = %#v, want failed invalid bad_name", results)
		}
		if requests := rig.server.Requests(); len(requests) != 0 {
			t.Fatalf("invalid identity sent %d requests", len(requests))
		}
		if rig.effects.exists("sent." + cmd.CmdID) {
			t.Fatal("invalid identity created a sent marker")
		}
	})
}

func TestYTE_4_GetIssue(t *testing.T) {
	t.Run("Absent issue", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(issuePath("ITI-999999"), testAnswerWithStatus(http.StatusNotFound, `{}`))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "get_issue", 1, map[string]any{"issue": "ITI-999999"})))
		if output["outcome"] != "not_found" {
			t.Fatalf("output = %#v", output)
		}
	})

	t.Run("Field set by a human", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		created := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli()
		body := map[string]any{"id": "2-50", "idReadable": "ITI-50", "summary": "human", "created": created, "updated": created,
			"resolved": nil, "reporter": map[string]any{"login": "human"}, "project": map[string]any{"shortName": "ITI"},
			"customFields": []any{map[string]any{"name": AegisIDField, "value": marker}, map[string]any{"name": "State", "value": map[string]any{"name": "Open"}}, map[string]any{"name": "Priority", "value": map[string]any{"name": "Major"}}},
			"links":        []any{map[string]any{"direction": "OUTWARD", "linkType": map[string]any{"name": "Relates", "sourceToTarget": "Relates", "targetToSource": "Relates"}, "issues": []any{map[string]any{"idReadable": "ITI-51"}}}}}
		rig.server.Set(issuePath("ITI-50"), testAnswer(jsonBody(t, body)))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "get_issue", 1, map[string]any{"issue": "ITI-50"})))
		if output["reporter_own"] != false || output["marker"] != nil {
			t.Fatalf("human marker leaked: %#v", output)
		}
		if output["issue"] != "ITI-50" || output["id"] != "2-50" || output["state"] == nil || output["resolved"] != nil {
			t.Fatalf("projection = %#v", output)
		}
		if _, exists := output["description"]; exists {
			t.Fatal("description was returned")
		}
		request := rig.server.RequestsOf(issuePath("ITI-50"))[0]
		if strings.Contains(request.Path, "description") {
			t.Fatalf("description was requested: %s", request.Path)
		}
	})

	t.Run("Resolved outside epoch range", func(t *testing.T) {
		rig := newTestRig(t)
		body := ownSearchIssue("ITI-1", validMarker(), 100)
		body["resolved"] = int64(1)
		rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, body)))
		requireFailure(t, executeOperation(t, rig.effector(t), rig.command(t, "get_issue", 1, map[string]any{"issue": "ITI-1"})), effector.ClassTransient, primitive.CodeBadAnswer)
	})
	t.Run("Output remains within the shared cap", testIssueOutputIsCapped)
	t.Run("Read call has a ten-second bound", testReadCallBoundIsTenSeconds)
}

func TestYTE_5_SearchIssues(t *testing.T) {
	t.Run("Marker search finds the own issue", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		foreign := ownSearchIssue("ITI-13", marker, 2)
		foreign["reporter"] = map[string]any{"login": "human"}
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, []any{ownSearchIssue("ITI-12", marker, 1), foreign})))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "search_issues", 1, map[string]any{"marker": marker, "project": "ITI"})))
		matches := output["matches"].([]map[string]any)
		if len(matches) != 1 || matches[0]["issue"] != "ITI-12" || matches[0]["own"] != true || output["ignored"] != 1 {
			t.Fatalf("search output = %#v", output)
		}
	})

	t.Run("Marker search with a project covers every configured project", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		// ITI-12 was moved to OPS, another configured project, and is now OPS-7.
		e := rig.effector(t, func(cfg *Config) { cfg.Projects = []string{"OPS", "ITI"} })
		union := markerSearchPath("project: {ITI, OPS} "+AegisIDField+": "+marker, 0)
		rig.server.Set(union, testAnswer(jsonBody(t, []any{ownSearchIssue("OPS-7", marker, 1)})))
		output := requireOK(t, executeOperation(t, e, rig.command(t, "search_issues", 1, map[string]any{"marker": marker, "project": "ITI"})))
		matches := output["matches"].([]map[string]any)
		if len(matches) != 1 || matches[0]["issue"] != "OPS-7" || matches[0]["own"] != true || output["outcome"] != "ok" {
			t.Fatalf("moved issue not found by the union search: %#v", output)
		}
		requests := rig.server.Requests()
		if len(requests) != 1 || requests[0].Path != union {
			t.Fatalf("marker search requests = %#v, want only %s", requests, union)
		}
	})

	t.Run("Marker search with a project outside the configured list adds the configured ones", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		e := rig.effector(t, func(cfg *Config) { cfg.Projects = []string{"OPS"} })
		union := markerSearchPath("project: {ITI, OPS} "+AegisIDField+": "+marker, 0)
		rig.server.Set(union, testAnswer("[]"))
		output := requireOK(t, executeOperation(t, e, rig.command(t, "search_issues", 1, map[string]any{"marker": marker, "project": "ITI"})))
		if output["outcome"] != "empty" || len(rig.server.RequestsOf(union)) != 1 {
			t.Fatalf("output = %#v, requests = %#v", output, rig.server.Requests())
		}
	})

	t.Run("Marker search without project or configured projects has no project clause", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		e := rig.effector(t, func(cfg *Config) { cfg.Projects = nil })
		bare := markerSearchPath(AegisIDField+": "+marker, 0)
		rig.server.Set(bare, testAnswer("[]"))
		requireOK(t, executeOperation(t, e, rig.command(t, "search_issues", 1, map[string]any{"marker": marker})))
		if len(rig.server.RequestsOf(bare)) != 1 {
			t.Fatalf("requests = %#v, want %s", rig.server.Requests(), bare)
		}
	})

	t.Run("Token quoted in a comment only", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		hit := ownSearchIssue("ITI-40", marker, 1)
		hit["customFields"] = []any{}
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, []any{hit})))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "search_issues", 1, map[string]any{"marker": marker, "project": "ITI"})))
		if len(output["matches"].([]map[string]any)) != 0 || output["ignored"] != 1 || output["outcome"] != "empty" {
			t.Fatalf("comment-only token matched: %#v", output)
		}
	})

	t.Run("Forged field by another user", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		hit := ownSearchIssue("ITI-41", marker, 1)
		hit["reporter"] = map[string]any{"login": "human"}
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, []any{hit})))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "search_issues", 1, map[string]any{"marker": marker, "project": "ITI"})))
		if len(output["matches"].([]map[string]any)) != 0 || output["ignored"] != 1 {
			t.Fatalf("forged field matched: %#v", output)
		}
	})

	t.Run("Validated filter and paging cap", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t)
		bad := rig.command(t, "search_issues", 1, map[string]any{"filter": map[string]any{"summary_prefix": "bad\" OR project: OPS"}})
		requireFailure(t, executeOperation(t, e, bad), effector.ClassInvalid, primitive.CodeBadArgs)
		if len(rig.server.Requests()) != 0 {
			t.Fatal("invalid filter sent a request")
		}
		full := make([]any, 100)
		for i := range full {
			full[i] = ownSearchIssue("ITI-1", validMarker(), int64(i+1))
		}
		query := "project: ITI reporter: me #Unresolved updated: 2026-01-02 .. Today summary: \"firing prod\""
		path := uri("/api/issues", map[string][]string{"query": {query}, "fields": {searchFields}, "$top": {"100"}, "$skip": {"400"}})
		for skip := 0; skip < 400; skip += 100 {
			rig.server.Set(uri("/api/issues", map[string][]string{"query": {query}, "fields": {searchFields}, "$top": {"100"}, "$skip": {itoa(skip)}}), testAnswer(jsonBody(t, full)))
		}
		rig.server.Set(path, testAnswer(jsonBody(t, full)))
		output := requireOK(t, executeOperation(t, e, rig.command(t, "search_issues", 2, map[string]any{"filter": map[string]any{"project": "ITI", "own_only": true, "resolved": false, "updated_since": "2026-01-02", "summary_prefix": "firing prod"}, "limit": float64(500)})))
		if output["truncated"] != true {
			t.Fatalf("full fifth page was not truncated: %#v", output)
		}
	})
	t.Run("Marker paging stops at the limit", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		full := make([]any, 100)
		for i := range full {
			full[i] = ownSearchIssue("ITI-"+itoa(i+1), marker, int64(i+1))
		}
		rig.server.Set(searchPath("ITI", marker, 0), testAnswer(jsonBody(t, full)))
		output := requireOK(t, executeOperation(t, rig.effector(t), rig.command(t, "search_issues", 1, map[string]any{"marker": marker, "project": "ITI", "limit": float64(100)})))
		if len(output["matches"].([]map[string]any)) != 100 || output["truncated"] != false || len(rig.server.RequestsOf(searchPath("ITI", marker, 0))) != 1 {
			t.Fatalf("limit paging output = %#v", output)
		}
	})
	t.Run("Mistyped filter values never reach upstream", testSearchRejectsMistypedArguments)
	t.Run("Output remains within the shared cap", testSearchOutputIsCapped)
	t.Run("Limit decoded from the wire command", func(t *testing.T) {
		// F-586: the command codec decodes args with UseNumber, so the limit a
		// caller published arrives as a json.Number; it obeys the same 1..500
		// integer rule as a programmatic float64.
		rig := newTestRig(t)
		e := rig.effector(t)
		query := "reporter: me updated: 2026-11-08 .. Today"
		rig.server.Set(uri("/api/issues", map[string][]string{"query": {query}, "fields": {searchFields}, "$top": {"100"}, "$skip": {"0"}}),
			testAnswer(jsonBody(t, []any{ownSearchIssue("ITI-5", validMarker(), 1)})))
		decoded := func(limit string) effector.Command {
			t.Helper()
			cmd := rig.command(t, "search_issues", 1, map[string]any{"filter": map[string]any{"own_only": true, "updated_since": "2026-11-08"}})
			cmd.Args["limit"] = json.Number(limit)
			encoded, err := effector.EncodeCommand(cmd)
			if err != nil {
				t.Fatal(err)
			}
			wire, err := effector.DecodeCommand(encoded)
			if err != nil {
				t.Fatal(err)
			}
			if _, isNumber := wire.Args["limit"].(json.Number); !isNumber {
				t.Fatalf("decoded limit is %T, want json.Number", wire.Args["limit"])
			}
			return wire
		}
		output := requireOK(t, executeOperation(t, e, decoded("500")))
		if items, _ := output["items"].([]map[string]any); len(items) != 1 {
			t.Fatalf("wire-limited search output = %#v", output)
		}
		for _, limit := range []string{"0", "501", "1.5"} {
			requireFailure(t, executeOperation(t, e, decoded(limit)), effector.ClassInvalid, primitive.CodeBadLimit)
		}
	})
}

func testAnswer(body string) testyt.Answer { return testyt.Answer{Body: body} }
func testAnswerWithStatus(status int, body string) testyt.Answer {
	return testyt.Answer{Status: status, Body: body}
}

// markerSearchPath is the search_issues request of YTE-5 for one built query.
func markerSearchPath(query string, skip int) string {
	return uri("/api/issues", map[string][]string{"query": {query}, "fields": {searchFields}, "$top": {"100"}, "$skip": {itoa(skip)}})
}
