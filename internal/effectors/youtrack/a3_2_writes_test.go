package youtrack

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/testyt"
)

func TestYTE9WritableFieldsDoNotDependOnReadableProjection(t *testing.T) {
	t.Run("No-op with writable but unreadable field", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, issueWithFields("ITI-1", "Open", "Major"))))
		e := rig.effector(t, func(cfg *Config) { cfg.ReadableFields = []string{} })
		cmd := rig.command(t, "update_fields", 1, map[string]any{"issue": "ITI-1", "fields": map[string]any{"Priority": "Major"}})
		output := requireOK(t, executeOperation(t, e, cmd))
		if changed := output["changed"].([]string); len(changed) != 0 || output["reused"] != false {
			t.Fatalf("output=%#v", output)
		}
		if writes := len(rig.server.RequestsOf(updatePath("ITI-1"))); writes != 0 {
			t.Fatalf("no-op sent %d writes", writes)
		}
	})

	t.Run("Concurrent change with writable but unreadable field", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, issueWithFields("ITI-1", "Open", "Major"))), testAnswer(jsonBody(t, issueWithFields("ITI-1", "Open", "Critical"))))
		rig.server.Set(updatePath("ITI-1"), testyt.Answer{Body: `{"id":"2-1"}`, Delay: 80 * time.Millisecond})
		e := rig.effector(t, func(cfg *Config) {
			cfg.ReadableFields = []string{}
			cfg.Client = boundOnly(20*time.Millisecond, updatePath("ITI-1"))
		})
		cmd := rig.command(t, "update_fields", 1, map[string]any{"issue": "ITI-1", "fields": map[string]any{"Priority": "Normal"}})
		requireFailure(t, executeOperation(t, e, cmd), effector.ClassTimeout, primitive.CodeTimeout)
		requireFailure(t, executeOperation(t, e, cmd), effector.ClassPrecondition, primitive.CodeConcurrentChange)
		if writes := len(rig.server.RequestsOf(updatePath("ITI-1"))); writes != 1 {
			t.Fatalf("concurrent value was overwritten with a second write: writes=%d", writes)
		}
	})
}

func TestYTE11LinkTypesUsePublicEndpoint(t *testing.T) {
	rig := newTestRig(t)
	body := issueWithFields("ITI-1", "Open", "Normal")
	body["links"] = []any{map[string]any{"direction": "OUTWARD", "linkType": map[string]any{"name": "Relates", "sourceToTarget": "Relates", "targetToSource": "Relates"}, "issues": []any{map[string]any{"idReadable": "ITI-2"}}}}
	rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, body)))
	public := linkTypesPath(0)
	rig.server.Set(public, testAnswer(`[{"id":"relates","name":"Relates","sourceToTarget":"Relates","targetToSource":"Relates"}]`))
	cmd := rig.command(t, "link_issues", 1, map[string]any{"issue": "ITI-1", "other": "ITI-2", "link_type": "Relates", "direction": "outward"})
	output := requireOK(t, executeOperation(t, rig.effector(t), cmd))
	if output["changed"] != false || len(rig.server.RequestsOf(public)) != 1 {
		t.Fatalf("output=%#v public=%d", output, len(rig.server.RequestsOf(public)))
	}
}

func TestYTE7RepeatDefiniteResponseKeepsRecordsOnlyFor429(t *testing.T) {
	for _, test := range []struct {
		name        string
		status      int
		keepRecords bool
	}{
		{name: "Repeat 429 preserves mark and restored sent", status: http.StatusTooManyRequests, keepRecords: true},
		{name: "Repeat non-429 definite response cleans both records", status: http.StatusBadRequest, keepRecords: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			rig, _, processor, cmd, marker := lostCreateProcessor(t, 3)
			postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
			rig.server.Set(postPath,
				testyt.Answer{Body: `{"id":"2-77","idReadable":"ITI-77"}`, Delay: 80 * time.Millisecond},
				testyt.Answer{Status: test.status, Body: `{}`, Header: http.Header{"Retry-After": []string{"5"}}})
			if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
				t.Fatal(err)
			}
			*rig.now = rig.now.Add(10 * time.Second)
			if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 2)); err != nil {
				t.Fatal(err)
			}
			*rig.now = rig.now.Add(10 * time.Second)
			repeated := rig.delivery(t, cmd, 3)
			if err := processor.Handle(context.Background(), repeated); err != nil {
				t.Fatal(err)
			}
			if posts := len(rig.server.RequestsOf(postPath)); posts != 2 {
				t.Fatalf("create posts=%d, want initial and repeat", posts)
			}
			sentEntry, sentErr := rig.effects.Get(context.Background(), "sent."+cmd.CmdID)
			markExists := rig.effects.exists(intentKey(marker))
			if test.keepRecords {
				if sentErr != nil || !markExists {
					t.Fatalf("repeat 429 lost records: sent err=%v mark=%v", sentErr, markExists)
				}
				sent, err := effector.DecodeSent(sentEntry.Value)
				if err != nil || sent.SendSeq != 1 {
					t.Fatalf("restored sent=%#v err=%v, want send_seq 1", sent, err)
				}
				if results := rig.pub.results(t); len(results) != 0 {
					t.Fatalf("repeat 429 published %#v", results)
				}
				duplicate := rig.command(t, "create_issue", 2, createArgsForTest(marker))
				duplicateDelivery := rig.delivery(t, duplicate, 1)
				if err := processor.Handle(context.Background(), duplicateDelivery); err != nil {
					t.Fatal(err)
				}
				if posts := len(rig.server.RequestsOf(postPath)); posts != 2 {
					t.Fatalf("second command with preserved marker sent a third create: posts=%d", posts)
				}
			} else {
				if sentErr == nil || markExists {
					t.Fatalf("repeat non-429 retained records: sent err=%v mark=%v", sentErr, markExists)
				}
				results := rig.pub.results(t)
				if len(results) != 1 || results[0].Error == nil || results[0].Error.Code != primitive.CodeHTTP4xx {
					t.Fatalf("repeat non-429 results=%#v", results)
				}
			}
		})
	}
}
