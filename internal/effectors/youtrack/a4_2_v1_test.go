package youtrack

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/limiter"
)

// otherFieldsPage is one full page of the custom-field list without the
// Aegis ID field.
func otherFieldsPage(page int) string {
	items := make([]string, 0, primitive.YouTrackListPageSize)
	for i := 0; i < primitive.YouTrackListPageSize; i++ {
		items = append(items, fmt.Sprintf(`{"field":{"name":"Field %d-%d"}}`, page, i))
	}
	return "[" + strings.Join(items, ",") + "]"
}

// otherLinkTypesPage is one full page of link types without the wanted one.
func otherLinkTypesPage(page int) string {
	items := make([]string, 0, primitive.YouTrackListPageSize)
	for i := 0; i < primitive.YouTrackListPageSize; i++ {
		name := fmt.Sprintf("Type %d-%d", page, i)
		items = append(items, fmt.Sprintf(`{"id":"t-%d-%d","name":%q,"sourceToTarget":%q,"targetToSource":%q}`, page, i, name, name, name))
	}
	return "[" + strings.Join(items, ",") + "]"
}

// countingPageAcquirer counts the later-page tokens a list read asks for.
func countingPageAcquirer(count *int) context.Context {
	return primitive.WithPageAcquirer(context.Background(), func(context.Context) *primitive.Error {
		*count++
		return nil
	})
}

// TestF1040FieldCheckPages proves the owner answer E-70 to blocker F-1039,
// option (a) of D-202, P-140, for the YTE-19 custom-field read: $top=100 pages,
// the field on page 2 is found with one later-page token, a list that ends on a
// short or empty page decides "not attached", and ten full pages without the
// field finish transient list_truncated, leaving the published gate as it was.
func TestF1040FieldCheckPages(t *testing.T) {
	t.Run("Field on page 2", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(fieldCheckPagePath("ITI", 0), testAnswer(otherFieldsPage(0)))
		rig.server.Set(fieldCheckPagePath("ITI", 100), testAnswer(`[{"field":{"name":"Aegis ID"}}]`))
		e := rig.effector(t)
		tokens := 0
		attached, failure := e.legacy.CheckAegisID(countingPageAcquirer(&tokens), "ITI")
		if failure != nil || !attached {
			t.Fatalf("CheckAegisID = %t, %#v, want attached", attached, failure)
		}
		if tokens != 1 || len(rig.server.Requests()) != 2 {
			t.Fatalf("page tokens = %d, requests = %d, want 1 and 2", tokens, len(rig.server.Requests()))
		}
		reports := e.Preflight(context.Background())
		if reports["aegis_id_field.ITI"].State != primitive.CheckPassed || e.Manifest().Gates["aegis_id_field"] != "open" {
			t.Fatalf("preflight = %#v, gate = %q, want passed and open", reports["aegis_id_field.ITI"], e.Manifest().Gates["aegis_id_field"])
		}
	})
	t.Run("A full page followed by an empty page decides not attached", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(fieldCheckPagePath("ITI", 0), testAnswer(otherFieldsPage(0)))
		rig.server.Set(fieldCheckPagePath("ITI", 100), testAnswer(`[]`))
		e := rig.effector(t)
		attached, failure := e.legacy.CheckAegisID(context.Background(), "ITI")
		if failure != nil || attached {
			t.Fatalf("CheckAegisID = %t, %#v, want a decided not-attached answer", attached, failure)
		}
	})
	t.Run("Ten full pages without the field decide nothing", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(fieldCheckPagePath("ITI", 0), testAnswer(`[{"field":{"name":"Aegis ID"}}]`))
		e := rig.effector(t)
		e.Preflight(context.Background())
		if gate := e.Manifest().Gates["aegis_id_field"]; gate != "open" {
			t.Fatalf("gate after the first preflight = %q, want open", gate)
		}
		for page := 0; page < primitive.YouTrackListPages; page++ {
			rig.server.Set(fieldCheckPagePath("ITI", page*100), testAnswer(otherFieldsPage(page)))
		}
		tokens := 0
		attached, failure := e.legacy.CheckAegisID(countingPageAcquirer(&tokens), "ITI")
		if attached || failure == nil || failure.Class != primitive.ClassTransient || failure.Code != primitive.CodeListTruncated {
			t.Fatalf("CheckAegisID = %t, %#v, want transient list_truncated", attached, failure)
		}
		if tokens != primitive.YouTrackListPages-1 {
			t.Fatalf("page tokens = %d, want %d", tokens, primitive.YouTrackListPages-1)
		}
		if got := len(rig.server.RequestsOf(fieldCheckPagePath("ITI", 1000))); got != 0 {
			t.Fatalf("an eleventh page was read %d times", got)
		}
		reports := e.Preflight(context.Background())
		if report := reports["aegis_id_field.ITI"]; report.State != primitive.CheckFailed || report.Reason != primitive.CodeListTruncated {
			t.Fatalf("preflight report = %#v, want failed list_truncated", report)
		}
		if gate := e.Manifest().Gates["aegis_id_field"]; gate != "open" {
			t.Fatalf("gate after a cut list = %q, want it left open", gate)
		}
	})
}

// TestF1040LinkTypePages proves the owner answer E-70 to blocker F-1039, option
// (a) of D-202, P-140, for the link type read of link_issues: the configured
// type on page 2 is resolved with one later-page token, a short page ends the
// list with bad_link_type, and ten full pages without it finish precondition
// list_truncated.
func TestF1040LinkTypePages(t *testing.T) {
	t.Run("Type on page 2", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(linkTypesPath(0), testAnswer(otherLinkTypesPage(0)))
		rig.server.Set(linkTypesPath(100), testAnswer(`[{"id":"relates","name":"Relates","sourceToTarget":"relates to","targetToSource":"relates to"}]`))
		e := rig.effector(t)
		tokens := 0
		resolved, failure := e.resolveLinkType(countingPageAcquirer(&tokens), "Relates")
		if failure != nil || resolved.ID != "relates" {
			t.Fatalf("resolveLinkType = %#v, %#v, want relates", resolved, failure)
		}
		if tokens != 1 || len(rig.server.Requests()) != 2 {
			t.Fatalf("page tokens = %d, requests = %d, want 1 and 2", tokens, len(rig.server.Requests()))
		}
	})
	t.Run("Short page ends the list", func(t *testing.T) {
		rig := newTestRig(t)
		rig.server.Set(linkTypesPath(0), testAnswer(`[{"id":"dup","name":"Duplicate","sourceToTarget":"duplicates","targetToSource":"is duplicated by"}]`))
		e := rig.effector(t)
		_, failure := e.resolveLinkType(context.Background(), "Relates")
		if failure == nil || failure.Class != effector.ClassInvalid || failure.Code != primitive.CodeBadLinkType {
			t.Fatalf("failure = %#v, want invalid bad_link_type", failure)
		}
		if len(rig.server.Requests()) != 1 {
			t.Fatalf("requests = %d, want 1", len(rig.server.Requests()))
		}
	})
	t.Run("Ten full pages without the type", func(t *testing.T) {
		rig := newTestRig(t)
		for page := 0; page < primitive.YouTrackListPages; page++ {
			rig.server.Set(linkTypesPath(page*100), testAnswer(otherLinkTypesPage(page)))
		}
		e := rig.effector(t)
		tokens := 0
		_, failure := e.resolveLinkType(countingPageAcquirer(&tokens), "Relates")
		if failure == nil || failure.Class != effector.ClassPrecondition || failure.Code != primitive.CodeListTruncated {
			t.Fatalf("failure = %#v, want precondition list_truncated", failure)
		}
		if tokens != primitive.YouTrackListPages-1 || len(rig.server.Requests()) != primitive.YouTrackListPages {
			t.Fatalf("page tokens = %d, requests = %d, want %d and %d", tokens, len(rig.server.Requests()),
				primitive.YouTrackListPages-1, primitive.YouTrackListPages)
		}
	})
}

// TestF1042OutputSchemas proves the owner answer E-70 to blocker F-1041, option
// (c) of D-203, P-142: every YouTrack operation publishes a typed output schema
// with properties and a required outcome, the argument schema stays the open
// object, and a bad project still answers bad_project through the processor
// (the YTE code, not args_schema).
func TestF1042OutputSchemas(t *testing.T) {
	rig := newTestRig(t)
	e := rig.effector(t)
	manifest := e.Manifest()
	if len(manifest.Ops) != len(operationClasses) {
		t.Fatalf("operations = %d, want %d", len(manifest.Ops), len(operationClasses))
	}
	for name, operation := range manifest.Ops {
		properties, _ := operation.OutputSchema["properties"].(map[string]any)
		if len(properties) < 2 || properties["outcome"] == nil {
			t.Fatalf("%s output schema has no typed members: %v", name, operation.OutputSchema)
		}
		if err := effector.ValidateSchemaDocument(operation.OutputSchema); err != nil {
			t.Fatalf("%s output schema invalid: %v", name, err)
		}
		if operation.ArgsSchema["additionalProperties"] != true || operation.ArgsSchema["properties"] != nil {
			t.Fatalf("%s args schema = %v, want the open object", name, operation.ArgsSchema)
		}
	}
	processor := rig.processor(t, e, "create_issue")
	cmd := rig.command(t, "create_issue", 1, map[string]any{"project": "bad project", "summary": "s",
		"description": "d", "marker": validMarker()})
	if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
		t.Fatal(err)
	}
	results := rig.pub.results(t)
	if len(results) != 1 || results[0].Error == nil || results[0].Error.Code != primitive.CodeBadProject {
		t.Fatalf("results = %#v, want invalid bad_project", results)
	}
}

// TestF1042OutputSchemaRejectsAWrongOutput shows that the published schema is
// enforced on the JSON form of an output: a count_comments output whose items
// is a Go slice validates, the same output with total as a string does not.
func TestF1042OutputSchemaRejectsAWrongOutput(t *testing.T) {
	schema := operationOutputSchemas()["count_comments"]
	valid := map[string]any{"outcome": "ok", "total": 1, "own": 1, "truncated": false,
		"items": []map[string]any{{"comment_id": "c1", "marker_kind": "Comment", "marker": "v2:x", "parts": 0,
			"created": int64(1700000000000), "updated": int64(1700000000000), "size": 10}}}
	encoded, _ := json.Marshal(valid)
	var decoded any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if err := effector.ValidateValue(schema, decoded); err != nil {
		t.Fatalf("valid output rejected: %v", err)
	}
	invalid := map[string]any{"outcome": "ok", "total": "one"}
	if err := effector.ValidateValue(schema, invalid); err == nil {
		t.Fatal("a string total was accepted")
	}
}

// TestF1044WaitingInputCarriesQueueDepth proves the YouTrack half of the owner
// answer E-70 to blocker F-1043 (option (a) of D-204 with the recheck path,
// P-143): the waiting signal of a deferred comment carries the queued_ahead the
// configured depth source answers, null when the source has no value, and null
// when its read is older than 5 s.
func TestF1044WaitingInputCarriesQueueDepth(t *testing.T) {
	for _, test := range []struct {
		name  string
		depth func(rig *testRig) func(context.Context, string, bool) (int, time.Time, bool)
		want  string
	}{
		{name: "Fresh read", want: "4", depth: func(rig *testRig) func(context.Context, string, bool) (int, time.Time, bool) {
			return func(_ context.Context, op string, _ bool) (int, time.Time, bool) {
				if op != "comment" {
					return 0, time.Time{}, false
				}
				return 4, *rig.now, true
			}
		}},
		{name: "Unknown depth", want: "null", depth: func(rig *testRig) func(context.Context, string, bool) (int, time.Time, bool) {
			return func(context.Context, string, bool) (int, time.Time, bool) { return 0, time.Time{}, false }
		}},
		{name: "Stale read", want: "null", depth: func(rig *testRig) func(context.Context, string, bool) (int, time.Time, bool) {
			return func(context.Context, string, bool) (int, time.Time, bool) {
				return 4, rig.now.Add(-6 * time.Second), true
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			rig := newTestRig(t)
			e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate; cfg.Publisher = rig.pub; cfg.QueueDepth = test.depth(rig) })
			processor := rig.processor(t, e, "comment")
			seedRateRecord(t, rig, WriteRateKey, 4000, 35*time.Second)
			cmd := waitingCommand(rig, "c7", nil)
			if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
				t.Fatal(err)
			}
			messages := waitingMessages(t, rig.pub)
			if len(messages) != 1 {
				t.Fatalf("waiting messages = %d, want 1", len(messages))
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(messages[0].data, &fields); err != nil {
				t.Fatal(err)
			}
			if got := string(fields["queued_ahead"]); got != test.want {
				t.Fatalf("queued_ahead = %s, want %s", got, test.want)
			}
		})
	}
}

// TestF1071CommentWriteTokenTakesTheTableBound proves owner answer E-56 (c')
// at comments.go (F-1071): the comment write token's call bound is the write
// row of the checked table. With the production row (10 s) a 500 ms wait is
// holdable inside the 20 s attempt and nothing is reserved; with the write row
// at 19.8 s the same wait no longer fits, so the acquire defers and reserves
// the token.
func TestF1071CommentWriteTokenTakesTheTableBound(t *testing.T) {
	bucket := func(t *testing.T, rig *testRig) limiter.BucketRecord {
		t.Helper()
		var record limiter.BucketRecord
		if err := json.Unmarshal(rig.rate.value(t, "rl."+WriteRateKey), &record); err != nil {
			t.Fatal(err)
		}
		return record
	}
	t.Run("Production write row", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate })
		seedRateRecord(t, rig, WriteRateKey, 0, 0)
		if failure := e.takeWriteToken(context.Background()); failure == nil || !failure.Defer {
			t.Fatalf("write token failure = %#v, want a refusal", failure)
		}
		if record := bucket(t, rig); record.TokensMilli != 0 {
			t.Fatalf("bucket = %#v, want nothing reserved", record)
		}
	})
	t.Run("Raised write row", func(t *testing.T) {
		overrideCallBudgetTable(t, shortRowTable(primitive.YouTrackWriteCall, 19800*time.Millisecond))
		rig := newTestRig(t)
		e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate })
		seedRateRecord(t, rig, WriteRateKey, 0, 0)
		if failure := e.takeWriteToken(context.Background()); failure == nil || !failure.Defer {
			t.Fatalf("write token failure = %#v, want a deferral", failure)
		}
		if record := bucket(t, rig); record.TokensMilli >= 0 {
			t.Fatalf("bucket = %#v, want the deferred token reserved", record)
		}
	})
}

// TestF1072StartRefusesARaisedRowBeforeTheCut proves P-97 at start (F-1072):
// a table whose attach row is 30 s (cut to 20 s for lock-held calls, as
// CallBudget cuts) stops New naming the kind, although every call would have
// been bounded at the cut 20 s.
func TestF1072StartRefusesARaisedRowBeforeTheCut(t *testing.T) {
	raised := func(target, op string, lockHeld bool) time.Duration {
		budget := primitive.CallBudget(target, op, false)
		if target == "youtrack" && op == primitive.YouTrackAttachCall {
			budget = 30 * time.Second
		}
		if lockHeld && target == "youtrack" && budget > 20*time.Second {
			budget = 20 * time.Second
		}
		return budget
	}
	if got := raised("youtrack", primitive.YouTrackAttachCall, true); got != 20*time.Second {
		t.Fatalf("lock-held attach bound = %s, want the cut 20s", got)
	}
	overrideCallBudgetTable(t, raised)
	rig := newTestRig(t)
	_, err := New(rig.config())
	if err == nil || !strings.Contains(err.Error(), primitive.YouTrackAttachCall) || !strings.Contains(err.Error(), "30s") {
		t.Fatalf("New error = %v, want the attach row refused at 30s", err)
	}
}

// TestF1081PageAcquirerWithoutWaitingInputFailsClosed proves F-1081: a page
// acquirer reached without the command's waiting input in its context fails
// closed as transient store_unavailable and takes no token.
func TestF1081PageAcquirerWithoutWaitingInputFailsClosed(t *testing.T) {
	rig := newTestRig(t)
	e := rig.effector(t, withPageRate(rig))
	seedRateRecord(t, rig, ReadRateKey, 10000, 0)
	before := string(rig.rate.value(t, "rl."+ReadRateKey))
	processor := rig.processor(t, e, "search_issues")
	cmd := rig.command(t, "search_issues", 1, map[string]any{"marker": validMarker(), "project": "ITI", "limit": 500})
	ctx := processor.withOperationAdmission(context.Background(), cmd, rig.delivery(t, cmd, 1))
	failure := primitive.AcquirePage(ctx)
	if failure == nil || failure.Class != primitive.ClassTransient || failure.Code != effector.CodeStoreUnavailable {
		t.Fatalf("page acquirer failure = %#v, want transient store_unavailable", failure)
	}
	if after := string(rig.rate.value(t, "rl."+ReadRateKey)); after != before {
		t.Fatalf("bucket changed from %s to %s, want no token taken", before, after)
	}
}
