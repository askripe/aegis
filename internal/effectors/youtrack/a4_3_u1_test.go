package youtrack

import (
	"context"
	"testing"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
)

// TestF1100LinkIssuesTruncatedLinkTypesSettles checks YTE-11 and PRIM-14. A full paging budget
// without a match yields list_truncated without a link write.
func TestF1100LinkIssuesTruncatedLinkTypesSettles(t *testing.T) {
	rig := newTestRig(t)
	rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, issueWithFields("ITI-1", "Open", "Normal"))))
	for page := 0; page < primitive.YouTrackListPages; page++ {
		rig.server.Set(linkTypesPath(page*100), testAnswer(otherLinkTypesPage(page)))
	}
	e := rig.effector(t)
	processor := rig.processor(t, e, "link_issues")
	cmd := rig.command(t, "link_issues", 1, map[string]any{"issue": "ITI-1", "other": "ITI-2", "link_type": "Relates", "direction": "outward"})
	delivery := rig.delivery(t, cmd, 1)
	if err := processor.Handle(context.Background(), delivery); err != nil {
		t.Fatal(err)
	}
	results := rig.pub.results(t)
	if len(results) != 1 || results[0].Status != effector.StatusFailed || results[0].Error == nil ||
		results[0].Error.Class != effector.ClassPrecondition || results[0].Error.Code != primitive.CodeListTruncated {
		t.Fatalf("results = %#v, want one failed result precondition list_truncated", results)
	}
	acked, termed, naks := delivery.state()
	if acked+termed != 1 || len(naks) != 0 {
		t.Fatalf("delivery settled acked=%d termed=%d naks=%v, want one final settlement and no NAK", acked, termed, naks)
	}
	for page := 0; page < primitive.YouTrackListPages; page++ {
		if got := len(rig.server.RequestsOf(linkTypesPath(page * 100))); got != 1 {
			t.Fatalf("link-type page %d read %d times, want 1", page, got)
		}
	}
	if got := len(rig.server.RequestsOf(issuePath("ITI-1"))); got != 1 {
		t.Fatalf("issue reads = %d, want 1", got)
	}
	if got := len(rig.server.Requests()); got != 1+primitive.YouTrackListPages {
		t.Fatalf("upstream requests = %d, want %d (no link request)", got, 1+primitive.YouTrackListPages)
	}
}
