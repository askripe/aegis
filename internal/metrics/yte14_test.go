package metrics

import "testing"

// TestYTE14DuplicateIssuesCounter proves that the registry counts every
// YouTrack create_issue result with non-empty duplicates (YTE-14) on the
// counter labelled target and op (owner answer E-56 to F-642), and that a nil
// registry records nothing.
func TestYTE14DuplicateIssuesCounter(t *testing.T) {
	registry := newTestRegistry(t, 0)
	registry.IncDuplicateIssues("youtrack", "create_issue")
	registry.IncDuplicateIssues("youtrack", "create_issue")
	expectValue(t, registry, YouTrackDuplicateIssues, map[string]string{"target": "youtrack", "op": "create_issue"}, 2)
	family := gatherFamilies(t, registry)[YouTrackDuplicateIssues]
	if family == nil || len(family.GetMetric()) != 1 {
		t.Fatalf("%s must be one series: %+v", YouTrackDuplicateIssues, family)
	}
	labels := map[string]string{}
	for _, pair := range family.GetMetric()[0].GetLabel() {
		labels[pair.GetName()] = pair.GetValue()
	}
	if len(labels) != 2 || labels["target"] != "youtrack" || labels["op"] != "create_issue" {
		t.Fatalf("%s labels = %v, want exactly target=youtrack op=create_issue", YouTrackDuplicateIssues, labels)
	}
	var none *Registry
	none.IncDuplicateIssues("youtrack", "create_issue")
}
