package youtrack

import (
	"context"
	"reflect"
	"sort"
	"testing"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
)

func requireYouTrackErrorPairs(t *testing.T, actual []effector.ErrorDescriptor, expected ...string) {
	t.Helper()
	actualPairs := make([]string, 0, len(actual))
	seen := make(map[string]bool, len(actual))
	for _, descriptor := range actual {
		pair := string(descriptor.Class) + "/" + descriptor.Code
		if seen[pair] {
			t.Fatalf("duplicate manifest error %s", pair)
		}
		seen[pair] = true
		actualPairs = append(actualPairs, pair)
	}
	sort.Strings(actualPairs)
	sortedExpected := append([]string(nil), expected...)
	sort.Strings(sortedExpected)
	if !reflect.DeepEqual(actualPairs, sortedExpected) {
		t.Fatalf("manifest errors mismatch\nactual:   %v\nexpected: %v", actualPairs, sortedExpected)
	}
}

func youTrackProcessorErrorPairs(class effector.OperationClass) []string {
	pairs := []string{
		"invalid/args_schema", "invalid/depth_exceeded", "invalid/invalid_envelope", "invalid/unknown_operation",
		"timeout/timeout", "expired/expired", "expired/cancelled", "exhausted/delivery_exhausted",
		"limit/too_large", "permanent/operation_failed",
	}
	if class == effector.WriteNonIdempotent {
		pairs = append(pairs, "permanent/write_not_confirmed")
	}
	return pairs
}

func youTrackManifestErrorPairs(name string, class effector.OperationClass) []string {
	pairs := youTrackProcessorErrorPairs(class)
	pairs = append(pairs,
		"transient/bad_answer", "transient/connect", "transient/http_5xx", "transient/rate_limited",
		"transient/own_user_unknown", "transient/store_unavailable", "unauthorized/http_401",
		"unauthorized/http_403", "unauthorized/redirect", "permanent/http_4xx", "expired/wait_exceeds_deadline",
	)
	if class != effector.Read {
		pairs = append(pairs, "transient/lock_busy")
	}
	switch name {
	case "list_attachments", "list_comments", "count_comments", "get_issue":
		pairs = append(pairs, "invalid/bad_args")
	case "search_issues":
		pairs = append(pairs, "invalid/bad_args", "invalid/bad_limit", "invalid/bad_project")
	case "comment":
		pairs = append(pairs,
			"invalid/bad_args", "invalid/bad_marker", "invalid/bad_text", "invalid/marker_in_text",
			"precondition/issue_not_found", "precondition/list_truncated", "precondition/cap_reached",
		)
	case "attach":
		pairs = append(pairs,
			"invalid/bad_args", "invalid/bad_name", "invalid/bad_blob",
			"precondition/issue_not_found", "precondition/list_truncated", "precondition/cap_reached",
		)
	case "create_issue":
		pairs = append(pairs,
			"invalid/bad_project", "invalid/bad_summary", "invalid/bad_text", "invalid/bad_marker",
			"invalid/bad_field", "invalid/bad_tag", "invalid/marker_in_text", "precondition/create_gate_closed", "transient/list_truncated",
		)
	case "update_fields":
		pairs = append(pairs,
			"invalid/bad_args", "invalid/bad_field", "precondition/issue_not_found", "precondition/concurrent_change",
		)
	case "set_state":
		pairs = append(pairs,
			"invalid/bad_args", "invalid/bad_state", "precondition/issue_not_found",
			"precondition/state_mismatch", "precondition/concurrent_change",
		)
	case "link_issues":
		pairs = append(pairs,
			"invalid/bad_args", "invalid/bad_link_type", "precondition/issue_not_found", "precondition/concurrent_change", "precondition/list_truncated",
		)
	case "delete_comments":
		pairs = append(pairs, "invalid/bad_args", "precondition/list_truncated", "precondition/not_own_comment")
	case "append_comment":
		pairs = append(pairs,
			"invalid/bad_args", "invalid/bad_part", "invalid/bad_text", "invalid/marker_in_text",
			"precondition/issue_not_found", "precondition/not_own_comment", "precondition/concurrent_change", "precondition/comment_full",
		)
	}
	return pairs
}

func TestYouTrackManifestErrorsExactPerOperation(t *testing.T) {
	effectorUnderTest := &Effector{}
	for name, class := range operationClasses {
		t.Run(name, func(t *testing.T) {
			manifest := effectorUnderTest.operationManifest(name, class)
			requireYouTrackErrorPairs(t, manifest.Errors, youTrackManifestErrorPairs(name, class)...)
		})
	}
}

func TestYouTrackRepresentativeFailuresAreDeclared(t *testing.T) {
	effectorUnderTest := &Effector{
		legacy: primitive.NewYouTrackClient(nil),
		cfg: Config{
			AllowedStates:    []string{"Done"},
			AllowedLinkTypes: []string{"Relates"},
			WritableFields:   []string{},
			AllowedTags:      []string{},
		},
	}
	tests := []struct {
		name, want string
		args       map[string]any
		identify   bool
	}{
		{name: "list_attachments", want: "invalid/bad_args", args: map[string]any{"issue": "bad"}},
		{name: "list_comments", want: "invalid/bad_args", args: map[string]any{"issue": "bad"}},
		{name: "count_comments", want: "invalid/bad_args", args: map[string]any{"issue": "bad"}},
		{name: "get_issue", want: "invalid/bad_args", args: map[string]any{"issue": "bad"}},
		{name: "search_issues", want: "invalid/bad_args", args: map[string]any{"unknown": true}},
		{name: "attach", want: "invalid/bad_args", args: map[string]any{"issue": "bad"}, identify: true},
		{name: "comment", want: "invalid/bad_args", args: map[string]any{"issue": "bad"}, identify: true},
		{name: "create_issue", want: "invalid/bad_project", args: map[string]any{"project": "bad"}, identify: true},
		{name: "update_fields", want: "invalid/bad_field", args: map[string]any{"fields": map[string]any{"Title": "x"}}, identify: true},
		{name: "set_state", want: "invalid/bad_state", args: map[string]any{"state": "Unknown"}, identify: true},
		{name: "link_issues", want: "invalid/bad_link_type", args: map[string]any{"link_type": "Unknown"}, identify: true},
		{name: "delete_comments", want: "invalid/bad_args", args: map[string]any{"issue": "bad"}},
		{name: "append_comment", want: "invalid/bad_part", args: map[string]any{"issue": "A-1", "comment_id": "c", "part": "bad"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			class := operationClasses[test.name]
			operation := &operation{effector: effectorUnderTest, name: test.name, class: class}
			command := effector.Command{Args: test.args}
			var failure *effector.Error
			if test.identify {
				_, failure = operation.Identify(command)
			} else {
				failure = operation.Execute(context.Background(), effector.Request{Command: command}).Failure
			}
			if failure == nil || string(failure.Class)+"/"+failure.Code != test.want {
				t.Fatalf("returned failure = %+v, want %s", failure, test.want)
			}
			pair := string(failure.Class) + "/" + failure.Code
			for _, descriptor := range effectorUnderTest.operationManifest(test.name, class).Errors {
				if string(descriptor.Class)+"/"+descriptor.Code == pair {
					return
				}
			}
			t.Fatalf("returned failure %s is not declared", pair)
		})
	}
}
