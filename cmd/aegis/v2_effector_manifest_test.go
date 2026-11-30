package main

import (
	"encoding/json"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/testecho"
	"github.com/askripe/aegis/internal/effectors/youtrack"
	"github.com/askripe/aegis/internal/registry"
)

func manifestTestRaw(value any) json.RawMessage {
	encoded, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return encoded
}

func requireRegistryManifestEqual(t *testing.T, actual, expected registry.Manifest) {
	t.Helper()
	if reflect.DeepEqual(actual, expected) {
		return
	}
	actualJSON, _ := json.MarshalIndent(actual, "", "  ")
	expectedJSON, _ := json.MarshalIndent(expected, "", "  ")
	t.Fatalf("registry manifest mismatch\nactual:\n%s\nexpected:\n%s", actualJSON, expectedJSON)
}

func registryYouTrackErrorPairs(name string, class registry.Class) []string {
	processorClass := effector.Read
	if class == registry.ClassWriteNonidempotent {
		processorClass = effector.WriteNonIdempotent
	}
	pairs := processorManifestErrorPairs(processorClass)
	pairs = append(pairs,
		"transient/bad_answer", "transient/connect", "transient/http_5xx", "transient/rate_limited",
		"transient/own_user_unknown", "transient/store_unavailable", "unauthorized/http_401",
		"unauthorized/http_403", "unauthorized/redirect", "permanent/http_4xx", "expired/wait_exceeds_deadline",
	)
	if class != registry.ClassRead {
		pairs = append(pairs, "transient/lock_busy")
	}
	switch name {
	case "list_attachments", "list_comments", "count_comments", "get_issue":
		pairs = append(pairs, "invalid/bad_args")
	case "search_issues":
		pairs = append(pairs, "invalid/bad_args", "invalid/bad_limit", "invalid/bad_project")
	case "comment":
		pairs = append(pairs, "invalid/bad_args", "invalid/bad_marker", "invalid/bad_text", "invalid/marker_in_text",
			"precondition/issue_not_found", "precondition/list_truncated", "precondition/cap_reached")
	case "attach":
		pairs = append(pairs, "invalid/bad_args", "invalid/bad_name", "invalid/bad_blob",
			"precondition/issue_not_found", "precondition/list_truncated", "precondition/cap_reached")
	case "create_issue":
		pairs = append(pairs, "invalid/bad_project", "invalid/bad_summary", "invalid/bad_text", "invalid/bad_marker",
			"invalid/bad_field", "invalid/bad_tag", "invalid/marker_in_text", "precondition/create_gate_closed", "transient/list_truncated")
	case "update_fields":
		pairs = append(pairs, "invalid/bad_args", "invalid/bad_field", "precondition/issue_not_found", "precondition/concurrent_change")
	case "set_state":
		pairs = append(pairs, "invalid/bad_args", "invalid/bad_state", "precondition/issue_not_found",
			"precondition/state_mismatch", "precondition/concurrent_change")
	case "link_issues":
		pairs = append(pairs, "invalid/bad_args", "invalid/bad_link_type", "precondition/issue_not_found", "precondition/concurrent_change", "precondition/list_truncated")
	case "delete_comments":
		pairs = append(pairs, "invalid/bad_args", "precondition/list_truncated", "precondition/not_own_comment")
	case "append_comment":
		pairs = append(pairs, "invalid/bad_args", "invalid/bad_part", "invalid/bad_text", "invalid/marker_in_text",
			"precondition/issue_not_found", "precondition/not_own_comment", "precondition/concurrent_change", "precondition/comment_full")
	}
	return pairs
}

func registryErrorDeclarations(pairs []string) []registry.ErrorDeclaration {
	declarations := make([]registry.ErrorDeclaration, 0, len(pairs))
	for _, pair := range pairs {
		class, code, ok := strings.Cut(pair, "/")
		if !ok {
			panic(pair)
		}
		declarations = append(declarations, registry.ErrorDeclaration{Class: class, Code: code})
	}
	sort.Slice(declarations, func(i, j int) bool {
		if declarations[i].Class != declarations[j].Class {
			return declarations[i].Class < declarations[j].Class
		}
		return declarations[i].Code < declarations[j].Code
	})
	return declarations
}

func expectedYouTrackRegistryManifest(startedAt time.Time) registry.Manifest {
	classes := map[string]registry.Class{
		"list_attachments": registry.ClassRead, "list_comments": registry.ClassRead,
		"count_comments": registry.ClassRead, "get_issue": registry.ClassRead, "search_issues": registry.ClassRead,
		"attach": registry.ClassWriteNonidempotent, "comment": registry.ClassWriteNonidempotent, "create_issue": registry.ClassWriteNonidempotent,
		"update_fields": registry.ClassWriteIdempotent, "set_state": registry.ClassWriteIdempotent,
		"link_issues": registry.ClassWriteIdempotent, "delete_comments": registry.ClassWriteIdempotent, "append_comment": registry.ClassWriteIdempotent,
	}
	rate := &registry.RatePolicies{
		Policies: []registry.RatePolicy{
			{KeyTemplate: "youtrack.read", Rate: 5, Burst: 10, ReserveMax: 10},
			{KeyTemplate: "youtrack.write", Rate: 2, Burst: 4, ReserveMax: 4},
		},
		PauseGroup: []string{"youtrack.read", "youtrack.write"},
	}
	operations := make(map[string]registry.Operation, len(classes))
	for name, class := range classes {
		rateKey := "youtrack.read"
		lockMax, repeatMax := 0, 0
		var reconcile *registry.Reconcile
		if class != registry.ClassRead {
			rateKey, lockMax = "youtrack.write", 10
			reconcile = &registry.Reconcile{Grace: registry.NewDuration(60 * time.Second)}
		}
		if class == registry.ClassWriteNonidempotent {
			repeatMax = 3
		}
		if name == "comment" {
			lockMax = 30
		}
		outputSchema := youtrackOutputSchema(name)
		if name == "set_state" {
			outputSchema = map[string]any{
				"type": "object", "additionalProperties": false,
				"properties": map[string]any{
					"outcome": map[string]any{"type": "string", "enum": []any{"ok"}},
					"changed": map[string]any{"type": "boolean"}, "reused": map[string]any{"type": "boolean"},
					"resolved": map[string]any{"type": []any{"integer", "null"}},
				},
				"required": []any{"outcome", "changed", "reused", "resolved"},
			}
		}
		operations[name] = registry.Operation{
			Class: class, ArgsSchema: manifestTestRaw(map[string]any{"type": "object", "additionalProperties": true}),
			OutputSchema: manifestTestRaw(outputSchema), Outcomes: []string{"ok", "empty", "not_found"},
			Errors: registryErrorDeclarations(registryYouTrackErrorPairs(name, class)),
			Limits: registry.Limits{
				Concurrency: 2, MaxInFlight: 8, AttemptTimeout: registry.NewDuration(30 * time.Second),
				MaxAttempts: 5, Backoff: registry.NewDuration(2 * time.Second), BackoffMax: registry.NewDuration(60 * time.Second),
				RepeatMax: repeatMax, DeferMax: 3, LockMax: lockMax, HoldMax: registry.NewDuration(2 * time.Second),
				RateKeys: []string{rateKey}, Rate: rate,
			},
			Reconcile: reconcile,
		}
	}
	return registry.Manifest{
		V: 1, Target: "youtrack", Version: "2.3.4", Instance: "yt-test", StartedAt: startedAt,
		ReplicasMax: 3, Identity: registry.Identity{"youtrack_login": "agent-bot"},
		Gates: map[string]string{"aegis_id_field": "closed", "own_user": "known"}, Ops: operations,
	}
}

func TestRegistryManifestYouTrackFieldByField(t *testing.T) {
	startedAt := time.Unix(1700000000, 123000000).UTC()
	implementation, err := youtrack.New(youtrack.Config{
		BaseURL: "https://youtrack.example.test", Instance: "yt-test", Version: "2.3.4",
		Now: func() time.Time { return startedAt },
	})
	if err != nil {
		t.Fatalf("build YouTrack effector: %v", err)
	}
	implementation.SetOwnLogin("agent-bot")
	actual := registryManifest(implementation.Manifest())
	expected := expectedYouTrackRegistryManifest(startedAt)
	requireRegistryManifestEqual(t, actual, expected)
	for name, operation := range actual.Ops {
		if operation.Limits.HoldMax.Duration != 2*time.Second {
			t.Fatalf("%s hold_max = %s, expected 2s", name, operation.Limits.HoldMax.Duration)
		}
	}
}

func TestRegistryManifestTestEchoFieldByField(t *testing.T) {
	startedAt := time.Unix(1700000100, 0).UTC()
	input := effector.Manifest{
		V: 1, Target: testecho.Target, Version: "1.2.3", Instance: "echo-a", StartedAt: startedAt,
		ReplicasMax: 1, Identity: nil, Gates: map[string]string{},
		Ops: map[string]effector.OperationManifest{testecho.Op: testecho.OperationManifest()},
	}
	expected := registry.Manifest{
		V: 1, Target: "test", Version: "1.2.3", Instance: "echo-a", StartedAt: startedAt,
		ReplicasMax: 1, Identity: nil, Gates: map[string]string{},
		Ops: map[string]registry.Operation{
			"echo": {
				Class: registry.ClassRead,
				ArgsSchema: manifestTestRaw(map[string]any{
					"type": "object", "properties": map[string]any{"name": map[string]any{"type": "string", "pattern": "^[a-z0-9][a-z0-9._-]{0,127}$"}},
					"required": []any{"name"}, "additionalProperties": false,
				}),
				OutputSchema: json.RawMessage(`{"type":"object"}`), Outcomes: []string{"ok"},
				Errors: []registry.ErrorDeclaration{{Class: "invalid", Code: "args_schema"}},
				Limits: registry.Limits{
					Concurrency: 4, MaxInFlight: 8, AttemptTimeout: registry.NewDuration(time.Second),
					MaxAttempts: 1, Backoff: registry.NewDuration(time.Millisecond), BackoffMax: registry.NewDuration(10 * time.Millisecond),
					RateKeys: []string{},
				},
			},
		},
	}
	requireRegistryManifestEqual(t, registryManifest(input), expected)
}

// youtrackOutputSchemaJSON pins the published output schema of every YouTrack
// operation (PRIM-1; owner answer E-70 to blocker F-1041, option (c) of D-203,
// P-142, F-1042).
var youtrackOutputSchemaJSON = map[string]string{
	"append_comment":   `{"additionalProperties":false,"properties":{"comment_id":{"type":"string"},"outcome":{"enum":["ok"],"type":"string"},"reused":{"type":"boolean"}},"required":["outcome","comment_id","reused"],"type":"object"}`,
	"attach":           `{"additionalProperties":false,"properties":{"attachment_id":{"type":"string"},"name":{"type":"string"},"outcome":{"enum":["ok"],"type":"string"},"reused":{"type":"boolean"},"size":{"type":"integer"}},"required":["outcome","attachment_id","name","size","reused"],"type":"object"}`,
	"comment":          `{"additionalProperties":false,"properties":{"comment_id":{"type":"string"},"outcome":{"enum":["ok"],"type":"string"},"reused":{"type":"boolean"}},"required":["outcome","comment_id","reused"],"type":"object"}`,
	"count_comments":   `{"additionalProperties":false,"properties":{"items":{"items":{"additionalProperties":false,"properties":{"comment_id":{"type":"string"},"created":{"type":"integer"},"marker":{"type":"string"},"marker_kind":{"type":"string"},"parts":{"type":"integer"},"size":{"type":"integer"},"updated":{"type":"integer"}},"required":["comment_id","marker_kind","marker","parts","created","updated","size"],"type":"object"},"type":"array"},"outcome":{"enum":["ok","not_found"],"type":"string"},"own":{"type":"integer"},"total":{"type":"integer"},"truncated":{"type":"boolean"}},"required":["outcome"],"type":"object"}`,
	"create_issue":     `{"additionalProperties":false,"properties":{"duplicates":{"items":{"type":"string"},"type":"array"},"id":{"type":"string"},"issue":{"type":"string"},"outcome":{"enum":["ok"],"type":"string"},"reused":{"type":"boolean"}},"required":["outcome","issue","id","reused","duplicates"],"type":"object"}`,
	"delete_comments":  `{"additionalProperties":false,"properties":{"already_absent":{"items":{"type":"string"},"type":"array"},"deleted":{"items":{"type":"string"},"type":"array"},"outcome":{"enum":["ok"],"type":"string"}},"required":["outcome","deleted","already_absent"],"type":"object"}`,
	"get_issue":        `{"additionalProperties":false,"properties":{"fields":{"additionalProperties":{"type":["string","null"]},"type":"object"},"id":{"type":"string"},"issue":{"type":"string"},"links":{"items":{"additionalProperties":false,"properties":{"direction":{"type":"string"},"issue":{"type":"string"},"type":{"type":"string"}},"required":["type","direction","issue"],"type":"object"},"type":"array"},"marker":{"type":["string","null"]},"outcome":{"enum":["ok","not_found"],"type":"string"},"reporter_own":{"type":"boolean"},"resolved":{"type":["integer","null"]},"state":{"type":["string","null"]},"summary":{"type":"string"},"truncated":{"type":"boolean"}},"required":["outcome"],"type":"object"}`,
	"link_issues":      `{"additionalProperties":false,"properties":{"changed":{"type":"boolean"},"outcome":{"enum":["ok"],"type":"string"},"reused":{"type":"boolean"}},"required":["outcome","changed","reused"],"type":"object"}`,
	"list_attachments": `{"additionalProperties":false,"properties":{"items":{"items":{"additionalProperties":false,"properties":{"author":{"type":"string"},"id":{"type":"string"},"mime_type":{"type":"string"},"name":{"type":"string"},"own":{"type":"boolean"},"removed":{"type":"boolean"},"size":{"type":"integer"}},"required":["id","name","size","mime_type","removed","author","own"],"type":"object"},"type":"array"},"outcome":{"enum":["ok","empty","not_found"],"type":"string"},"truncated":{"type":"boolean"}},"required":["outcome","items"],"type":"object"}`,
	"list_comments":    `{"additionalProperties":false,"properties":{"items":{"items":{"additionalProperties":false,"properties":{"author":{"type":"string"},"created":{"type":"integer"},"deleted":{"type":"boolean"},"id":{"type":"string"},"marker":{"type":"string"},"marker_kind":{"type":"string"},"own":{"type":"boolean"}},"required":["id","created","deleted","author","own"],"type":"object"},"type":"array"},"outcome":{"enum":["ok","empty","not_found"],"type":"string"},"truncated":{"type":"boolean"}},"required":["outcome","items"],"type":"object"}`,
	"search_issues":    `{"additionalProperties":false,"properties":{"ignored":{"type":"integer"},"items":{"items":{"additionalProperties":false,"properties":{"created":{"type":"integer"},"id":{"type":"string"},"issue":{"type":"string"},"marker":{"type":["string","null"]},"own":{"type":"boolean"},"resolved":{"type":["integer","null"]},"summary":{"type":"string"}},"required":["issue","id","summary","created","resolved","own","marker"],"type":"object"},"type":"array"},"matches":{"items":{"additionalProperties":false,"properties":{"created":{"type":"integer"},"id":{"type":"string"},"issue":{"type":"string"},"marker":{"type":["string","null"]},"own":{"type":"boolean"},"resolved":{"type":["integer","null"]},"summary":{"type":"string"}},"required":["issue","id","summary","created","resolved","own","marker"],"type":"object"},"type":"array"},"outcome":{"enum":["ok","empty"],"type":"string"},"truncated":{"type":"boolean"}},"required":["outcome"],"type":"object"}`,
	"update_fields":    `{"additionalProperties":false,"properties":{"changed":{"items":{"type":"string"},"type":"array"},"outcome":{"enum":["ok"],"type":"string"},"reused":{"type":"boolean"}},"required":["outcome","changed","reused"],"type":"object"}`,
}

func youtrackOutputSchema(name string) map[string]any {
	var schema map[string]any
	raw, ok := youtrackOutputSchemaJSON[name]
	if !ok {
		return nil
	}
	if err := json.Unmarshal([]byte(raw), &schema); err != nil {
		panic(name)
	}
	return schema
}
