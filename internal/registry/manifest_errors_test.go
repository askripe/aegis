package registry

import (
	"context"
	"encoding/json"
	"reflect"
	"sort"
	"testing"
	"time"
)

func requireCoreErrorPairs(t *testing.T, actual []ErrorDeclaration, expected ...string) {
	t.Helper()
	actualPairs := make([]string, 0, len(actual))
	seen := make(map[string]bool, len(actual))
	for _, declaration := range actual {
		pair := declaration.Class + "/" + declaration.Code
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

func coreReadErrorPairs() []string {
	return []string{
		"invalid/args_schema", "invalid/depth_exceeded", "invalid/invalid_envelope", "invalid/unknown_operation",
		"timeout/timeout", "expired/expired", "expired/cancelled", "exhausted/delivery_exhausted",
		"limit/too_large", "permanent/operation_failed", "transient/store_unavailable",
	}
}

func TestCoreManifestErrorsExactPerOperation(t *testing.T) {
	manifests := CoreManifests("host-a", "2.0.0", time.Unix(100, 0).UTC())
	if len(manifests) != 2 {
		t.Fatalf("core manifest count = %d", len(manifests))
	}
	readExpected := coreReadErrorPairs()
	for _, name := range []string{"get", "scan"} {
		t.Run("store."+name, func(t *testing.T) {
			requireCoreErrorPairs(t, manifests[0].Ops[name].Errors, readExpected...)
			for _, declaration := range manifests[0].Ops[name].Errors {
				if declaration.Code == "name_conflict" {
					t.Fatalf("read-only store operation declares %s", declaration.Code)
				}
			}
		})
	}
	writeExpected := append(coreReadErrorPairs(), "permanent/write_not_confirmed", "precondition/name_conflict")
	t.Run("objects.put", func(t *testing.T) {
		requireCoreErrorPairs(t, manifests[1].Ops["put"].Errors, writeExpected...)
	})
}

func TestCoreRepresentativeFailuresAreDeclared(t *testing.T) {
	manifests := CoreManifests("host-a", "2.0.0", time.Unix(100, 0).UTC())
	core := &Core{Objects: newMemoryObjects(), Now: func() time.Time { return testStarted }}
	putArgs := json.RawMessage(`{"name":"report.json","content":{"ok":true}}`)
	if _, err := core.PutObject(context.Background(), "caller", putArgs); err != nil {
		t.Fatalf("first put failed: %v", err)
	}
	_, conflict := core.PutObject(context.Background(), "caller", json.RawMessage(`{"name":"report.json","content":{"ok":false}}`))
	requireCallError(t, conflict, "precondition", "name_conflict")
	_, invalid := core.Get(context.Background(), json.RawMessage(`{"bucket_alias":"data"}`))
	requireCallError(t, invalid, "invalid", "args_schema")
	for _, test := range []struct {
		target, operation, class, code string
		err                            error
	}{
		{target: "objects", operation: "put", class: "precondition", code: "name_conflict", err: conflict},
		{target: "store", operation: "get", class: "invalid", code: "args_schema", err: invalid},
	} {
		if test.err == nil {
			t.Fatalf("%s.%s returned no failure", test.target, test.operation)
		}
		manifest := manifests[0]
		if test.target == "objects" {
			manifest = manifests[1]
		}
		found := false
		for _, declaration := range manifest.Ops[test.operation].Errors {
			if declaration.Class == test.class && declaration.Code == test.code {
				found = true
			}
		}
		if !found {
			t.Fatalf("returned failure %s/%s is not declared for %s.%s", test.class, test.code, test.target, test.operation)
		}
	}
}
