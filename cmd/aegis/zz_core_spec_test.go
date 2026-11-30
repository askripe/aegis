package main

import (
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/registry"
)

// TestCoreObjectsPutConsumerIsSerialized pins the D-18 core consumer
// derivation: objects.put has no create-only PUT in the JetStream Object
// Store, so its consumer allows exactly one globally pending delivery and the
// instance fetches one at a time, while every other core operation keeps its
// manifest-derived settings.
func TestCoreObjectsPutConsumerIsSerialized(t *testing.T) {
	var manifest effector.Manifest
	for _, registered := range registry.CoreManifests("core-test", "test", time.Unix(0, 0)) {
		if converted := effectorCoreManifest(registered); converted.Target == "objects" {
			manifest = converted
			break
		}
	}
	if manifest.Target != "objects" {
		t.Fatal("no objects core manifest")
	}
	put, ok := manifest.Ops["put"]
	if !ok {
		t.Fatal("objects manifest has no put operation")
	}
	spec := coreOperationSpec("objects", "put", put)
	if spec.Name != "eff-objects-put" {
		t.Fatalf("consumer name = %s", spec.Name)
	}
	if spec.MaxAckPending != 1 || spec.Concurrency != 1 {
		t.Fatalf("objects.put serialization = MaxAckPending %d, Concurrency %d, want 1/1 (D-18)",
			spec.MaxAckPending, spec.Concurrency)
	}
	for name, operation := range manifest.Ops {
		if name == "put" {
			continue
		}
		other := coreOperationSpec("objects", name, operation)
		if other.MaxAckPending == 1 && other.Concurrency == 1 {
			t.Fatalf("operation %s inherited the serialization by accident", name)
		}
	}
}
