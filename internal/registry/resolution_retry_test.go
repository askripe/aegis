package registry

import (
	"encoding/json"
	"testing"
	"time"
)

// commentManifest is the youtrack test manifest whose comment operation
// carries the given retry limits.
func commentManifest(instance string, attempts int, backoff, backoffMax time.Duration) Manifest {
	manifest := testManifest("youtrack", instance, "2.1.0")
	op := manifest.Ops["comment"]
	op.Limits.MaxAttempts = attempts
	op.Limits.Backoff = NewDuration(backoff)
	op.Limits.BackoffMax = NewDuration(backoffMax)
	manifest.Ops["comment"] = op
	return manifest
}

// TestREG6ResolutionRetrySkewAndLowestInstance covers the view half of F-611
// (F-911): live instances that differ only in the operation's retry limits
// report skew, the resolution takes the policy of the lexicographically lowest
// instance whatever the observation order, and one instance reports no skew.
func TestREG6ResolutionRetrySkewAndLowestInstance(t *testing.T) {
	t.Run("differing retry is skew and the lowest instance decides", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		observeManifest(view, commentManifest("eff-b", 7, 3*time.Second, 90*time.Second), testStarted, 1)
		observeManifest(view, commentManifest("eff-a", 4, 2*time.Second, 60*time.Second), testStarted, 2)
		resolution := view.Resolve("youtrack.comment")
		if resolution.State != Available || resolution.LiveInstances != 2 || !resolution.Skew {
			t.Fatalf("resolution = %+v, want two live instances with skew", resolution)
		}
		if want := (OperationRetry{MaxAttempts: 4, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second}); resolution.Retry != want {
			t.Fatalf("retry = %+v, want the policy of eff-a %+v", resolution.Retry, want)
		}
	})
	t.Run("one instance is no skew", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		observeManifest(view, commentManifest("eff-b", 7, 3*time.Second, 90*time.Second), testStarted, 1)
		resolution := view.Resolve("youtrack.comment")
		if resolution.Skew {
			t.Fatalf("one instance reported skew: %+v", resolution)
		}
		if want := (OperationRetry{MaxAttempts: 7, Backoff: 3 * time.Second, BackoffMax: 90 * time.Second}); resolution.Retry != want {
			t.Fatalf("retry = %+v, want %+v", resolution.Retry, want)
		}
	})
}

// TestREG6ResolutionRetryHiddenFromInspection covers F-913: the resolved
// retry policy is runtime-only and never appears in the inspection JSON of a
// resolution, which keeps its other members.
func TestREG6ResolutionRetryHiddenFromInspection(t *testing.T) {
	view, _, _ := newUnitView(newTestClock(testStarted))
	observeManifest(view, commentManifest("eff-a", 7, 3*time.Second, 90*time.Second), testStarted, 1)
	encoded, err := json.Marshal(view.Resolve("youtrack.comment"))
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if _, present := decoded["retry"]; present {
		t.Fatalf("inspection JSON carries retry: %s", encoded)
	}
	for _, member := range []string{"target", "state", "keyed"} {
		if _, present := decoded[member]; !present {
			t.Fatalf("inspection JSON lacks %s: %s", member, encoded)
		}
	}
	if len(decoded) == 0 || decoded["target"] != "youtrack.comment" {
		t.Fatalf("inspection JSON = %s", encoded)
	}
}
