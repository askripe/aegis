package effector

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

// TestF1227AppliedRunsBeforeTheStatusIsPublished: the RegistrationManager
// calls Applied before it publishes a record's status, so Statuses (read by
// the effector's periodic heartbeat) never reports «accepted» for a revision
// the target's table does not serve yet (F-1227, EFC-15).
func TestF1227AppliedRunsBeforeTheStatusIsPublished(t *testing.T) {
	catalog := newMemoryStore()
	manager := NewRegistrationManager("metrics", catalog, func(string, json.RawMessage) (string, error) { return "", nil })
	entered := make(chan string, 1)
	release := make(chan struct{})
	manager.Applied = func(processType, settingsRevision string, accepted bool) {
		entered <- settingsRevision
		<-release
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := manager.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer manager.Stop()
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()

	record, err := BuildRegistration("enrich", "s1", map[string]json.RawMessage{"pilot.item": rawJSON(t, map[string]any{"template": "{{selector}}"})})
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteTargetRegistration(ctx, catalog, "metrics", record); err != nil {
		t.Fatal(err)
	}
	select {
	case revision := <-entered:
		if revision != "s1" {
			t.Fatalf("Applied revision = %q", revision)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Applied was not called within 10s")
	}
	// Applied is held: no read during it may report the revision accepted.
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if status, found := manager.Statuses()["enrich"]; found && status.SettingsRevision == "s1" && status.Status == "accepted" {
			t.Fatalf("status accepted published while Applied runs: %+v", status)
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(release)
	released = true
	requireEventually(t, 10*time.Second, func() bool {
		status := manager.Statuses()["enrich"]
		return status.SettingsRevision == "s1" && status.Status == "accepted"
	})
}
