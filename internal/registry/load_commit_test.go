package registry

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/askripe/aegis/internal/store"
)

type loadRecorder struct {
	mu       sync.Mutex
	ensured  map[string]int
	fetching map[string]bool
	fetches  map[string]int
	retained map[string]int
}

func newLoadRecorder() *loadRecorder {
	return &loadRecorder{ensured: make(map[string]int), fetching: make(map[string]bool), fetches: make(map[string]int), retained: make(map[string]int)}
}
func (r *loadRecorder) hooks(logger *slog.Logger) LoadHooks {
	return LoadHooks{
		EnsureConsumer: func(_ context.Context, processType string) error {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.ensured[processType]++
			return nil
		},
		SetFetching: func(_ context.Context, processType string, fetching bool) error {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.fetching[processType] = fetching
			if fetching {
				r.fetches[processType]++
			}
			return nil
		},
		Logger: logger,
	}
}

func TestREG8LoadTimeTargetCheck(t *testing.T) {
	t.Run("Typo in a target", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		logger, logs := testLogger()
		recorder := newLoadRecorder()
		controller := NewLoadController(view, recorder.hooks(logger))
		requireNoError(t, controller.AddType(context.Background(), TypeSpec{Type: "ticket_open", Targets: []string{"youtrak.create_issue"}}))
		requireNoError(t, controller.AddType(context.Background(), TypeSpec{Type: "healthy", Targets: nil}))
		if controller.Running("ticket_open") || recorder.ensured["ticket_open"] != 1 || recorder.fetches["ticket_open"] != 0 {
			t.Fatalf("typo consumer state = running=%t ensured=%d fetches=%d", controller.Running("ticket_open"), recorder.ensured["ticket_open"], recorder.fetches["ticket_open"])
		}
		blocked := controller.Blocked()["ticket_open"]
		if len(blocked.Targets) != 1 || blocked.Targets[0] != "youtrak.create_issue" || !controller.Running("healthy") {
			t.Fatalf("blocked/healthy state = %+v", controller.Blocked())
		}
		assertContains(t, logs.String(), "process blocked")
		assertContains(t, logs.String(), "youtrak.create_issue")
	})

	t.Run("Effector starts after the host", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		recorder := newLoadRecorder()
		recorder.retained["enrich"] = 2
		controller := NewLoadController(view, recorder.hooks(nil))
		requireNoError(t, controller.AddType(context.Background(), TypeSpec{Type: "enrich", Targets: []string{"grafana.render_panel"}}))
		if blocked := controller.Blocked()["enrich"]; len(blocked.Targets) != 1 || recorder.retained["enrich"] != 2 {
			t.Fatalf("initial blocked state = %+v", blocked)
		}
		manifest := simpleManifest("grafana", "grafana-a", "render_panel", ClassRead, schema(`{"type":"object"}`))
		observeCatalogManifest(view, manifest, testStarted, 1)
		observeManifest(view, manifest, testStarted, 2)
		requireNoError(t, controller.Recheck(context.Background()))
		if !controller.Running("enrich") || recorder.fetches["enrich"] != 1 || recorder.retained["enrich"] != 2 {
			t.Fatalf("enrich did not start with retained events: running=%t fetches=%d retained=%d", controller.Running("enrich"), recorder.fetches["enrich"], recorder.retained["enrich"])
		}
	})

	t.Run("Dependent type is target_blocked", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		module := testModule("host-a", "enrich", true, false)
		observeCatalogModule(view, module, testStarted, 1)
		observeModule(view, module, testStarted, 2)
		controller := NewLoadController(view, LoadHooks{})
		requireNoError(t, controller.AddType(context.Background(), TypeSpec{Type: "enrich", Targets: []string{"grafana.render_panel"}}))
		requireNoError(t, controller.AddType(context.Background(), TypeSpec{Type: "caller", Targets: []string{"enrich"}}))
		blocked := controller.Blocked()["caller"]
		if blocked.Reason != "target_blocked" || len(blocked.Targets) != 1 || blocked.Targets[0] != "enrich" || controller.Running("caller") {
			t.Fatalf("dependent block = %+v", blocked)
		}
		manifest := simpleManifest("grafana", "grafana-a", "render_panel", ClassRead, schema(`{"type":"object"}`))
		observeCatalogManifest(view, manifest, testStarted, 3)
		observeManifest(view, manifest, testStarted, 4)
		requireNoError(t, controller.Recheck(context.Background()))
		if !controller.Running("enrich") || !controller.Running("caller") {
			t.Fatalf("dependency chain did not recover: %+v", controller.Blocked())
		}
	})

	t.Run("Running type survives forgotten target", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		manifest := simpleManifest("legacy", "legacy-a", "op", ClassRead, schema(`{"type":"object"}`))
		observeCatalogManifest(view, manifest, testStarted, 1)
		observeManifest(view, manifest, testStarted, 2)
		controller := NewLoadController(view, LoadHooks{})
		requireNoError(t, controller.AddType(context.Background(), TypeSpec{Type: "runner", Targets: []string{"legacy.op"}}))
		view.ObserveCatalog(store.Entry{Key: "manifest.legacy", Created: testStarted, Revision: 3, Operation: store.OperationDelete})
		view.ObserveRegistry(store.Entry{Key: "eff.legacy.legacy-a", Created: testStarted, Revision: 4, Operation: store.OperationDelete})
		requireNoError(t, controller.Recheck(context.Background()))
		if view.Resolve("legacy.op").State != Unknown || !controller.Running("runner") {
			t.Fatalf("running type was blocked after forget: %+v", controller.Blocked())
		}
	})

	t.Run("Unavailable does not block and warns once", func(t *testing.T) {
		view, _, _ := newUnitView(newTestClock(testStarted))
		manifest := testManifest("youtrack", "catalog-instance", "2.1.0")
		observeCatalogManifest(view, manifest, testStarted, 1)
		logger, logs := testLogger()
		controller := NewLoadController(view, LoadHooks{Logger: logger})
		requireNoError(t, controller.AddType(context.Background(), TypeSpec{Type: "ticket", Targets: []string{"youtrack.comment"}}))
		requireNoError(t, controller.Recheck(context.Background()))
		if !controller.Running("ticket") || strings.Count(logs.String(), `"msg":"target unavailable"`) != 1 {
			t.Fatalf("unavailable blocked or logged repeatedly: running=%t logs=%s", controller.Running("ticket"), logs.String())
		}
	})
}
