package enrich

import (
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

// TestF293ActiveAlertsSnapshotGetsImportedDatasource checks the datasource passed to the GRL-12
// snapshot call from the ENR-26 high-level item path.
func TestF293ActiveAlertsSnapshotGetsImportedDatasource(t *testing.T) {
	settings, _ := loadShippedEngineSettings(t)
	r := newEnrichRig(t, settings)
	if imports := r.engine.Definition().Imports; len(imports) != 1 || imports[0] != "grafana" {
		t.Fatalf("shipped enrich imports = %v, want [grafana]", imports)
	}
	at := mustTime(t, "2026-11-22T10:00:00Z")
	r.mustApplyStart("aegis.ticket", "T-snap", "T-snap", shippedEvent("T-snap", majorAlert, nil), at)
	var snapshot *effectrt.Command
	commands := r.takeCommands()
	for index := range commands {
		if commandModule(commands[index]) == "snapshot_active_alerts" {
			snapshot = &commands[index]
			break
		}
	}
	if snapshot == nil {
		t.Fatalf("no snapshot_active_alerts command: %d commands", len(commands))
	}
	params, _ := snapshot.Args["params"].(map[string]any)
	if params["datasource"] != "vm" {
		t.Fatalf("snapshot params.datasource = %#v, want vm from imports.grafana.datasources.alerts", params["datasource"])
	}
	snapshotEngine, snapshotPublisher := newModuleEngine(t, "snapshot_active_alerts", r.clock)
	if err := deliverModuleCommand(t, snapshotEngine, *snapshot, at); err != nil {
		t.Fatalf("snapshot_active_alerts start: %v", err)
	}
	queryCall := firstCommand(t, snapshotPublisher, "alerts_query")
	queryEngine, queryPublisher := newModuleEngine(t, "alerts_query", r.clock)
	if err := deliverModuleCommand(t, queryEngine, *queryCall, at); err != nil {
		t.Fatalf("alerts_query start: %v", err)
	}
	effector := firstCommand(t, queryPublisher, "snapshot")
	if effector.Args["datasource"] != "vm" {
		t.Fatalf("alerts.snapshot datasource = %#v, want vm", effector.Args["datasource"])
	}
}
