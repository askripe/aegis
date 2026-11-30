package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// TestF1061RegistrationOfANewRevisionWithoutRestart runs the production wiring
// of the metrics and logs effectors (wireTemplateRegistrations: the
// registration manager over the catalog, the template validator with the
// record's settings revision and the template registry) over a live
// JetStream catalog. Owner answer E-71 to F-1061 (option b): a host of a new
// settings revision that gives an additional datasource another uid is
// accepted by the running effector, without a restart, and queries of the
// type then use the new uid; a record that gives one alias two uids within a
// revision is rejected with the path of the entry.
func TestF1061RegistrationOfANewRevisionWithoutRestart(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	conn, err := openV2Effector(context.Background(), cfg, zzObservability(t).role("effector"), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	catalog, err := conn.Store(store.KindCatalog)
	if err != nil {
		t.Fatal(err)
	}
	templates := primitive.NewTemplateRegistry(map[string]string{"vm": "victoria-metrics"})
	manager := effector.NewRegistrationManager("metrics", catalog, nil)
	wireTemplateRegistrations(manager, templates)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := manager.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer manager.Stop()

	write := func(revision string, entries map[string]map[string]any) {
		t.Helper()
		local := make(map[string]json.RawMessage, len(entries))
		for id, entry := range entries {
			encoded, err := json.Marshal(entry)
			if err != nil {
				t.Fatal(err)
			}
			local[id] = encoded
		}
		record, err := effector.BuildRegistration("enrich", revision, local)
		if err != nil {
			t.Fatal(err)
		}
		if err := effector.WriteTargetRegistration(ctx, catalog, "metrics", record); err != nil {
			t.Fatal(err)
		}
	}
	waitStatus := func(revision string) effector.RegistrationStatus {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			status := manager.Statuses()["enrich"]
			if status.SettingsRevision == revision {
				return status
			}
			if time.Now().After(deadline) {
				t.Fatalf("no report for revision %s: %+v", revision, status)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	// The manager calls Applied before it publishes the status (F-1227), so an
	// accepted status already means the revision serves; the bounded wait only
	// guards the check of the registry.
	waitServed := func(id, revision string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			template, ok := templates.Lookup(id)
			if ok && template.SettingsRevision == revision {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s is not served from revision %s: %v %+v", id, revision, ok, template)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	entry := func(uid string) map[string]any {
		return map[string]any{"id": "enrich.p.extra", "kind": "metrics", "datasource": "vm_extra",
			"template": "up{ {{selector}} }", "datasource_uid": uid}
	}

	write("s1", map[string]map[string]any{"p.extra": entry("uid-1")})
	if status := waitStatus("s1"); status.Status != "accepted" {
		t.Fatalf("s1 status = %+v", status)
	}
	waitServed("enrich.p.extra", "s1")
	if uid, ok := templates.ExtraDatasourceFor("enrich.p.extra", "vm_extra"); !ok || uid != "uid-1" {
		t.Fatalf("s1 uid = %q %v", uid, ok)
	}

	write("s2", map[string]map[string]any{"p.extra": entry("uid-2")})
	if status := waitStatus("s2"); status.Status != "accepted" {
		t.Fatalf("the new revision with another uid must be accepted without a restart: %+v", status)
	}
	waitServed("enrich.p.extra", "s2")
	if uid, ok := templates.ExtraDatasourceFor("enrich.p.extra", "vm_extra"); !ok || uid != "uid-2" {
		t.Fatalf("s2 uid = %q %v", uid, ok)
	}
	second := entry("uid-3")
	second["id"] = "enrich.p.extra2"
	// F-1160: p.a-new sorts before the failing p.extra2, so the validator
	// registers it before the record fails; the rejection must drop it.
	fresh := map[string]any{"id": "enrich.p.a-new", "kind": "metrics", "datasource": "vm", "template": "fresh{ {{selector}} }"}
	write("s3", map[string]map[string]any{"p.a-new": fresh, "p.extra": entry("uid-4"), "p.extra2": second})
	status := waitStatus("s3")
	if status.Status != "rejected" || status.Path != "entries.p.extra2.template" {
		t.Fatalf("two uids for one alias within a revision must be rejected at the second entry: %+v", status)
	}
	if uid, _ := templates.ExtraDatasourceFor("enrich.p.extra", "vm_extra"); uid != "uid-2" {
		t.Fatalf("the rejected revision must not serve: %q", uid)
	}
	if template, ok := templates.Lookup("enrich.p.a-new"); ok {
		t.Fatalf("an entry the rejected record registered before its failure must not resolve: %+v", template)
	}
	if template, ok := templates.Lookup("enrich.p.extra"); !ok || template.SettingsRevision != "s2" {
		t.Fatalf("the entry of the accepted s2 must keep serving: %v %+v", ok, template)
	}

	// F-1162: deleting the type's reg. key removes every revision of the
	// type through the production wiring (registrations.Removed =
	// templates.ForgetType, D-237 (a)).
	current, err := catalog.Get(ctx, "reg.metrics.enrich")
	if err != nil {
		t.Fatal(err)
	}
	if err := catalog.Delete(ctx, "reg.metrics.enrich", current.Revision); err != nil {
		t.Fatal(err)
	}
	// The manager drops the status before it calls Removed, so the wait is on
	// the registry itself, bounded.
	deadline := time.Now().Add(10 * time.Second)
	for {
		_, listed := manager.Statuses()["enrich"]
		_, uidKept := templates.ExtraDatasourceFor("enrich.p.extra", "vm_extra")
		_, templateKept := templates.Lookup("enrich.p.extra")
		if !listed && !uidKept && !templateKept {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("a deleted type is kept: listed %v, uid %v, template %v", listed, uidKept, templateKept)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
