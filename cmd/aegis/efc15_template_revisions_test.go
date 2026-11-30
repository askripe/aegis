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

// TestEFC15TemplateRevisionsThroughTheProductionWiring checks EFC-15 and PRIM-24 through the
// production catalog watcher. New revisions are served without restart, retained revisions remain
// usable, same-revision replacement removes omitted entries, and rejection removes that revision.
func TestEFC15TemplateRevisionsThroughTheProductionWiring(t *testing.T) {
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

	write := func(revision string, texts map[string]string) {
		t.Helper()
		local := make(map[string]json.RawMessage, len(texts))
		for id, text := range texts {
			encoded, err := json.Marshal(map[string]any{"id": "enrich." + id, "kind": "metrics", "datasource": "vm", "template": text})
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
	eventually := func(what string, condition func() bool) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for !condition() {
			if time.Now().After(deadline) {
				t.Fatalf("not reached within 10s: %s (status %+v)", what, manager.Statuses()["enrich"])
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	served := func(id, revision string) func() bool {
		return func() bool {
			template, ok := templates.Lookup(id)
			return ok && template.SettingsRevision == revision
		}
	}
	accepted := func(revision string) func() bool {
		return func() bool {
			status := manager.Statuses()["enrich"]
			return status.Status == "accepted" && status.SettingsRevision == revision
		}
	}
	build := func(id string) string {
		t.Helper()
		query, failure := templates.Build(id, "metrics.query", "vm", map[string]string{"job": "x"}, nil)
		if failure != nil {
			t.Fatalf("build %s: %+v", id, failure)
		}
		return query
	}

	write("s1", map[string]string{"pilot.old": "old{ {{selector}} }", "pilot.q": "t1{ {{selector}} }"})
	eventually("s1 accepted and served", served("enrich.pilot.q", "s1"))
	eventually("s1 status accepted", accepted("s1"))
	if query := build("enrich.pilot.q"); query != `t1{ job="x" }` {
		t.Fatalf("s1 query = %q", query)
	}

	write("s2", map[string]string{"pilot.new": "new{ {{selector}} }", "pilot.q": "t2{ {{selector}} }"})
	eventually("s2 accepted and served", served("enrich.pilot.q", "s2"))
	eventually("a template edit under a new revision is accepted without a restart", accepted("s2"))
	if query := build("enrich.pilot.q"); query != `t2{ job="x" }` {
		t.Fatalf("s2 query = %q", query)
	}
	if query := build("enrich.pilot.new"); query != `new{ job="x" }` {
		t.Fatalf("s2 new entry = %q", query)
	}
	if query := build("enrich.pilot.old"); query != `old{ job="x" }` {
		t.Fatalf("the entry of the retained s1 must keep building: %q", query)
	}

	// Under EFC-15, accepting another record of the same revision replaces its entire table. This
	// verifies changed text and removal of the omitted entry.
	write("s2", map[string]string{"pilot.q": "t3{ {{selector}} }"})
	eventually("the rewritten s2 serves its new text", func() bool {
		query, failure := templates.Build("enrich.pilot.q", "metrics.query", "vm", map[string]string{"job": "x"}, nil)
		return failure == nil && query == `t3{ job="x" }`
	})
	eventually("a rewrite of the same revision is accepted", accepted("s2"))
	if status := manager.Statuses()["enrich"]; status.Status != "accepted" || status.SettingsRevision != "s2" || status.Path != "" {
		t.Fatalf("the rewrite of s2 must not be reported as rejected: %+v", status)
	}
	if _, failure := templates.Build("enrich.pilot.new", "metrics.query", "vm", map[string]string{"job": "x"}, nil); failure == nil ||
		failure.Class != primitive.ClassInvalid || failure.Code != primitive.CodeUnknownTemplate {
		t.Fatalf("an entry the rewritten record dropped must not build: %+v", failure)
	}
	if query := build("enrich.pilot.old"); query != `old{ job="x" }` {
		t.Fatalf("the entry of the retained s1 must keep building: %q", query)
	}

	// The same revision s2 written again with an invalid pilot.q (an
	// unexpanded profile reference) and pilot.new is rejected; the rejection
	// removes the whole revision s2, the entries this record registered
	// before its failing one included, and s1 serves again.
	write("s2", map[string]string{"pilot.new": "new{ {{selector}} }", "pilot.q": "t4{ ${profile} }"})
	eventually("s2 rejected", func() bool {
		status := manager.Statuses()["enrich"]
		return status.SettingsRevision == "s2" && status.Status == "rejected"
	})
	eventually("the rejected revision's entries are gone", func() bool {
		query, failure := templates.Build("enrich.pilot.q", "metrics.query", "vm", map[string]string{"job": "x"}, nil)
		return failure == nil && query == `t1{ job="x" }`
	})
	if _, failure := templates.Build("enrich.pilot.new", "metrics.query", "vm", map[string]string{"job": "x"}, nil); failure == nil ||
		failure.Class != primitive.ClassInvalid || failure.Code != primitive.CodeUnknownTemplate {
		t.Fatalf("the rejected entry must not build: %+v", failure)
	}
	if path := manager.Statuses()["enrich"].Path; path != "entries.pilot.q.template" {
		t.Fatalf("rejection path = %q", path)
	}
}
