package primitive

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func f1061Template(id, revision, uid string) Template {
	return Template{ID: id, Kind: "metrics", Datasource: "vm_extra", Text: "up{ {{selector}} }", DatasourceUID: uid, SettingsRevision: revision}
}

func f1061Check(t *testing.T, err error) string {
	t.Helper()
	var registration *RegistrationError
	if !errors.As(err, &registration) {
		t.Fatalf("error %v is not a RegistrationError", err)
	}
	return registration.Check
}

// F-1061, owner answer E-71 (option b): the effector keeps the uid of an
// additional datasource per process type and settings revision. A new
// revision registers its own uid without an effector restart; within one
// revision an alias has one uid; the oldest accepted revision beyond
// RetainedSettingsRevisions is removed with its uids.
func TestF1061AdditionalDatasourcePerRevision(t *testing.T) {
	t.Run("a new revision registers its own uid without a restart", func(t *testing.T) {
		registry := NewTemplateRegistry(map[string]string{"vm": "victoria-metrics"})
		if err := registry.Register(f1061Template("enrich.p.extra", "s1", "uid-1")); err != nil {
			t.Fatal(err)
		}
		registry.AcceptRevision("enrich", "s1")
		if uid, ok := registry.ExtraDatasourceFor("enrich.p.extra", "vm_extra"); !ok || uid != "uid-1" {
			t.Fatalf("s1 uid = %q %v", uid, ok)
		}
		if err := registry.Register(f1061Template("enrich.p.extra", "s2", "uid-2")); err != nil {
			t.Fatalf("a new revision with another uid must register: %v", err)
		}
		if uid, _ := registry.ExtraDatasourceFor("enrich.p.extra", "vm_extra"); uid != "uid-1" {
			t.Fatalf("before s2 is accepted the current revision s1 serves: %q", uid)
		}
		registry.AcceptRevision("enrich", "s2")
		if uid, _ := registry.ExtraDatasourceFor("enrich.p.extra", "vm_extra"); uid != "uid-2" {
			t.Fatalf("after s2 is accepted it serves: %q", uid)
		}
		if uid, _ := registry.ExtraDatasource("vm_extra"); uid != "uid-2" {
			t.Fatalf("the preflight resolver follows the current revision: %q", uid)
		}
	})
	t.Run("one uid per alias within a revision", func(t *testing.T) {
		registry := NewTemplateRegistry(map[string]string{"vm": "victoria-metrics"})
		if err := registry.Register(f1061Template("enrich.p.a", "s1", "uid-1")); err != nil {
			t.Fatal(err)
		}
		err := registry.Register(f1061Template("enrich.p.b", "s1", "uid-other"))
		if check := f1061Check(t, err); check != "additional datasource uid differs" {
			t.Fatalf("check = %q", check)
		}
		if err := registry.Register(f1061Template("enrich.p.b", "s1", "uid-1")); err != nil {
			t.Fatalf("the same uid within a revision must register: %v", err)
		}
	})
	t.Run("types are separate", func(t *testing.T) {
		registry := NewTemplateRegistry(map[string]string{"vm": "victoria-metrics"})
		if err := registry.Register(f1061Template("enrich.p.a", "s1", "uid-enrich")); err != nil {
			t.Fatal(err)
		}
		registry.AcceptRevision("enrich", "s1")
		if err := registry.Register(f1061Template("other.p.a", "r1", "uid-other")); err != nil {
			t.Fatalf("another type may give the alias another uid: %v", err)
		}
		registry.AcceptRevision("other", "r1")
		if uid, _ := registry.ExtraDatasourceFor("enrich.p.a", "vm_extra"); uid != "uid-enrich" {
			t.Fatalf("enrich uid = %q", uid)
		}
		if uid, _ := registry.ExtraDatasourceFor("other.p.a", "vm_extra"); uid != "uid-other" {
			t.Fatalf("other uid = %q", uid)
		}
		registry.ForgetType("other")
		if _, ok := registry.ExtraDatasourceFor("other.p.a", "vm_extra"); ok {
			t.Fatal("a forgotten type keeps no uid")
		}
	})
	t.Run("a rejected revision keeps no uid and the previous one serves", func(t *testing.T) {
		registry := NewTemplateRegistry(map[string]string{"vm": "victoria-metrics"})
		_ = registry.Register(f1061Template("enrich.p.a", "s1", "uid-1"))
		registry.AcceptRevision("enrich", "s1")
		_ = registry.Register(f1061Template("enrich.p.a", "s2", "uid-2"))
		registry.RejectRevision("enrich", "s2")
		if uid, _ := registry.ExtraDatasourceFor("enrich.p.a", "vm_extra"); uid != "uid-1" {
			t.Fatalf("uid after rejection = %q", uid)
		}
		if _, kept := registry.types["enrich"].revisions["s2"]; kept {
			t.Fatal("the rejected revision kept its uids")
		}
	})
	t.Run("the current revision without the alias falls back to the newest retained one", func(t *testing.T) {
		registry := NewTemplateRegistry(map[string]string{"vm": "victoria-metrics"})
		_ = registry.Register(f1061Template("enrich.p.a", "s1", "uid-1"))
		registry.AcceptRevision("enrich", "s1")
		registry.AcceptRevision("enrich", "s2")
		if uid, ok := registry.ExtraDatasourceFor("enrich.p.a", "vm_extra"); !ok || uid != "uid-1" {
			t.Fatalf("fallback uid = %q %v", uid, ok)
		}
	})
	t.Run("old revisions beyond the retained count are removed", func(t *testing.T) {
		registry := NewTemplateRegistry(map[string]string{"vm": "victoria-metrics"})
		for i := 1; i <= RetainedSettingsRevisions+2; i++ {
			revision := fmt.Sprintf("s%d", i)
			if err := registry.Register(f1061Template("enrich.p.a", revision, "uid-"+revision)); err != nil {
				t.Fatal(err)
			}
			registry.AcceptRevision("enrich", revision)
		}
		tables := registry.types["enrich"]
		if len(tables.accepted) != RetainedSettingsRevisions || len(tables.revisions) != RetainedSettingsRevisions {
			t.Fatalf("retained accepted %v, tables %d, want %d", tables.accepted, len(tables.revisions), RetainedSettingsRevisions)
		}
		for _, gone := range []string{"s1", "s2"} {
			if _, kept := tables.revisions[gone]; kept {
				t.Fatalf("revision %s beyond the retained count kept its uids", gone)
			}
		}
		if tables.accepted[0] != "s3" || tables.accepted[len(tables.accepted)-1] != "s7" {
			t.Fatalf("accepted order %v", tables.accepted)
		}
		// An older revision written again (a host of it restarted) becomes the
		// current one; it is not counted twice.
		_ = registry.Register(f1061Template("enrich.p.a", "s5", "uid-s5"))
		registry.AcceptRevision("enrich", "s5")
		if uid, _ := registry.ExtraDatasourceFor("enrich.p.a", "vm_extra"); uid != "uid-s5" || len(tables.accepted) != RetainedSettingsRevisions {
			t.Fatalf("rewritten s5: uid %q accepted %v", uid, tables.accepted)
		}
	})
	t.Run("a query uses the uid of its template's type and current revision", func(t *testing.T) {
		var mu sync.Mutex
		var paths []string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			paths = append(paths, r.URL.Path)
			mu.Unlock()
			writeJSON(t, w, map[string]any{"status": "success", "data": map[string]any{"result": []any{}}})
		}))
		defer server.Close()
		aliases := map[string]string{"vm": "victoria-metrics"}
		registry := NewTemplateRegistry(aliases)
		service := testGrafana(t, server, aliases, newMemoryBlobs(), NewGateSet())
		service.ExtraDatasource, service.ExtraDatasourceFor = registry.ExtraDatasource, registry.ExtraDatasourceFor
		queries := &QueryService{Grafana: service, Templates: registry}
		query := func() string {
			t.Helper()
			mu.Lock()
			paths = nil
			mu.Unlock()
			if _, failure := queries.Query(context.Background(), "metrics.query", QueryArgs{TemplateID: "enrich.p.a", Datasource: "vm_extra",
				Matchers: map[string]string{"job": "x"}, Window: QueryWindow{TimeMS: int64Pointer(1700000000000)}}); failure != nil {
				t.Fatalf("query failed: %+v", failure)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(paths) != 1 {
				t.Fatalf("paths = %v", paths)
			}
			return paths[0]
		}
		_ = registry.Register(f1061Template("enrich.p.a", "s1", "uid-1"))
		registry.AcceptRevision("enrich", "s1")
		if path := query(); !strings.Contains(path, "/uid/uid-1/") {
			t.Fatalf("s1 query path = %s", path)
		}
		_ = registry.Register(f1061Template("enrich.p.a", "s2", "uid-2"))
		registry.AcceptRevision("enrich", "s2")
		if path := query(); !strings.Contains(path, "/uid/uid-2/") {
			t.Fatalf("s2 query path = %s", path)
		}
	})
}
