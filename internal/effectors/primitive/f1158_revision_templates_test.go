package primitive

import (
	"fmt"
	"testing"
)

func f1158Aliases() map[string]string {
	return map[string]string{"vm": "victoria-metrics", "loki": "loki-uid"}
}

func f1158Register(t *testing.T, registry *TemplateRegistry, entry Template) {
	t.Helper()
	if err := registry.Register(entry); err != nil {
		t.Fatalf("register %s under %q: %v", entry.ID, entry.SettingsRevision, err)
	}
}

func f1158Build(t *testing.T, registry *TemplateRegistry, id, operation, datasource string) string {
	t.Helper()
	query, failure := registry.Build(id, operation, datasource, map[string]string{"job": "x"}, nil)
	if failure != nil {
		t.Fatalf("build %s: %+v", id, failure)
	}
	return query
}

func f1158Unknown(t *testing.T, registry *TemplateRegistry, id string) {
	t.Helper()
	if _, ok := registry.Lookup(id); ok {
		t.Fatalf("%s must not resolve", id)
	}
	if _, failure := registry.Build(id, "metrics.query", "vm", map[string]string{"job": "x"}, nil); failure == nil ||
		failure.Class != ClassInvalid || failure.Code != CodeUnknownTemplate {
		t.Fatalf("build of %s = %+v, want invalid unknown_template", id, failure)
	}
}

// TestF1158TemplateEditUnderANewRevision: EFC-15 keeps the accepted entries
// of every retained settings revision; a new revision may change the text,
// kind or alias of an entry under the same full id, and a query runs the
// entry of the type's current revision, with fallback to the newest retained
// revision that holds the id (owner answer E-79 to blocker F-1157, option
// (a) of D-240, P-160).
func TestF1158TemplateEditUnderANewRevision(t *testing.T) {
	t.Run("an edit under a new revision is accepted and served once accepted", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t1{ {{selector}} }", SettingsRevision: "s1"})
		f1158Unknown(t, registry, "enrich.p.q")
		registry.AcceptRevision("enrich", "s1")
		if query := f1158Build(t, registry, "enrich.p.q", "metrics.query", "vm"); query != `t1{ job="x" }` {
			t.Fatalf("s1 query = %q", query)
		}
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t2{ {{selector}} }", SettingsRevision: "s2"})
		if query := f1158Build(t, registry, "enrich.p.q", "metrics.query", "vm"); query != `t1{ job="x" }` {
			t.Fatalf("before s2 is accepted s1 serves: %q", query)
		}
		registry.AcceptRevision("enrich", "s2")
		if query := f1158Build(t, registry, "enrich.p.q", "metrics.query", "vm"); query != `t2{ job="x" }` {
			t.Fatalf("s2 query = %q", query)
		}
		if entry, _ := registry.Lookup("enrich.p.q"); entry.SettingsRevision != "s2" {
			t.Fatalf("served revision = %q", entry.SettingsRevision)
		}
		// A host of the old revision that writes its record again makes the
		// old text current again (D-240 (a)).
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t1{ {{selector}} }", SettingsRevision: "s1"})
		registry.AcceptRevision("enrich", "s1")
		if query := f1158Build(t, registry, "enrich.p.q", "metrics.query", "vm"); query != `t1{ job="x" }` {
			t.Fatalf("re-accepted s1 query = %q", query)
		}
	})
	t.Run("a rejected edit leaves the previous text serving", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t1{ {{selector}} }", SettingsRevision: "s1"})
		registry.AcceptRevision("enrich", "s1")
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t2{ {{selector}} }", SettingsRevision: "s2"})
		registry.RejectRevision("enrich", "s2")
		if query := f1158Build(t, registry, "enrich.p.q", "metrics.query", "vm"); query != `t1{ job="x" }` {
			t.Fatalf("after the rejected s2 query = %q", query)
		}
	})
	t.Run("kind and alias may change under a new revision", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t1{ {{selector}} }", SettingsRevision: "s1"})
		registry.AcceptRevision("enrich", "s1")
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "logs", Datasource: "loki", Text: "{ {{selector}} }", SettingsRevision: "s2"})
		registry.AcceptRevision("enrich", "s2")
		if query := f1158Build(t, registry, "enrich.p.q", "logs.query_range", "loki"); query != `{ job="x" }` {
			t.Fatalf("s2 logs query = %q", query)
		}
		if _, failure := registry.Build("enrich.p.q", "metrics.query", "vm", map[string]string{"job": "x"}, nil); failure == nil || failure.Code != CodeTemplateKindMismatch {
			t.Fatalf("the s1 kind no longer serves: %+v", failure)
		}
		kinds := registry.DatasourceKinds()
		if !kinds["loki"]["logs"] || !kinds["vm"]["metrics"] {
			t.Fatalf("probe kinds count the entries of both accepted revisions: %v", kinds)
		}
	})
	t.Run("within one record a changed entry is still a duplicate id", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t1{ {{selector}} }", SettingsRevision: "s1"})
		err := registry.Register(Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t2{ {{selector}} }", SettingsRevision: "s1"})
		if check := f1061Check(t, err); check != "duplicate id" {
			t.Fatalf("check = %q", check)
		}
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t1{ {{selector}} }", SettingsRevision: "s1"})
	})
	t.Run("the current revision without the id falls back to the newest retained one", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, Template{ID: "enrich.p.old", Kind: "metrics", Datasource: "vm", Text: "old{ {{selector}} }", SettingsRevision: "s1"})
		registry.AcceptRevision("enrich", "s1")
		f1158Register(t, registry, Template{ID: "enrich.p.new", Kind: "metrics", Datasource: "vm", Text: "new{ {{selector}} }", SettingsRevision: "s2"})
		registry.AcceptRevision("enrich", "s2")
		if query := f1158Build(t, registry, "enrich.p.old", "metrics.query", "vm"); query != `old{ job="x" }` {
			t.Fatalf("fallback query = %q", query)
		}
		if query := f1158Build(t, registry, "enrich.p.new", "metrics.query", "vm"); query != `new{ job="x" }` {
			t.Fatalf("current query = %q", query)
		}
	})
	t.Run("entries beyond the retained revisions are removed with the uids", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, Template{ID: "enrich.p.only-s1", Kind: "metrics", Datasource: "vm", Text: "s1{ {{selector}} }", SettingsRevision: "s1"})
		registry.AcceptRevision("enrich", "s1")
		for i := 2; i <= RetainedSettingsRevisions+1; i++ {
			registry.AcceptRevision("enrich", fmt.Sprintf("s%d", i))
		}
		f1158Unknown(t, registry, "enrich.p.only-s1")
	})
	t.Run("probe kinds count accepted revisions only", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t1{ {{selector}} }", SettingsRevision: "s1"})
		if kinds := registry.DatasourceKinds(); len(kinds) != 0 {
			t.Fatalf("an unaccepted revision is probed: %v", kinds)
		}
		registry.AcceptRevision("enrich", "s1")
		if kinds := registry.DatasourceKinds(); !kinds["vm"]["metrics"] || len(kinds) != 1 {
			t.Fatalf("kinds = %v", kinds)
		}
	})
}

// TestF1159ForgetTypeRemovesTemplates: a deleted reg. key removes every
// revision of the type, its template entries with its uids (D-237 (a)).
func TestF1159ForgetTypeRemovesTemplates(t *testing.T) {
	registry := NewTemplateRegistry(f1158Aliases())
	f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm_extra", Text: "t1{ {{selector}} }", DatasourceUID: "uid-1", SettingsRevision: "s1"})
	registry.AcceptRevision("enrich", "s1")
	f1158Register(t, registry, Template{ID: "enrich.p.r", Kind: "metrics", Datasource: "vm", Text: "r{ {{selector}} }", SettingsRevision: "s2"})
	registry.AcceptRevision("enrich", "s2")
	f1158Register(t, registry, Template{ID: "other.p.q", Kind: "logs", Datasource: "loki", Text: "{ {{selector}} }", SettingsRevision: "r1"})
	registry.AcceptRevision("other", "r1")
	if kinds := registry.DatasourceKinds(); !kinds["vm_extra"]["metrics"] || !kinds["vm"]["metrics"] {
		t.Fatalf("kinds before = %v", kinds)
	}
	registry.ForgetType("enrich")
	f1158Unknown(t, registry, "enrich.p.q")
	f1158Unknown(t, registry, "enrich.p.r")
	if _, ok := registry.ExtraDatasourceFor("enrich.p.q", "vm_extra"); ok {
		t.Fatal("a forgotten type keeps a uid")
	}
	kinds := registry.DatasourceKinds()
	if kinds["vm_extra"] != nil || kinds["vm"] != nil || !kinds["loki"]["logs"] {
		t.Fatalf("kinds after = %v", kinds)
	}
	if _, ok := registry.Lookup("other.p.q"); !ok {
		t.Fatal("another type must keep its entries")
	}
	f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "changed{ {{selector}} }", SettingsRevision: "s3"})
	registry.AcceptRevision("enrich", "s3")
	if query := f1158Build(t, registry, "enrich.p.q", "metrics.query", "vm"); query != `changed{ job="x" }` {
		t.Fatalf("re-created type query = %q", query)
	}
}

// TestF1160RejectedRevisionDropsItsEntries: the entries a rejected record
// registered before its failing entry are removed with the revision (EFC-15,
// D-237 (a)).
func TestF1160RejectedRevisionDropsItsEntries(t *testing.T) {
	registry := NewTemplateRegistry(f1158Aliases())
	f1158Register(t, registry, Template{ID: "enrich.p.base", Kind: "metrics", Datasource: "vm", Text: "base{ {{selector}} }", SettingsRevision: "s1"})
	registry.AcceptRevision("enrich", "s1")
	f1158Register(t, registry, Template{ID: "enrich.p.good", Kind: "logs", Datasource: "loki", Text: "good{ {{selector}} }", SettingsRevision: "s2"})
	if err := registry.Register(Template{ID: "enrich.p.bad", Kind: "metrics", Datasource: "vm", Text: "${unexpanded}", SettingsRevision: "s2"}); err == nil {
		t.Fatal("the failing entry must be refused")
	}
	registry.RejectRevision("enrich", "s2")
	f1158Unknown(t, registry, "enrich.p.good")
	if kinds := registry.DatasourceKinds(); kinds["loki"] != nil {
		t.Fatalf("the rejected entry is probed: %v", kinds)
	}
	if query := f1158Build(t, registry, "enrich.p.base", "metrics.query", "vm"); query != `base{ job="x" }` {
		t.Fatalf("the accepted revision keeps serving: %q", query)
	}
	f1158Register(t, registry, Template{ID: "enrich.p.good", Kind: "metrics", Datasource: "vm", Text: "fixed{ {{selector}} }", SettingsRevision: "s3"})
	registry.AcceptRevision("enrich", "s3")
	if query := f1158Build(t, registry, "enrich.p.good", "metrics.query", "vm"); query != `fixed{ job="x" }` {
		t.Fatalf("corrected revision query = %q", query)
	}
}
