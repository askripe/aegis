package primitive

import "testing"

// TestF1222RewriteOfOneRevisionReplacesItsEntries: a registration record
// written again under the same settings revision replaces that revision's
// entries and uids once it is accepted (owner answer E-79 to blocker F-1221,
// option (a) of D-245, P-161): an entry the new record dropped is no longer served, a
// changed text or uid is accepted, and until the new record is accepted the
// previous table keeps serving.
func TestF1222RewriteOfOneRevisionReplacesItsEntries(t *testing.T) {
	t.Run("an entry the rewritten record drops is no longer served", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, Template{ID: "enrich.p.a", Kind: "metrics", Datasource: "vm", Text: "a{ {{selector}} }", SettingsRevision: "s1"})
		f1158Register(t, registry, Template{ID: "enrich.p.b", Kind: "metrics", Datasource: "vm", Text: "b{ {{selector}} }", SettingsRevision: "s1"})
		registry.AcceptRevision("enrich", "s1")
		if query := f1158Build(t, registry, "enrich.p.b", "metrics.query", "vm"); query != `b{ job="x" }` {
			t.Fatalf("s1 b query = %q", query)
		}
		f1158Register(t, registry, Template{ID: "enrich.p.a", Kind: "metrics", Datasource: "vm", Text: "a{ {{selector}} }", SettingsRevision: "s1"})
		if query := f1158Build(t, registry, "enrich.p.b", "metrics.query", "vm"); query != `b{ job="x" }` {
			t.Fatalf("before the rewrite is accepted the previous table serves: %q", query)
		}
		registry.AcceptRevision("enrich", "s1")
		f1158Unknown(t, registry, "enrich.p.b")
		if query := f1158Build(t, registry, "enrich.p.a", "metrics.query", "vm"); query != `a{ job="x" }` {
			t.Fatalf("s1 a query = %q", query)
		}
	})
	t.Run("a changed text under the same revision is accepted and served", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t1{ {{selector}} }", SettingsRevision: "s1"})
		registry.AcceptRevision("enrich", "s1")
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t2{ {{selector}} }", SettingsRevision: "s1"})
		if query := f1158Build(t, registry, "enrich.p.q", "metrics.query", "vm"); query != `t1{ job="x" }` {
			t.Fatalf("before the rewrite is accepted t1 serves: %q", query)
		}
		registry.AcceptRevision("enrich", "s1")
		if query := f1158Build(t, registry, "enrich.p.q", "metrics.query", "vm"); query != `t2{ job="x" }` {
			t.Fatalf("rewritten s1 query = %q", query)
		}
	})
	t.Run("a changed additional uid under the same revision is accepted", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, f1061Template("enrich.p.extra", "s1", "uid-1"))
		registry.AcceptRevision("enrich", "s1")
		f1158Register(t, registry, f1061Template("enrich.p.extra", "s1", "uid-2"))
		if uid, _ := registry.ExtraDatasourceFor("enrich.p.extra", "vm_extra"); uid != "uid-1" {
			t.Fatalf("before the rewrite is accepted uid-1 serves: %q", uid)
		}
		registry.AcceptRevision("enrich", "s1")
		if uid, _ := registry.ExtraDatasourceFor("enrich.p.extra", "vm_extra"); uid != "uid-2" {
			t.Fatalf("rewritten s1 uid = %q", uid)
		}
	})
	t.Run("a rejected rewrite removes the revision and the previous revision serves", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t1{ {{selector}} }", SettingsRevision: "s1"})
		registry.AcceptRevision("enrich", "s1")
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t2{ {{selector}} }", SettingsRevision: "s2"})
		registry.AcceptRevision("enrich", "s2")
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t3{ {{selector}} }", SettingsRevision: "s2"})
		registry.RejectRevision("enrich", "s2")
		if query := f1158Build(t, registry, "enrich.p.q", "metrics.query", "vm"); query != `t1{ job="x" }` {
			t.Fatalf("after the rejected rewrite s1 serves: %q", query)
		}
		tables := registry.types["enrich"]
		if _, kept := tables.revisions["s2"]; kept {
			t.Fatal("the rejected revision kept its table")
		}
		if _, kept := tables.staging["s2"]; kept {
			t.Fatal("the rejected record kept its staging table")
		}
	})
	t.Run("an accepted record without entries leaves its revision empty", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t1{ {{selector}} }", SettingsRevision: "s1"})
		registry.AcceptRevision("enrich", "s1")
		registry.AcceptRevision("enrich", "s1")
		f1158Unknown(t, registry, "enrich.p.q")
	})
	t.Run("direct registrations without a revision are still kept together", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, Template{ID: "enrich.p.a", Kind: "metrics", Datasource: "vm", Text: "a{ {{selector}} }"})
		f1158Register(t, registry, Template{ID: "enrich.p.b", Kind: "metrics", Datasource: "vm", Text: "b{ {{selector}} }"})
		f1158Build(t, registry, "enrich.p.a", "metrics.query", "vm")
		f1158Build(t, registry, "enrich.p.b", "metrics.query", "vm")
		err := registry.Register(Template{ID: "enrich.p.a", Kind: "metrics", Datasource: "vm", Text: "a2{ {{selector}} }"})
		if check := f1061Check(t, err); check != "duplicate id" {
			t.Fatalf("check = %q", check)
		}
	})
}
