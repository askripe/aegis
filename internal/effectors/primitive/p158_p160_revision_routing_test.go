package primitive

import (
	"context"
	"testing"
)

// TestP158AdditionalDatasourceRouting pins the owner answer E-79 to blocker
// F-1155 (option (a) of D-238, P-158, P-159): a query uses the uid of the
// current settings revision of its template's type, an older uid is kept only
// as a fallback among the retained revisions, the preflight probe of the
// metrics and logs effectors takes the uid of the first process type in name
// order, and alerts.snapshot, served by the alerts effector without a
// template registry, does not resolve an additional alias.
func TestP158AdditionalDatasourceRouting(t *testing.T) {
	t.Run("queries of every host use the current revision's uid", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, f1061Template("enrich.p.q", "s1", "uid-old"))
		registry.AcceptRevision("enrich", "s1")
		f1158Register(t, registry, f1061Template("enrich.p.q", "s2", "uid-new"))
		registry.AcceptRevision("enrich", "s2")
		if uid, ok := registry.ExtraDatasourceFor("enrich.p.q", "vm_extra"); !ok || uid != "uid-new" {
			t.Fatalf("query uid = %q %v, want uid-new", uid, ok)
		}
		service := &GrafanaService{Datasources: f1158Aliases(), ExtraDatasource: registry.ExtraDatasource, ExtraDatasourceFor: registry.ExtraDatasourceFor}
		if uid, failure := service.datasourceFor("enrich.p.q", "vm_extra"); failure != nil || uid != "uid-new" {
			t.Fatalf("service query uid = %q %+v, want uid-new", uid, failure)
		}
	})
	t.Run("the probe takes the first process type in name order", func(t *testing.T) {
		registry := NewTemplateRegistry(f1158Aliases())
		f1158Register(t, registry, f1061Template("zeta.p.q", "z1", "uid-zeta"))
		registry.AcceptRevision("zeta", "z1")
		f1158Register(t, registry, f1061Template("alpha.p.q", "a1", "uid-alpha"))
		registry.AcceptRevision("alpha", "a1")
		if uid, ok := registry.ExtraDatasource("vm_extra"); !ok || uid != "uid-alpha" {
			t.Fatalf("probe uid = %q %v, want uid-alpha", uid, ok)
		}
		if uid, ok := registry.ExtraDatasourceFor("zeta.p.q", "vm_extra"); !ok || uid != "uid-zeta" {
			t.Fatalf("zeta query uid = %q %v, want uid-zeta", uid, ok)
		}
	})
	t.Run("alerts.snapshot does not resolve an additional alias", func(t *testing.T) {
		service := &GrafanaService{Datasources: f1158Aliases()}
		queries := &QueryService{Grafana: service}
		at := int64(1_700_000_000_000)
		_, failure := queries.Alerts(context.Background(), AlertsArgs{
			Datasource: "vm_extra",
			Matchers:   map[string]string{"team": "sre", "kubernetes_cluster_name": "c1"},
			Window:     AlertsWindow{TimeMS: &at},
		})
		if failure == nil || failure.Class != ClassPrecondition || failure.Code != CodeUnknownDatasource {
			t.Fatalf("alerts.snapshot on an additional alias = %+v, want precondition unknown_datasource", failure)
		}
	})
}

// TestP160OldRevisionCallsAfterAShapeEdit pins the owner answer E-79 to
// blocker F-1157 (option (a) of D-240, P-160): until the host rolling update
// is complete, a host of the old revision runs the current entry; when the
// edit changed the entry's alias, kind or placeholders, its calls fail invalid
// datasource_mismatch, template_kind_mismatch or placeholder_mismatch.
func TestP160OldRevisionCallsAfterAShapeEdit(t *testing.T) {
	old := Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t1{ {{selector}} }", SettingsRevision: "s1"}
	cases := []struct {
		name string
		edit Template
		code string
	}{
		{"text only", Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t2{ {{selector}} }", SettingsRevision: "s2"}, ""},
		{"alias", Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm_extra", DatasourceUID: "uid-x", Text: "t2{ {{selector}} }", SettingsRevision: "s2"}, CodeDatasourceMismatch},
		{"kind", Template{ID: "enrich.p.q", Kind: "logs", Datasource: "vm", Text: "{ {{selector}} }", SettingsRevision: "s2"}, CodeTemplateKindMismatch},
		{"placeholders", Template{ID: "enrich.p.q", Kind: "metrics", Datasource: "vm", Text: "t2{ {{selector}} }[{{num:window}}s]", SettingsRevision: "s2"}, CodePlaceholderMismatch},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			registry := NewTemplateRegistry(f1158Aliases())
			f1158Register(t, registry, old)
			registry.AcceptRevision("enrich", "s1")
			f1158Register(t, registry, tc.edit)
			registry.AcceptRevision("enrich", "s2")
			query, failure := registry.Build("enrich.p.q", "metrics.query", "vm", map[string]string{"job": "x"}, nil)
			if tc.code == "" {
				if failure != nil || query != `t2{ job="x" }` {
					t.Fatalf("old-revision call = %q %+v, want the current text", query, failure)
				}
				return
			}
			if failure == nil || failure.Class != ClassInvalid || failure.Code != tc.code {
				t.Fatalf("old-revision call = %q %+v, want invalid %s", query, failure, tc.code)
			}
		})
	}
}
