package primitive

import "testing"

// TestE41AdditionalDatasourceRegistration covers the effector half of the
// owner's answer E-41: a template registration may bring the uid of an
// additional datasource (an alias not in the effector configuration); the
// effector then resolves that alias, refuses an override of a configured
// alias and a second, different uid for the same additional alias.
func TestE41AdditionalDatasourceRegistration(t *testing.T) {
	registry := NewTemplateRegistry(map[string]string{"vm": "victoria-metrics"})
	if err := registry.Register(Template{ID: "enrich.p.extra", Kind: "metrics", Datasource: "vm_extra", Text: "up{ {{selector}} }", DatasourceUID: "extra-uid"}); err != nil {
		t.Fatalf("an additional datasource must register: %v", err)
	}
	if uid, ok := registry.ExtraDatasource("vm_extra"); !ok || uid != "extra-uid" {
		t.Fatalf("extra alias = %q %v", uid, ok)
	}
	if err := registry.Register(Template{ID: "enrich.p.override", Kind: "metrics", Datasource: "vm", Text: "up{ {{selector}} }", DatasourceUID: "other-uid"}); err == nil {
		t.Fatal("an additional uid for a configured alias must be refused")
	}
	if err := registry.Register(Template{ID: "enrich.p.extra2", Kind: "metrics", Datasource: "vm_extra", Text: "up{ {{selector}} }", DatasourceUID: "changed-uid"}); err == nil {
		t.Fatal("a second uid for one additional alias must be refused")
	}
	if err := registry.Register(Template{ID: "enrich.p.unknown", Kind: "metrics", Datasource: "nope", Text: "up{ {{selector}} }"}); err == nil {
		t.Fatal("an unknown alias without uid must still be refused")
	}
	service := &GrafanaService{Datasources: map[string]string{"vm": "victoria-metrics"}, ExtraDatasource: registry.ExtraDatasource}
	if uid, failure := service.datasource("vm_extra"); failure != nil || uid != "extra-uid" {
		t.Fatalf("service resolves the additional alias: %q %+v", uid, failure)
	}
	if kinds := registry.DatasourceKinds(); !kinds["vm_extra"]["metrics"] {
		t.Fatalf("preflight must see the additional alias: %v", kinds)
	}
}
