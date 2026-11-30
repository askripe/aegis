package registry_test

import (
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/registry"
)

// TestF295DatasourceGateNamesPassREG3 covers the owner's answer E-35/E-36 for
// F-295 (direction P-47): a datasource gate is published as
// datasource_<alias>; for every alias up to the 20-character limit of the
// effector configuration the manifest with the gate closed or open passes the
// REG-3 validation of the registry, and the former dotted name fails it.
func TestF295DatasourceGateNamesPassREG3(t *testing.T) {
	for _, alias := range []string{"vm", "loki_prod", strings.Repeat("a", primitive.MaxDatasourceAliasLength)} {
		for _, served := range []bool{false, true} {
			gates := primitive.NewGateSet()
			gates.SetDatasource(alias, served)
			published := map[string]string{}
			for name, gate := range gates.Snapshot() {
				published[name] = gate.State
			}
			name := primitive.DatasourceGateName(alias)
			if _, ok := published[name]; !ok {
				t.Fatalf("alias %s served=%v: gate %s not published: %v", alias, served, name, published)
			}
			manifest := registry.ManifestForGatesForTest(published)
			if err := registry.ValidateManifestThroughRegistrationForTest(t, manifest); err != nil {
				t.Fatalf("alias %s served=%v: manifest with %v rejected: %v", alias, served, published, err)
			}
			if gates.CheckDatasource(alias) != nil && served {
				t.Fatalf("alias %s: an open gate refused the operation", alias)
			}
			if gates.CheckDatasource(alias) == nil && !served {
				t.Fatalf("alias %s: a closed gate let the operation pass", alias)
			}
		}
	}
	dotted := registry.ManifestForGatesForTest(map[string]string{"datasource.vm": "closed"})
	if err := registry.ValidateManifestThroughRegistrationForTest(t, dotted); err == nil {
		t.Fatal("the former dotted gate name must still fail REG-3")
	}
}
