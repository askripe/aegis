package grafanalib

import (
	"os"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// TestE41HostCopyAndAdditionalDatasources covers S-74 and E-41: the shipped
// enrichment settings load with the host copy of the base aliases (they failed
// with no aliases: "unknown grafana.datasources.vm.uid alias"), an additional
// datasource of a variables module is a known alias (its template
// registration carries datasource_uid through the enrich entries expression),
// and it may not override a base alias.
func TestE41HostCopyAndAdditionalDatasources(t *testing.T) {
	raw, err := os.ReadFile("../../procedures/settings/enrichment.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := LoadSettings(raw, LoadOptions{}); err == nil || !strings.Contains(err.Error(), "unknown grafana.datasources.vm.uid alias") {
		t.Fatalf("without aliases the shipped settings must fail as S-74 found: %v", err)
	}
	host := LoadOptions{Datasources: map[string]string{"vm": "victoria-metrics", "loki": "loki"}, GrafanaBaseURL: "https://grafana.example"}
	if _, err := LoadSettings(raw, host); err != nil {
		t.Fatalf("with the host copy the shipped settings must load: %v", err)
	}
	// F-969: a host copy whose grafana.base_url names another host than
	// links.grafana_base rejects the shipped settings (the runbook section 10
	// sentence on the three places of the real Grafana host).
	otherHost := host
	otherHost.GrafanaBaseURL = "https://grafana.real.example"
	if _, err := LoadSettings(raw, otherHost); err == nil || err.Error() != "links.grafana_base: scheme and host differ from grafana.base_url" {
		t.Fatalf("a host copy with another Grafana host must reject the shipped settings: %v", err)
	}
	var document any
	if err := yaml.Unmarshal([]byte(strings.Replace(string(raw), "datasource: vm, kind: metrics_range, title: scrape status", "datasource: vm_extra, kind: metrics_range, title: scrape status", 1)), &document); err != nil {
		t.Fatal(err)
	}
	withExtra := host
	withExtra.AdditionalDatasources = map[string]string{"vm_extra": "extra-uid"}
	if _, err := LoadDocumentSettings(document, withExtra); err != nil {
		t.Fatalf("an additional datasource must be a known alias: %v", err)
	}
	// The datasource_uid of the template registration is derived by the CEL
	// entries expression of the enrich definition over imports (owner answer
	// E-50, F-1009): effectrt.TestEFC15ShippedEnrichAdditionalDatasourceUID.
	override := host
	override.AdditionalDatasources = map[string]string{"vm": "other"}
	if _, err := LoadDocumentSettings(document, override); err == nil || !strings.Contains(err.Error(), "overrides a configured alias") {
		t.Fatalf("an additional datasource overriding a base alias must fail: %v", err)
	}
}
