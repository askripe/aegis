package enrich

import (
	"os"
	"slices"
	"testing"

	"gopkg.in/yaml.v3"
)

// F-1031, owner answer E-66 (option (b), P-126): the generated enrich
// definition always declares the registration targets metrics and logs,
// whatever query kinds the shipped enrichment.yaml uses; a target whose
// entries evaluate to an empty map is neither written nor waited for by the
// host (internal/host.TestWFEFC15StartupRegistrationGate).
func TestF1031EnrichDeclaresMetricsAndLogs(t *testing.T) {
	var definition struct {
		Registrations []struct {
			Target  string `yaml:"target"`
			Entries string `yaml:"entries"`
		} `yaml:"registrations"`
	}
	raw, err := os.ReadFile("../../../procedures/processes/enrich.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(raw, &definition); err != nil {
		t.Fatal(err)
	}
	got := []string{}
	for _, registration := range definition.Registrations {
		if registration.Entries == "" {
			t.Fatalf("registration %s has no entries expression", registration.Target)
		}
		got = append(got, registration.Target)
	}
	if want := []string{"metrics", "logs"}; !slices.Equal(got, want) {
		t.Fatalf("registration targets = %v, want %v", got, want)
	}
}
