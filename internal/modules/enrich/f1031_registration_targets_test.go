package enrich

import (
	"os"
	"slices"
	"testing"

	"gopkg.in/yaml.v3"
)

// ENR-23 and EFC-15 require the generated definition to declare metrics and logs registrations.
// An empty entries map does not add a readiness dependency.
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
