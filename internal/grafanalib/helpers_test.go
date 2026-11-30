package grafanalib

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestLibraryHelperSurface(t *testing.T) {
	// The Go copies of the procedure logic this test used to exercise were
	// deleted (E-30); their behaviours are asserted on the shipped procedures
	// in a3s1_u1_helper_surface_test.go. StableTemplateID is production code.
	t.Run("stable template id", func(t *testing.T) {
		if id, err := StableTemplateID("p-1", "q-rate"); err != nil || id != "enrich.p-1.q-rate" {
			t.Fatalf("template id = %q, %v", id, err)
		}
		if _, err := StableTemplateID("bad profile", "q"); err == nil {
			t.Fatal("invalid profile accepted")
		}
	})
}

func TestSettingsHelperEdges(t *testing.T) {
	t.Run("type errors name exact inline field", func(t *testing.T) {
		raw := strings.Replace(string(shippedYAML(t)), "max_slices: 5", "max_slices: five", 1)
		if _, err := LoadSettings([]byte(raw), shippedLoadOptions()); err == nil || !strings.Contains(err.Error(), "defaults.repeat.max_slices") {
			t.Fatalf("type error = %v", err)
		}
	})
	t.Run("empty oversized and multiple documents", func(t *testing.T) {
		if _, err := LoadSettings(nil, shippedLoadOptions()); err == nil {
			t.Fatal("empty settings accepted")
		}
		if _, err := LoadSettings(make([]byte, 1024*1024+1), shippedLoadOptions()); err == nil {
			t.Fatal("oversized settings accepted")
		}
		raw := append(shippedYAML(t), []byte("---\n"+string(shippedYAML(t)))...)
		if _, err := LoadSettings(raw, shippedLoadOptions()); err == nil {
			t.Fatal("multiple documents accepted")
		}
	})
	t.Run("duration JSON and template conflicts", func(t *testing.T) {
		raw, err := json.Marshal(Duration(90 * time.Second))
		if err != nil || string(raw) != `"1m30s"` {
			t.Fatalf("duration JSON = %s, %v", raw, err)
		}
		if Duration(90*time.Second).Milliseconds() != 90_000 || Duration(90*time.Second).String() != "1m30s" {
			t.Fatal("duration conversions differ")
		}
		profile := EffectiveProfile{Name: "p", Items: []Item{{ID: "q", Query: &Query{Datasource: "vm", Kind: "metrics_range", Template: "up{ {{selector}} }", Matchers: []string{"pod"}}}}, Repeat: EffectiveRepeat{Items: []Item{{ID: "q", Query: &Query{Datasource: "vm", Kind: "metrics_range", Template: "rate(up{ {{selector}} }[1m])", Matchers: []string{"pod"}}}}}}
		if err := RegisterTemplates([]EffectiveProfile{profile}, func(TemplateRegistration) error { return nil }); err == nil || !strings.Contains(err.Error(), "registrations differ") {
			t.Fatalf("conflicting base/repeat registration = %v", err)
		}
	})
	t.Run("ledger row inequality", func(t *testing.T) {
		s, _ := loadShipped(t)
		s.Runbooks[0].CatalogID = "different"
		err := ValidateShippedLedger(s.Runbooks)
		if err == nil || !strings.Contains(err.Error(), "ledger row differs") {
			t.Fatalf("changed ledger row error = %v", err)
		}
	})
	t.Run("template placeholder set validation", func(t *testing.T) {
		for _, tc := range []struct {
			name, text string
			matchers   []string
			params     map[string]float64
		}{
			{"unmatched close", "up}}", []string{"pod"}, nil},
			{"unterminated", "up{{selector", []string{"pod"}, nil},
			{"value outside matchers", "up{ {{value:other}} }", []string{"pod"}, nil},
			{"missing value", "up{ {{value:pod}} }", []string{"pod", "team"}, nil},
			{"numeric mismatch", "rate(up{ {{selector}} }[{{num:range_s}}s])", []string{"pod"}, map[string]float64{"other": 1}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if err := ValidateQueryTemplate(tc.text, tc.matchers, tc.params); err == nil {
					t.Fatal("invalid template accepted")
				}
			})
		}
		if err := ValidateQueryTemplate("rate(up{ {{selector}} }[{{num:range_s}}s])", []string{"pod"}, map[string]float64{"range_s": 300}); err != nil {
			t.Fatal(err)
		}
	})
}
