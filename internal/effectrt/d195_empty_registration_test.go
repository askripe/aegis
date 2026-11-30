package effectrt

import "testing"

// This test verifies an empty entries map under EFC-15. The loader keeps the validated empty map;
// no entry or target readiness dependency is introduced.
func TestD195EmptyRegistrationHandedOver(t *testing.T) {
	member := "registrations:\n  - target: metrics\n    entries: 'settings.items.filter(i, false).transformMapEntry(i, v, {v.id: {}})'\n"
	loaded, err := LoadDefinitions(probeRegistrationRoot(t, member, "items:\n  - {id: a, text: one}\n"), LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if reason, disabled := loaded.Disabled["probe"]; disabled {
		t.Fatalf("probe disabled: %s", reason)
	}
	if ids, declared := loaded.Registrations["probe"]["metrics"]; declared || len(ids) != 0 {
		t.Fatalf("metrics ids = %v (key present %v), want no ids and no key", ids, declared)
	}
	entries, declared := loaded.RegistrationEntries["probe"]["metrics"]
	if !declared || entries == nil || len(entries) != 0 {
		t.Fatalf("metrics entries = %#v (declared %v), want the empty map handed over", entries, declared)
	}
}
