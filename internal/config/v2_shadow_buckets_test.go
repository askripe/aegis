package config

import (
	"reflect"
	"testing"
)

// TestShadowBucketDefaultsAreTheSingleTable pins the D-25/F-41 decision: the
// config table is the one place shadow bucket defaults live, with effects as
// the single aegis_shadow_effects exception to the <production name>_shadow
// rule (MIG-4).
func TestShadowBucketDefaultsAreTheSingleTable(t *testing.T) {
	defaults := ShadowBucketDefaults("aegis", "aegis_records")
	want := map[string]string{
		"data":           "aegis_shadow",
		"records":        "aegis_records_shadow",
		"aegis_proc":     "aegis_proc_shadow",
		"aegis_effects":  "aegis_shadow_effects",
		"aegis_outbox":   "aegis_outbox_shadow",
		"aegis_timers":   "aegis_timers_shadow",
		"aegis_locks":    "aegis_locks_shadow",
		"aegis_rate":     "aegis_rate_shadow",
		"aegis_registry": "aegis_registry_shadow",
		"aegis_catalog":  "aegis_catalog_shadow",
		"aegis_blobs":    "aegis_blobs_shadow",
	}
	if !reflect.DeepEqual(defaults, want) {
		t.Fatalf("ShadowBucketDefaults = %#v, want %#v", defaults, want)
	}
	custom := ShadowBucketDefaults("custom_data", "custom_records")
	if custom["data"] != "custom_data_shadow" || custom["records"] != "custom_records_shadow" {
		t.Fatalf("v1-named buckets must suffix _shadow: %#v", custom)
	}
	if custom["aegis_effects"] != "aegis_shadow_effects" {
		t.Fatalf("effects default must stay aegis_shadow_effects: %#v", custom)
	}
}

// TestHostLoadFillsShadowBucketsFromTheTable verifies that loading a host
// configuration resolves every shadow alias to the table default and keeps
// operator overrides.
func TestHostLoadFillsShadowBucketsFromTheTable(t *testing.T) {
	content := v2YAML + "host:\n  mode: shadow\n  shadow:\n    buckets:\n      aegis_proc: custom_proc\n"
	loaded, err := loadV2ForTest(t, content, []Role{RoleHost}, map[string]string{PasswordEnv: "test-nats-password"})
	if err != nil {
		t.Fatal(err)
	}
	got := loaded.Host.ShadowBuckets
	want := ShadowBucketDefaults("aegis", "aegis_records")
	want["aegis_proc"] = "custom_proc"
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("loaded ShadowBuckets = %#v, want the table with the override: %#v", got, want)
	}
}
