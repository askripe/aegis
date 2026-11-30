package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// str7ProcessesDir writes one root process definition per name with the given
// record member and returns the procedures directory.
func str7ProcessesDir(t *testing.T, records map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "processes"), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, record := range records {
		yaml := `kind: process
name: ` + name + `
initial: ready
start:
  - subject: aegis.test.` + name + `
    key: 'event.data.key'
targets: []
` + record + `
states:
  ready: {}
  done:
    terminal: true
transitions:
  start: '{"state":"done","data":{},"result":{"outcome":"ok"}}'
`
		if err := os.WriteFile(filepath.Join(dir, "processes", name+".yaml"), []byte(yaml), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

// TestSTR7RecordLocationsAtHostLoad pins the STR-7 load rules on
// loadV2Definitions, the definition load every host start runs (buildV2Host):
// a record location whose prefix is not allowed for the data bucket, or that two
// process types declare, fails the load, so host startup stops. It replaces the
// test of a deleted second record-location validator (F-459, F-460).
func TestSTR7RecordLocationsAtHostLoad(t *testing.T) {
	load := func(t *testing.T, records map[string]string) error {
		t.Helper()
		_, err := loadV2Definitions(roleTestConfig(t, "nats://127.0.0.1:1", str7ProcessesDir(t, records)))
		return err
	}

	t.Run("Allowed_locations_load", func(t *testing.T) {
		if err := load(t, map[string]string{
			"linker":  "record: {bucket: data, key: 'link.{key}'}",
			"tracker": "record: {bucket: data, key: 'tkr.{key.0}.{key.1}', parts: [link, episode]}",
		}); err != nil {
			t.Fatalf("link.{key} and tkr.{key.0}.{key.1} rejected: %v", err)
		}
	})

	t.Run("Two_types_claim_one_location", func(t *testing.T) {
		err := load(t, map[string]string{
			"first_ticket":  "record: {bucket: data, key: 'tkr.{key.0}.{key.1}', parts: [link, episode]}",
			"second_ticket": "record: {bucket: data, key: 'tkr.{key.0}.{key.1}', parts: [link, episode]}",
		})
		if err == nil || !strings.Contains(err.Error(), "first_ticket") || !strings.Contains(err.Error(), "second_ticket") || !strings.Contains(err.Error(), "tkr.") {
			t.Fatalf("load error = %v, want both type names and the tkr. location", err)
		}
	})

	t.Run("Prefix_not_allowed_for_the_data_bucket", func(t *testing.T) {
		for _, key := range []string{"tkx.{key}", "proc.{key}", "other.{key}", "member.{key}"} {
			err := load(t, map[string]string{"bad": "record: {bucket: data, key: '" + key + "'}"})
			if err == nil || !strings.Contains(err.Error(), "bad") || !strings.Contains(err.Error(), "disallowed prefix") {
				t.Errorf("record key %s: load error = %v, want the type name and disallowed prefix", key, err)
			}
		}
	})

	t.Run("Bucket_other_than_data", func(t *testing.T) {
		err := load(t, map[string]string{"bad": "record: {bucket: aegis_proc, key: 'link.{key}'}"})
		if err == nil || !strings.Contains(err.Error(), "record bucket must be data") {
			t.Fatalf("load error = %v, want record bucket must be data", err)
		}
	})

	t.Run("Template_grammar", func(t *testing.T) {
		for _, tc := range []struct{ record, reason string }{
			{"record: {bucket: data, key: 'tkr.{key.1}.{key.0}', parts: [link, episode]}", "template needs one {key}/{key_hash} or composite"},
			{"record: {bucket: data, key: 'tkr.{key.0}.{key.2}', parts: [link, episode]}", "template needs one {key}/{key_hash} or composite"},
			{"record: {bucket: data, key: 'tkr.{key.0}', parts: [link]}", "template needs one {key}/{key_hash} or composite"},
			{"record: {bucket: data, key: 'tkr.{key.0}.{key.1}.end', parts: [link, episode]}", "suffix after its last placeholder"},
			{"record: {bucket: data, key: 'tkr.{key.0}-{key.1}', parts: [link, episode]}", "composite placeholders must be {key.0}..{key.N} joined by dots"},
			{"record: {bucket: data, key: 'tkr.{key.0}.{key.1}', parts: [link]}", "composite key of 2 placeholders needs 2 named parts"},
		} {
			err := load(t, map[string]string{"bad": tc.record})
			if err == nil || !strings.Contains(err.Error(), "bad") || !strings.Contains(err.Error(), tc.reason) {
				t.Errorf("%s: load error = %v, want a rejection naming the type and %q", tc.record, err, tc.reason)
			}
		}
	})
}
