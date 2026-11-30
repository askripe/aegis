package effectrt

import (
	"encoding/json"
	"testing"
)

// TestHST4RecordDefinitionRevisions verifies the creating and last-committing
// definition revisions remain distinct during a rolling definition update.
// E-16 / amendment P-2: the process record stores def_rev as the object
// {created, committed}, not as a string plus created_def_rev.
func TestHST4RecordDefinitionRevisions(t *testing.T) {
	r := newRig(t, rootYAML(`  start: '{"state":"working","data":{"n":1}}'
  signal: '{"state":"working","data":{"n":2}}'`))
	r.def.DefinitionRev = "revision-one"
	startEvent(t, r.engine, "SRE-12", "start-revision-one", nil)
	first := currentRecord(t, r, "SRE-12")
	if first.DefRev.Committed != "revision-one" || first.DefRev.Created != "revision-one" {
		t.Fatalf("creating revisions = def_rev %+v", first.DefRev)
	}

	r.def.DefinitionRev = "revision-two"
	if err := signalEvent(r.engine, "aegis.ticket", "SRE-12", "signal-revision-two", 2); err != nil {
		t.Fatal(err)
	}
	second := currentRecord(t, r, "SRE-12")
	if second.DefRev.Committed != "revision-two" || second.DefRev.Created != "revision-one" {
		t.Fatalf("rolling revisions = def_rev %+v", second.DefRev)
	}

	// The stored JSON carries the object form and no created_def_rev member.
	encoded, err := json.Marshal(second)
	if err != nil {
		t.Fatal(err)
	}
	var stored map[string]any
	if err := json.Unmarshal(encoded, &stored); err != nil {
		t.Fatal(err)
	}
	defRev, ok := stored["def_rev"].(map[string]any)
	if !ok {
		t.Fatalf("stored def_rev is not an object: %v", stored["def_rev"])
	}
	if defRev["created"] != "revision-one" || defRev["committed"] != "revision-two" {
		t.Fatalf("stored def_rev = %v", defRev)
	}
	if _, exists := stored["created_def_rev"]; exists {
		t.Fatalf("stored record still carries created_def_rev")
	}
}

// TestHST4DefRevLegacyStringReadsAsCommitted pins the migration of E-16: a
// record written before the object form carried a plain def_rev string; it
// reads back as committed with an empty created, and the first v2 commit fills
// created (amendment P-2).
func TestHST4DefRevLegacyStringReadsAsCommitted(t *testing.T) {
	legacy := []byte(`{"type":"ticket","pid":"ticket:x","key":"x","status":"running","state":"working",` +
		`"data":{"n":1},"start_at":"2026-01-01T00:00:00Z","def_rev":"revision-old"}`)
	var record Record
	if err := json.Unmarshal(legacy, &record); err != nil {
		t.Fatal(err)
	}
	if record.DefRev.Created != "" || record.DefRev.Committed != "revision-old" {
		t.Fatalf("legacy def_rev read = %+v", record.DefRev)
	}

	// The removed top-level created_def_rev member of the temporary form of
	// F-17 has no meaning since E-16: it is an unknown member, kept verbatim
	// as a foreign member (EFR-5), and def_rev.created stays empty.
	intermediate := []byte(`{"type":"ticket","pid":"ticket:x","key":"x","status":"running","state":"working",` +
		`"data":{"n":1},"start_at":"2026-01-01T00:00:00Z","def_rev":"revision-two","created_def_rev":"revision-one"}`)
	var withStale Record
	if err := json.Unmarshal(intermediate, &withStale); err != nil {
		t.Fatal(err)
	}
	if withStale.DefRev.Created != "" || withStale.DefRev.Committed != "revision-two" {
		t.Fatalf("def_rev read with created_def_rev = %+v", withStale.DefRev)
	}
	if got := string(withStale.Foreign["created_def_rev"]); got != `"revision-one"` {
		t.Fatalf("created_def_rev foreign member = %q, want %q", got, `"revision-one"`)
	}
	reencoded, err := json.Marshal(withStale)
	if err != nil {
		t.Fatal(err)
	}
	var reStored map[string]any
	if err := json.Unmarshal(reencoded, &reStored); err != nil {
		t.Fatal(err)
	}
	if reStored["created_def_rev"] != "revision-one" {
		t.Fatalf("re-encoded created_def_rev = %v", reStored["created_def_rev"])
	}
	reDefRev, ok := reStored["def_rev"].(map[string]any)
	if !ok || len(reDefRev) != 1 || reDefRev["committed"] != "revision-two" {
		t.Fatalf("re-encoded def_rev = %v, want {committed: revision-two}", reStored["def_rev"])
	}

	// The legacy read then commits under a new revision: created is filled.
	r := newRig(t, rootYAML(`  start: '{"state":"working","data":{"n":1}}'
  signal: '{"state":"working","data":{"n":2}}'`))
	r.def.DefinitionRev = "revision-new"
	pid := ProcessID(r.def.Name, "x")
	location, err := r.engine.locationFor("x", pid)
	if err != nil {
		t.Fatal(err)
	}
	runLegacy := []byte(`{"type":"` + r.def.Name + `","pid":"` + pid + `","key":"x","status":"running",` +
		`"state":"working","data":{"n":1,"ticket":"x"},"start_at":"2026-01-01T00:00:00Z","def_rev":"revision-old"}`)
	if _, err := r.proc.Create(t.Context(), location.key, runLegacy); err != nil {
		t.Fatal(err)
	}
	if err := signalEvent(r.engine, "aegis.ticket", "x", "signal-after-legacy", 2); err != nil {
		t.Fatal(err)
	}
	after := currentRecord(t, r, "x")
	if after.DefRev.Created != "revision-new" || after.DefRev.Committed != "revision-new" {
		t.Fatalf("post-commit def_rev = %+v", after.DefRev)
	}
	if after.Transitions < 1 {
		t.Fatalf("legacy record was not transitioned: %+v", after)
	}
}
