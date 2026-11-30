package effectrt

import (
	"strings"
	"testing"
)

// TestE8CompositeRecordGrammarLoad covers the generalized E-8 template grammar
// (F-117) with its mandatory named parts (F-118) and the k-part process-key
// resolution of F-119.
func TestE8CompositeRecordGrammarLoad(t *testing.T) {
	recordYAML := func(record string) string {
		return strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "max_slots: 8", record+"\nmax_slots: 8", 1)
	}
	t.Run("three-part composite round trip", func(t *testing.T) {
		def, err := ParseDefinition([]byte(recordYAML(
			"record: {bucket: data, key: 'tkr.{key.0}.{key.1}.{key.2}', parts: [link, episode, retry]}")), "record.yaml")
		if err != nil {
			t.Fatal(err)
		}
		if len(def.Record.Parts) != 3 || def.Record.Parts[0] != "link" {
			t.Fatalf("parts = %v", def.Record.Parts)
		}
		key, err := RecordKey(def.Record, "H:4868:9")
		if err != nil || key != "tkr.H.4868.9" {
			t.Fatalf("expanded %q, %v", key, err)
		}
		processKey, err := processKeyFromRecordLocation(def.Record, key)
		if err != nil || processKey != "H:4868:9" {
			t.Fatalf("resolved %q, %v", processKey, err)
		}
		if _, err := RecordKey(def.Record, "H:4868"); err == nil {
			t.Fatal("two-part key accepted for a three-part template")
		}
		if _, err := processKeyFromRecordLocation(def.Record, "tkr.H.4868"); err == nil {
			t.Fatal("two-part record key accepted for a three-part template")
		}
	})
	t.Run("composite under another allowed prefix", func(t *testing.T) {
		def, err := ParseDefinition([]byte(recordYAML(
			"record: {bucket: data, key: 'link.{key.0}.{key.1}', parts: [hash, episode]}")), "record.yaml")
		if err != nil {
			t.Fatal(err)
		}
		key, err := RecordKey(def.Record, "H:4868")
		if err != nil || key != "link.H.4868" {
			t.Fatalf("expanded %q, %v", key, err)
		}
	})
	t.Run("composite without parts is a load error", func(t *testing.T) {
		for _, record := range []string{
			"record: {bucket: data, key: 'tkr.{key.0}.{key.1}'}",
			"record: {bucket: data, key: 'tkr.{key.0}.{key.1}', parts: []}",
			"record: {bucket: data, key: 'tkr.{key.0}.{key.1}', parts: [link]}",
			"record: {bucket: data, key: 'tkr.{key.0}.{key.1}', parts: [link, link]}",
		} {
			if _, err := ParseDefinition([]byte(recordYAML(record)), "record.yaml"); err == nil || !strings.Contains(err.Error(), "part") {
				t.Errorf("accepted %q: %v", record, err)
			}
		}
	})
	t.Run("single placeholder keeps its shape", func(t *testing.T) {
		def, err := ParseDefinition([]byte(recordYAML("record: {bucket: data, key: 'link.{key}'}")), "record.yaml")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := RecordKey(def.Record, "H:4868"); err != nil {
			t.Fatal(err)
		}
		for _, record := range []string{
			"record: {bucket: data, key: 'link.{key}', parts: [link]}",
			"record: {bucket: data, key: 'tkr.{key.1}.{key.0}', parts: [link, episode]}",
			"record: {bucket: data, key: 'tkr.{key.0}.{key.2}', parts: [link, episode]}",
			"record: {bucket: data, key: 'tkr.{key.0}.{key.1}.end', parts: [link, episode]}",
			"record: {bucket: data, key: 'tkr.{key.0}x{key.1}', parts: [link, episode]}",
			"record: {bucket: data, key: 'tkr.{key.0}.{Key.1}', parts: [link, episode]}",
		} {
			if _, err := ParseDefinition([]byte(recordYAML(record)), "record.yaml"); err == nil {
				t.Errorf("accepted %q", record)
			}
		}
	})
}

// TestCMD13EntrySubjectClosure covers the closed entry-subject set a domain
// module registers (F-115): a start or signal subject outside the set fails
// the load, and an unregistered type keeps the generic subject grammar.
func TestCMD13EntrySubjectClosure(t *testing.T) {
	RegisterEntrySubjects("closure_test", []string{"aegis.ticket", "aegis.ticket.repeat", "aegis.ticket.closed", "aegis.sig.closure_test"})
	t.Cleanup(func() { RegisterEntrySubjects("closure_test", nil) })
	defYAML := func(subject string) string {
		return strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"),
			"name: enrich", "name: closure_test", 1)
	}
	outside := strings.Replace(defYAML(""), "start: [{subject: aegis.ticket, key: 'data.ticket'}]",
		"start: [{subject: aegis.in.telegram.comment, key: 'data.ticket'}]", 1)
	if _, err := ParseDefinition([]byte(outside), "closure_test.yaml"); err == nil || !strings.Contains(err.Error(), "aegis.in.telegram.comment") {
		t.Fatalf("telegram start subject accepted: %v", err)
	}
	signalOutside := strings.Replace(defYAML(""), "  - {subject: aegis.ticket.repeat, key: 'data.ticket'}",
		"  - {subject: aegis.sig.other, key: 'data.ticket'}", 1)
	if _, err := ParseDefinition([]byte(signalOutside), "closure_test.yaml"); err == nil || !strings.Contains(err.Error(), "aegis.sig.other") {
		t.Fatalf("unlisted signal subject accepted: %v", err)
	}
	if _, err := ParseDefinition([]byte(defYAML("")), "closure_test.yaml"); err != nil {
		t.Fatalf("listed subjects rejected: %v", err)
	}
	// A type without a registration keeps the generic grammar.
	unrestricted := strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"),
		"start: [{subject: aegis.ticket, key: 'data.ticket'}]",
		"start: [{subject: aegis.in.telegram.comment, key: 'data.ticket'}]", 1)
	if _, err := ParseDefinition([]byte(unrestricted), "free.yaml"); err != nil {
		t.Fatalf("unregistered type rejected: %v", err)
	}
}
