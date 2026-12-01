package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

// TestWFC2_SeedShadowCommand pins MIG-4's seed-shadow on the binary's command:
// runV2SeedShadow delegates to migrate.SeedShadow, so the seed is create-only
// with a counted result, an identical rerun is a no-op, an interrupted seed
// resumes with the missing keys, and divergent shadow work is refused instead
// of replaced.
func TestWFC2_SeedShadowCommand(t *testing.T) {
	server := testnats.Start(t)
	cfg := roleTestConfig(t, server.URL(), t.TempDir())
	cfg.Host.Mode = "shadow"
	// Test mechanics only: this command creates the production and the shadow
	// store set on one embedded server, and the server sizes JetStream storage
	// from the free disk of the host running the tests. On a nearly full disk
	// two full IF-14 capacity tables exceed the free space and a store create
	// fails with "bucket not found" (see
	// TestV2ShadowHostRunsThroughProductionComposition); the seed behaviour
	// under test does not depend on the reserved capacities, so both hosts
	// reserve 1 MiB per kind instead of the IF-14 defaults.
	shrinkReserved := func(value int64) int64 {
		if value < (1 << 20) {
			return value
		}
		return 1 << 20
	}
	for kind, value := range cfg.Host.MaxBytes {
		cfg.Host.MaxBytes[kind] = shrinkReserved(value)
	}

	// The stream and stores must exist before the check-only production open:
	// first the production set (normal mode), then the shadow set.
	normalCfg := cfg
	normalHost := *cfg.Host
	normalHost.Mode = "normal"
	normalCfg.Host = &normalHost
	bootstrap, err := openV2Host(context.Background(), normalCfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	bootstrap.Close()
	shadowBootstrap, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	shadowBootstrap.Close()
	productionConn, err := openV2Host(context.Background(), normalCfg, true, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer productionConn.Close()
	shadowConn, err := openV2Host(context.Background(), cfg, false, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer shadowConn.Close()

	seedValues := map[string]string{
		"link.h":            `{"state":"open","ticket":"DEMO-12","episode":"4711"}`,
		"member.h.4711.R.0": `{"link":"link.h","episode":"4711","record":"R","alert":0}`,
		"ticket.DEMO-12":     `{"link":"link.h"}`,
	}
	productionData := productionConn.Data()
	for key, value := range seedValues {
		if _, err := productionData.Create(context.Background(), key, []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	shadowData := shadowConn.Data()

	// First seed copies every key and reports the count.
	var output bytes.Buffer
	if err := runV2SeedShadow(context.Background(), cfg, &output, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatalf("first seed: %v", err)
	}
	var report struct {
		Copied int `json:"copied"`
	}
	if err := json.Unmarshal(output.Bytes(), &report); err != nil {
		t.Fatalf("seed report %q: %v", output.String(), err)
	}
	if report.Copied != len(seedValues) {
		t.Fatalf("seed copied = %d, want %d", report.Copied, len(seedValues))
	}
	for key, value := range seedValues {
		entry, err := shadowData.Get(context.Background(), key)
		if err != nil || string(entry.Value) != value {
			t.Fatalf("seeded %s = %s, %v; want %s", key, entry.Value, err, value)
		}
	}

	// An identical rerun is a no-op: zero copied, no changed revision.
	productionBefore := wfc2SeedSnapshot(t, productionData)
	shadowBefore := wfc2SeedSnapshot(t, shadowData)
	output.Reset()
	if err := runV2SeedShadow(context.Background(), cfg, &output, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatalf("identical rerun: %v", err)
	}
	if err := json.Unmarshal(output.Bytes(), &report); err != nil || report.Copied != 0 {
		t.Fatalf("identical rerun copied = %d (%q), want 0", report.Copied, output.String())
	}
	if after := wfc2SeedSnapshot(t, shadowData); after["link.h"].Revision != shadowBefore["link.h"].Revision {
		t.Fatalf("identical rerun rewrote a shadow revision: %d -> %d", shadowBefore["link.h"].Revision, after["link.h"].Revision)
	}

	// An interrupted seed resumes: the missing key is created, existing shadow
	// values are never replaced.
	member, err := shadowData.Get(context.Background(), "member.h.4711.R.0")
	if err != nil {
		t.Fatal(err)
	}
	if err := shadowData.Delete(context.Background(), member.Key, member.Revision); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if err := runV2SeedShadow(context.Background(), cfg, &output, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if err := json.Unmarshal(output.Bytes(), &report); err != nil || report.Copied != 1 {
		t.Fatalf("resume copied = %d (%q), want 1", report.Copied, output.String())
	}
	restored, err := shadowData.Get(context.Background(), "member.h.4711.R.0")
	if err != nil || string(restored.Value) != seedValues["member.h.4711.R.0"] {
		t.Fatalf("resumed member = %s, %v", restored.Value, err)
	}

	// Divergent shadow work is refused, and the failed rerun restores nothing.
	link, err := shadowData.Get(context.Background(), "link.h")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := shadowData.Update(context.Background(), link.Key, []byte(`{"state":"closed","episode":"4711"}`), link.Revision); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if err := runV2SeedShadow(context.Background(), cfg, &output, slog.New(slog.DiscardHandler)); err == nil {
		t.Fatal("divergent shadow work was accepted")
	} else if !strings.Contains(err.Error(), "differs at link.h") {
		t.Fatalf("divergent rerun error = %v, want the differing key named", err)
	}
	divergent, err := shadowData.Get(context.Background(), "link.h")
	if err != nil || !bytes.Contains(divergent.Value, []byte(`"closed"`)) {
		t.Fatalf("failed seed rewrote the divergent value: %s, %v", divergent.Value, err)
	}
	if after := wfc2SeedSnapshot(t, productionData); len(after) != len(productionBefore) {
		t.Fatalf("seed-shadow changed the production key count: %d -> %d", len(productionBefore), len(after))
	}
}

// wfc2SeedSnapshot reads every data key with its revision for the seed tests.
func wfc2SeedSnapshot(t *testing.T, data store.Store) map[string]store.Entry {
	t.Helper()
	entries, err := store.List(context.Background(), data, "")
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]store.Entry{}
	for _, entry := range entries {
		out[entry.Key] = entry
	}
	return out
}
