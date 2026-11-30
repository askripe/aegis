package main

import (
	"testing"

	"github.com/askripe/aegis/internal/host"
)

// TestIngressAndHostNameTheSameStageConsumer pins F-151: ingress and host
// derive the stage consumer from one SubjectMapper in normal and shadow mode.
func TestIngressAndHostNameTheSameStageConsumer(t *testing.T) {
	for prefix, mode := range map[string]string{"aegis.": host.NormalMode, "aegis.shadow.": host.ShadowMode} {
		got, err := ingressStageConsumer(prefix)
		if err != nil {
			t.Fatal(err)
		}
		mapper, err := host.NewSubjectMapper(mode)
		if err != nil {
			t.Fatal(err)
		}
		if got != mapper.IngestConsumer() {
			t.Fatalf("prefix %s: ingress names %q, host names %q", prefix, got, mapper.IngestConsumer())
		}
	}
	if got, _ := ingressStageConsumer("aegis.shadow."); got != "shadow-stage-ingest" {
		t.Fatalf("shadow stage consumer = %q", got)
	}
	if got, _ := ingressStageConsumer("aegis."); got != "stage-ingest" {
		t.Fatalf("normal stage consumer = %q", got)
	}
}
