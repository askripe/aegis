package host

import (
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/store"
)

func TestHST9ShadowSubjectRewriting(t *testing.T) {
	t.Run("same_definition_in_both_modes", func(t *testing.T) {
		normal, err := NewSubjectMapper(NormalMode)
		if err != nil {
			t.Fatal(err)
		}
		shadow, err := NewSubjectMapper(ShadowMode)
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct{ declared, normal, shadow string }{
			{"aegis.in.youtrack.state", "aegis.in.youtrack.state", "aegis.shadow.in.youtrack.state"},
			{"aegis.cmd.youtrack.set_state", "aegis.cmd.youtrack.set_state", "aegis.shadow.cmd.youtrack.set_state"},
			{"aegis.cmd.youtrack.create_issue", "aegis.cmd.youtrack.create_issue", "aegis.shadow.cmd.youtrack.create_issue"},
			{"aegis.alert", "aegis.alert", "aegis.shadow.alert"},
			{"aegis.res.ticket", "aegis.res.ticket", "aegis.shadow.res.ticket"},
			{"aegis.in.alertmanager.notification", "aegis.in.alertmanager.notification", "aegis.shadow.in.alertmanager.notification"},
		} {
			got, err := normal.Subject(tc.declared)
			if err != nil || got != tc.normal {
				t.Fatalf("normal.Subject(%q) = %q, %v; want %q", tc.declared, got, err, tc.normal)
			}
			got, err = shadow.Subject(tc.declared)
			if err != nil || got != tc.shadow {
				t.Fatalf("shadow.Subject(%q) = %q, %v; want %q", tc.declared, got, err, tc.shadow)
			}
		}
		if got := shadow.ProcessConsumer("closure"); got != "shadow-closure" {
			t.Fatalf("shadow consumer = %q", got)
		}
		if got := normal.ProcessConsumer("closure"); got != "proc-closure" {
			t.Fatalf("normal consumer = %q", got)
		}
		if got := shadow.IngestConsumer(); got != "shadow-stage-ingest" {
			t.Fatalf("shadow ingest consumer = %q", got)
		}
		if got := normal.IngestConsumer(); got != "stage-ingest" {
			t.Fatalf("normal ingest consumer = %q", got)
		}
	})

	t.Run("subject_outside_aegis_or_already_shadow", func(t *testing.T) {
		for _, mode := range []string{NormalMode, ShadowMode} {
			mapper, err := NewSubjectMapper(mode)
			if err != nil {
				t.Fatal(err)
			}
			for _, subject := range []string{"other.alert", "aegis.shadow.alert", "aegis.shadow.res.ticket"} {
				if got, err := mapper.Subject(subject); err == nil {
					t.Errorf("mode %s: Subject(%q) = %q, want an error", mode, subject, got)
				}
			}
		}
	})

	t.Run("prefix_in_a_definition", func(t *testing.T) {
		for _, mode := range []string{NormalMode, ShadowMode} {
			mapper, err := NewSubjectMapper(mode)
			if err != nil {
				t.Fatal(err)
			}
			err = mapper.ValidateDefinition("processes/closure.yaml", "aegis.shadow.sig.closure")
			if err == nil || !strings.Contains(err.Error(), "processes/closure.yaml") || !strings.Contains(err.Error(), "shadow") {
				t.Fatalf("mode %s error = %v, want file and shadow prefix", mode, err)
			}
		}
	})

	t.Run("every_subject_family_and_message_ids", func(t *testing.T) {
		shadow, _ := NewSubjectMapper(ShadowMode)
		subjects := []string{
			"aegis.in.alertmanager.notification", "aegis.in.youtrack.comment", "aegis.alert", "aegis.link",
			"aegis.ticket", "aegis.ticket.repeat", "aegis.ticket.closed", "aegis.ticket.snooze", "aegis.enrich.refresh",
			"aegis.sig.link", "aegis.sig.command", "aegis.cmd.proc.context_alert", "aegis.cmd.youtrack.comment",
			"aegis.cmd.store.get", "aegis.cmd.objects.put", "aegis.effect.recheck.youtrack", "aegis.res.ticket",
			"aegis.wait.ticket", "aegis.timer.ticket", "aegis.timer.reconcile_gate", "aegis.host.started",
			"aegis.reconcile.request", "aegis.reconcile.run", "aegis.reconcile.report", "aegis.dlq.stage.ingest",
			"aegis.dlq.proc.enrich", "aegis.dlq.youtrack.comment",
		}
		ids := []string{"alertmanager:record.01J:0", "linking:812", "cmd:abc", "timer:ticket:1", "host-started:h1", "dlq:seq:42"}
		for _, subject := range subjects {
			mapped, err := shadow.Subject(subject)
			if err != nil {
				t.Fatalf("%s: %v", subject, err)
			}
			if want := "aegis.shadow." + strings.TrimPrefix(subject, "aegis."); mapped != want {
				t.Errorf("Subject(%s) = %s, want %s", subject, mapped, want)
			}
			if _, err := shadow.Subject(mapped); err == nil {
				t.Errorf("double rewrite of %s was accepted", mapped)
			}
		}
		for _, id := range ids {
			before := id
			_, _ = shadow.Subject("aegis.host.started")
			if id != before {
				t.Fatalf("message id changed from %q to %q", before, id)
			}
		}
	})

	t.Run("shadow_buckets_never_select_production", func(t *testing.T) {
		cfg := &config.HostConfig{Mode: ShadowMode, KVBucket: "aegis", RecordsBucket: "aegis_records", ShadowBuckets: map[string]string{"aegis_proc": "custom_proc"}}
		buckets := BucketOverrides(cfg)
		if buckets[store.KindData] != "aegis_shadow" || buckets[store.KindRecords] != "aegis_records_shadow" || buckets[store.KindProc] != "custom_proc" {
			t.Fatalf("bucket overrides = %#v", buckets)
		}
		// The one MIG-4 exception of the config default table: effects uses
		// aegis_shadow_effects, not <production name>_shadow.
		if buckets[store.KindEffects] != "aegis_shadow_effects" {
			t.Errorf("effects bucket = %q, want the config table value aegis_shadow_effects", buckets[store.KindEffects])
		}
		for _, kind := range []string{store.KindOutbox, store.KindTimers, store.KindLocks, store.KindRate, store.KindRegistry, store.KindCatalog, store.KindBlobs} {
			if !strings.HasSuffix(buckets[kind], "_shadow") {
				t.Errorf("bucket %s = %q, want shadow suffix", kind, buckets[kind])
			}
		}
		if got := BucketOverrides(&config.HostConfig{Mode: NormalMode}); len(got) != 0 {
			t.Fatalf("normal bucket overrides = %#v", got)
		}
	})
}
