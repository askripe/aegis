package effectrt

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestD27SyntheticPublicationDeclaration covers the publishes member of D-27:
// aegis.in.youtrack.state is publishable only by a type that declares it, and
// the shipped ticket, command and reconcile definitions declare it without
// subscribing to the subject.
func TestD27SyntheticPublicationDeclaration(t *testing.T) {
	t.Run("type without publishes cannot publish the synthetic hook", func(t *testing.T) {
		r := newRig(t, rootYAML(`  start: '{"state":"working"}'
  signal: '{"state":"done","result":{},"publish":[{"subject":"aegis.in.youtrack.state","data":{"issue":"OPS-12"},"msg_id":"in:yts:1"}]}'`))
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: []byte(`{"ticket":"OPS-12"}`), MsgID: "m2", Seq: 2}); err != nil {
			t.Fatal(err)
		}
		record := currentRecord(t, r, "OPS-12")
		if record.Class != "transition_error" || len(r.publisher.bySubject("aegis.in.youtrack.state")) != 0 {
			t.Fatalf("undeclared synthetic publication was allowed: %#v", record)
		}
	})

	t.Run("declared publishes allows the synthetic publication", func(t *testing.T) {
		text := strings.Replace(rootYAML(`  start: '{"state":"working"}'
  signal: '{"state":"done","result":{},"publish":[{"subject":"aegis.in.youtrack.state","data":{"issue":"OPS-12"},"msg_id":"in:yts:1"}]}'`),
			"targets:", "publishes: [aegis.in.youtrack.state]\ntargets:", 1)
		r := newRig(t, text)
		startEvent(t, r.engine, "OPS-12", "m1", nil)
		if err := r.engine.Handle(context.Background(), Delivery{Subject: "aegis.ticket", Data: []byte(`{"ticket":"OPS-12"}`), MsgID: "m2", Seq: 2}); err != nil {
			t.Fatal(err)
		}
		publications := r.publisher.bySubject("aegis.in.youtrack.state")
		if len(publications) != 1 || publications[0].MsgID != "in:yts:1" {
			t.Fatalf("declared synthetic publication missing: %+v", publications)
		}
		if currentRecord(t, r, "OPS-12").Status != "completed" {
			t.Fatal("declared synthetic publication did not commit")
		}
	})

	t.Run("publishes load validation", func(t *testing.T) {
		for _, tc := range []struct {
			subject string
			valid   bool
		}{
			{"aegis.in.youtrack.state", true},
			{"aegis.ticket.repeat", true},
			{"aegis.cmd.youtrack.comment", false},
			{"aegis.res.enrich", false},
			{"aegis.wait.enrich", false},
			{"aegis.timer.enrich", false},
			{"aegis.dlq.proc.enrich", false},
			{"aegis.in.telegram.comment", false},
			{"aegis.in.youtrack.state.extra", false},
			{"aegis.>", false},
			{"aegis.", false},
			{"alerts.ticket", false},
		} {
			text := strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "targets:", "publishes: ["+tc.subject+"]\ntargets:", 1)
			_, err := ParseDefinition([]byte(text), "publishes.yaml")
			if tc.valid && err != nil {
				t.Errorf("valid publishes subject %q rejected: %v", tc.subject, err)
			}
			if !tc.valid && (err == nil || !strings.Contains(err.Error(), "publishes")) {
				t.Errorf("invalid publishes subject %q accepted: %v", tc.subject, err)
			}
		}
		text := strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "targets:", "publishes: [aegis.alert, aegis.alert]\ntargets:", 1)
		if _, err := ParseDefinition([]byte(text), "publishes.yaml"); err == nil || !strings.Contains(err.Error(), "duplicate") {
			t.Fatalf("duplicate publishes subject accepted: %v", err)
		}
	})

	t.Run("shipped publishers no longer subscribe the synthetic hook", func(t *testing.T) {
		for _, file := range []string{"ticket.yaml", "command.yaml", "reconcile.yaml"} {
			raw, err := os.ReadFile(filepath.Join("..", "..", "procedures", "processes", file))
			if err != nil {
				t.Fatalf("read %s: %v", file, err)
			}
			def, err := ParseDefinition(raw, file)
			if err != nil {
				t.Fatalf("parse %s: %v", file, err)
			}
			if len(def.Publishes) != 1 || def.Publishes[0] != "aegis.in.youtrack.state" {
				t.Fatalf("%s publishes = %v", file, def.Publishes)
			}
			for _, trigger := range append(append([]Trigger{}, def.Start...), def.Signals...) {
				if trigger.Subject == "aegis.in.youtrack.state" {
					t.Fatalf("%s still subscribes the synthetic hook subject", file)
				}
			}
			for _, subject := range ProcessConsumerConfig(def, 0).FilterSubjects {
				if subject == "aegis.in.youtrack.state" {
					t.Fatalf("consumer of %s still filters the synthetic hook subject", file)
				}
			}
		}
	})
}
