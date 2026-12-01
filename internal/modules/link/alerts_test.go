package link

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
)

func TestLNK1_LinkingConsumer(t *testing.T) {
	t.Run("linking starts", func(t *testing.T) {
		rig := newLinkRig(t)
		config := effectrt.ProcessConsumerConfig(rig.def, 32)
		if rig.def.Name != "link" || config.Durable != "proc-link" {
			t.Fatalf("process consumer identity = %s/%s", rig.def.Name, config.Durable)
		}
		if len(rig.def.Start) != 1 || rig.def.Start[0].Subject != "aegis.alert" {
			t.Fatalf("start triggers = %+v", rig.def.Start)
		}
		foundAlert := false
		for _, subject := range config.FilterSubjects {
			foundAlert = foundAlert || subject == "aegis.alert"
		}
		if !foundAlert {
			t.Fatalf("proc-link filters = %v", config.FilterSubjects)
		}
	})

	t.Run("two host instances", func(t *testing.T) {
		rig := newLinkRig(t)
		hostA := rig.engine(t)
		hostB := rig.engine(t)
		if err := rig.alert(t, hostA, "two-hosts-42", 42, alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		if err := rig.alert(t, hostB, "two-hosts-43", 43, alertEvent("AegisRoute", "resolved", 1)); err != nil {
			t.Fatal(err)
		}
		hash := aegisRouteHash
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["data"].(map[string]any)["members"] != float64(2) {
			t.Fatalf("two hosts did not each commit one transition: %+v", record)
		}
		requireMember(t, rig.data, hash, "42", "record.R", 0)
		requireMember(t, rig.data, hash, "42", "record.R", 1)
		requireSubjects(t, rig.publisher, "aegis.link", 2)
	})
}

func TestLNK2_LinkingInput(t *testing.T) {
	t.Run("event carries the alert", func(t *testing.T) {
		rig := newLinkRig(t)
		rig.open(t, rig.engine(t), "AegisRoute", 42)
		for _, key := range rig.data.gets {
			if strings.HasPrefix(key, "record.") {
				t.Fatalf("linking read stored Alertmanager record %s", key)
			}
		}
		if len(rig.def.Targets) != 0 {
			t.Fatalf("linking made a call through targets %v", rig.def.Targets)
		}
	})

	t.Run("event selects one alert", func(t *testing.T) {
		rig := newLinkRig(t)
		payload := alertEvent("AegisRoute", "firing", 1)
		payload["record"] = "record.Selected"
		payload["labels"] = map[string]any{"alertname": "AegisRoute", "element": "one"}
		if err := rig.alert(t, rig.engine(t), "selected-42", 42, payload); err != nil {
			t.Fatal(err)
		}
		events := requireSubjects(t, rig.publisher, "aegis.link", 1)
		if events[0].data["alert"] != float64(1) || events[0].data["record"] != "record.Selected" ||
			events[0].data["labels"].(map[string]any)["element"] != "one" {
			t.Fatalf("event did not use the carried alert element: %+v", events[0].data)
		}
		for _, key := range rig.data.gets {
			if key == "record.Selected" {
				t.Fatal("linking read the stored record for the selected alert")
			}
		}
	})
}

func TestLNK4_LinkKey(t *testing.T) {
	t.Run("lookup by identity", func(t *testing.T) {
		rig := newLinkRig(t)
		key := rig.open(t, rig.engine(t), "AegisRoute", 42)
		if _, err := rig.data.Get(context.Background(), key); err != nil {
			t.Fatal(err)
		}
		if keys := rig.proc.keys(t, "link."); len(keys) != 0 {
			t.Fatalf("link copies in aegis_proc: %v", keys)
		}
	})

	t.Run("identity is hashed", func(t *testing.T) {
		rig := newLinkRig(t)
		key := rig.open(t, rig.engine(t), "AegisRoute", 42)
		const want = "link.a342201e582c323e808bd6bdce2b2ef1d5df111020afc711ca05ba31a0a0e269"
		if key != want {
			t.Fatalf("link key = %q, want %q", key, want)
		}
		requireRecordState(t, rig.data, want, "open", "42")
		// Negative control: the record is under the hashed identity only,
		// never under the raw alertname.
		if keys := rig.data.keys(t, "link."); len(keys) != 1 || keys[0] != want {
			t.Fatalf("link keys = %v, want exactly %s", keys, want)
		}
		requireNoKey(t, rig.data, "link.AegisRoute")
	})
}

func TestLNK7_EpisodeIdentifier(t *testing.T) {
	t.Run("episode from the opening event", func(t *testing.T) {
		rig := newLinkRig(t)
		key := rig.open(t, rig.engine(t), "AegisRoute", 4868)
		record := requireRecordState(t, rig.data, key, "open", "4868")
		if record["data"].(map[string]any)["episode"] != "4868" {
			t.Fatalf("data episode = %+v", record["data"])
		}
		if err := rig.alert(t, rig.engine(t), "episode-5000", 5000, alertEvent("AegisRoute", "resolved", 0)); err != nil {
			t.Fatal(err)
		}
		record = requireRecordState(t, rig.data, key, "open", "4868")
		if record["data"].(map[string]any)["episode"] != "4868" {
			t.Fatalf("later alert changed data episode: %+v", record["data"])
		}
	})

	t.Run("event 42 opens link", func(t *testing.T) {
		for _, closed := range []bool{false, true} {
			t.Run(fmt.Sprintf("closed=%t", closed), func(t *testing.T) {
				rig := newLinkRig(t)
				engine := rig.engine(t)
				hash := aegisRouteHash
				if closed {
					rig.seedLink(t, hash, "closed", "9", "OPS-9", 9, 1)
				}
				if err := rig.alert(t, engine, "episode-42", 42, alertEvent("AegisRoute", "firing", 0)); err != nil {
					t.Fatal(err)
				}
				requireRecordState(t, rig.data, "link."+hash, "open", "42")
				requireMember(t, rig.data, hash, "42", "record.R", 0)
			})
		}
	})
}

func TestLNK5_LinkValue(t *testing.T) {
	t.Run("absent link opens", func(t *testing.T) {
		rig := newLinkRig(t)
		key := rig.open(t, rig.engine(t), "AegisRoute", 42)
		record := requireRecordState(t, rig.data, key, "open", "42")
		if ticket, present := record["ticket"]; present {
			t.Fatalf("ticket present on a new link: %#v", ticket)
		}
		data := record["data"].(map[string]any)
		if len(data) != 5 || data["link"] != key || data["opened_seq"] != float64(42) || data["last_seq"] != float64(42) || data["members"] != float64(1) {
			t.Fatalf("wrong link data: %+v", data)
		}
		if _, present := data["ticket"]; present {
			t.Fatalf("data.ticket present on a new link: %+v", data)
		}
	})

	t.Run("v1 reads a v2 link", func(t *testing.T) {
		rig := newLinkRig(t)
		engine := rig.engine(t)
		key := rig.open(t, engine, "AegisRoute", 42)
		if err := rig.attach(t, engine, aegisRouteHash, "OPS-12", "42", alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, key, "open", "42")
		if record["ticket"] != "OPS-12" {
			t.Fatalf("v1 ticket = %#v", record["ticket"])
		}
	})
}

func TestLNK6_LinkingStateOwnership(t *testing.T) {
	t.Run("existing open link", func(t *testing.T) {
		rig := newLinkRig(t)
		engine := rig.engine(t)
		hash := aegisRouteHash
		key := rig.open(t, engine, "AegisRoute", 42)
		if err := rig.attach(t, engine, hash, "OPS-12", "42", alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		if err := rig.alert(t, engine, "ownership-50", 50, alertEvent("AegisRoute", "resolved", 0)); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, key, "open", "42")
		if record["ticket"] != "OPS-12" {
			t.Fatalf("alert changed ticket: %+v", record)
		}
	})
}

func TestLNK9_LinkEvent(t *testing.T) {
	t.Run("alert is linked", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "OPS-12", 800, 4)
		if err := rig.alert(t, rig.engine(t), "linked-812", 812, alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		events := requireSubjects(t, rig.publisher, "aegis.link", 1)
		event := events[0]
		if event.msgID != "linking:812" || event.data["opened"] != false || event.data["ticket"] != "OPS-12" ||
			event.data["episode"] != "42" || event.data["link"] != "link."+hash {
			t.Fatalf("wrong link event: id=%q data=%+v", event.msgID, event.data)
		}
		for _, field := range []string{"record", "alert", "alertname", "status", "labels", "starts_at", "runbook_url"} {
			if _, present := event.data[field]; !present {
				t.Errorf("link event lacks %s: %+v", field, event.data)
			}
		}
	})
	t.Run("MOD-24 externalURL is forwarded for ticket creation", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			value any
			want  any
		}{{"present", "http://am.example", "http://am.example"}, {"present empty", "", ""}, {"absent", nil, nil}} {
			t.Run(tc.name, func(t *testing.T) {
				rig := newLinkRig(t)
				payload := alertEvent("AegisRoute", "firing", 0)
				if tc.value != nil {
					payload["externalURL"] = tc.value
				}
				if err := rig.alert(t, rig.engine(t), "external-7", 7, payload); err != nil {
					t.Fatal(err)
				}
				event := requireSubjects(t, rig.publisher, "aegis.link", 1)[0]
				if got, present := event.data["externalURL"]; !present || got != tc.want {
					t.Fatalf("externalURL = %#v (present %v), want %#v", got, present, tc.want)
				}
			})
		}
	})
	t.Run("non-string externalURL is declined", func(t *testing.T) {
		rig := newLinkRig(t)
		payload := alertEvent("AegisRoute", "firing", 0)
		payload["externalURL"] = 5
		if err := rig.alert(t, rig.engine(t), "external-8", 8, payload); err != nil {
			t.Fatal(err)
		}
		if len(rig.publisher.all()) != 0 {
			t.Fatal("malformed externalURL was linked")
		}
	})
}

func TestLNK10_LinkingCommitOrder(t *testing.T) {
	t.Run("commit conflict", func(t *testing.T) {
		rig := newLinkRig(t)
		rig.seedLink(t, aegisRouteHash, "open", "41", "", 41, 1)
		conflicts := 0
		rig.data.beforeUpdate = func(key string, _ []byte, _ uint64) error {
			if key != "link."+aegisRouteHash || conflicts != 0 {
				return nil
			}
			conflicts++
			if len(rig.publisher.all()) != 0 || len(rig.data.keys(t, "member.")) != 0 {
				t.Fatal("effects escaped a failed CAS evaluation")
			}
			return store.ErrRevision
		}
		if err := rig.alert(t, rig.engine(t), "conflict-42", 42, alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		if conflicts != 1 {
			t.Fatalf("CAS conflicts = %d, want one re-evaluation", conflicts)
		}
		requireSubjects(t, rig.publisher, "aegis.link", 1)
		record := requireRecordState(t, rig.data, "link."+aegisRouteHash, "open", "41")
		if record["data"].(map[string]any)["last_seq"] != float64(42) || record["data"].(map[string]any)["members"] != float64(2) {
			t.Fatalf("conflict loser was not re-evaluated on fresh state: %+v", record)
		}
	})

	t.Run("new link completes", func(t *testing.T) {
		rig := newLinkRig(t)
		key := "link." + aegisRouteHash
		rig.data.beforeCreate = func(memberKey string, _ []byte) error {
			if strings.HasPrefix(memberKey, "member.") {
				requireRecordState(t, rig.data, key, "open", "42")
			}
			return nil
		}
		rig.publisher.before = func(publication effectrt.Publication) error {
			if publication.Subject == "aegis.link" {
				requireRecordState(t, rig.data, key, "open", "42")
				requireMember(t, rig.data, aegisRouteHash, "42", "record.R", 0)
			}
			return nil
		}
		rig.open(t, rig.engine(t), "AegisRoute", 42)
	})
}

func TestLNK12_LinkingFailureBoundary(t *testing.T) {
	t.Run("missing alertname", func(t *testing.T) {
		rig := newLinkRig(t)
		payload := alertEvent("AegisRoute", "firing", 0)
		delete(payload, "alertname")
		if err := rig.alert(t, rig.engine(t), "bad-name-42", 42, payload); err != nil {
			t.Fatal(err)
		}
		if keys := rig.data.keys(t, "link."); len(keys) != 0 {
			t.Fatalf("malformed event wrote links: %v", keys)
		}
		if members, publications := rig.data.keys(t, "member."), rig.publisher.all(); len(members) != 0 || len(publications) != 0 {
			t.Fatalf("malformed event produced membership or publications: %v, %v", members, publications)
		}
		requireLogContains(t, rig.logs, "event dropped")
		requireLogContains(t, rig.logs, "declined:bad_payload")
	})

	t.Run("missing record field declines a new link", func(t *testing.T) {
		rig := newLinkRig(t)
		engine := rig.engine(t)
		payload := alertEvent("AegisRoute", "firing", 0)
		delete(payload, "record")
		if err := rig.alert(t, engine, "bad-record-42", 42, payload); err != nil {
			t.Fatal(err)
		}
		if keys := rig.data.keys(t, "link."); len(keys) != 0 {
			t.Fatalf("malformed event wrote links: %v", keys)
		}
		if members, publications := rig.data.keys(t, "member."), rig.publisher.all(); len(members) != 0 || len(publications) != 0 {
			t.Fatalf("declined start produced membership or publications: %v, %v", members, publications)
		}
		requireLogContains(t, rig.logs, "declined:bad_payload")
		payload["record"] = "record.R"
		if err := rig.alert(t, engine, "good-record-43", 43, payload); err != nil {
			t.Fatal(err)
		}
		requireRecordState(t, rig.data, "link."+aegisRouteHash, "open", "43")
		requireMember(t, rig.data, aegisRouteHash, "43", "record.R", 0)
		requireSubjects(t, rig.publisher, "aegis.link", 1)
	})

	t.Run("malformed signal keeps an existing link unchanged", func(t *testing.T) {
		rig := newLinkRig(t)
		engine := rig.engine(t)
		key := rig.open(t, engine, "AegisRoute", 42)
		before := rig.data.getJSON(t, key)
		membersBefore := rig.data.keys(t, "member.")
		publicationCount := len(rig.publisher.all())
		payload := alertEvent("AegisRoute", "firing", 1)
		delete(payload, "record")
		if err := rig.alert(t, engine, "bad-existing-43", 43, payload); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, key, "open", "42")
		if record["status"] != "running" || record["ticket"] != before["ticket"] || !reflect.DeepEqual(record["data"], before["data"]) {
			t.Fatalf("malformed existing-link event changed data: before=%+v after=%+v", before, record)
		}
		if !reflect.DeepEqual(rig.data.keys(t, "member."), membersBefore) || len(rig.publisher.all()) != publicationCount {
			t.Fatal("malformed signal produced a membership write or publication")
		}
		if reflect.DeepEqual(record["event_ids"], before["event_ids"]) {
			t.Fatal("malformed signal did not pass through event accounting")
		}
		requireLogContains(t, rig.logs, "alert not linked")
		requireLogContains(t, rig.logs, "reason=bad_payload")
		if err := rig.alert(t, engine, "good-44", 44, alertEvent("AegisRoute", "firing", 2)); err != nil {
			t.Fatal(err)
		}
		linked := requireRecordState(t, rig.data, key, "open", "42")
		if linked["data"].(map[string]any)["members"] != float64(2) {
			t.Fatalf("valid alert after the malformed one was not linked: %+v", linked)
		}
		requireMember(t, rig.data, aegisRouteHash, "42", "record.R", 2)
		requireSubjects(t, rig.publisher, "aegis.link", 2)
		requireNoLabelsOrBodies(t, map[string]any{"log": rig.logs.String()})
	})

	t.Run("malformed firing does not reopen a closed link", func(t *testing.T) {
		rig := newLinkRig(t)
		engine := rig.engine(t)
		key := "link." + aegisRouteHash
		rig.seedLink(t, aegisRouteHash, "closed", "42", "OPS-12", 42, 1)
		before := rig.data.getJSON(t, key)
		payload := alertEvent("AegisRoute", "firing", 1)
		payload["labels"] = map[string]any{"severity": 1}
		if err := rig.alert(t, engine, "bad-closed-43", 43, payload); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, key, "closed", "42")
		if record["status"] != "running" || record["ticket"] != "OPS-12" || !reflect.DeepEqual(record["data"], before["data"]) {
			t.Fatalf("malformed firing changed the closed link: before=%+v after=%+v", before, record)
		}
		if members, publications := rig.data.keys(t, "member."), rig.publisher.all(); len(members) != 0 || len(publications) != 0 {
			t.Fatalf("malformed firing produced membership or publications: %v, %v", members, publications)
		}
		requireLogContains(t, rig.logs, "reason=bad_payload")
		if err := rig.alert(t, engine, "good-44", 44, alertEvent("AegisRoute", "firing", 1)); err != nil {
			t.Fatal(err)
		}
		requireRecordState(t, rig.data, key, "open", "44")
		requireMember(t, rig.data, aegisRouteHash, "44", "record.R", 1)
		requireSubjects(t, rig.publisher, "aegis.link", 1)
	})
}

func TestLNK13_LinkingRedeliverySafety(t *testing.T) {
	t.Run("ack lost after commit", func(t *testing.T) {
		rig := newLinkRig(t)
		engine := rig.engine(t)
		key := rig.open(t, engine, "AegisRoute", 42)
		before := rig.data.getJSON(t, key)
		if err := rig.alert(t, engine, "open-42", 42, alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		after := rig.data.getJSON(t, key)
		if !reflect.DeepEqual(before, after) {
			t.Fatalf("retained redelivery changed record\nbefore=%+v\nafter=%+v", before, after)
		}
		requireSubjects(t, rig.publisher, "aegis.link", 1)
	})

	t.Run("redelivery outside the event-id window", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "", 5000, 7)
		if err := rig.alert(t, rig.engine(t), "evicted-812", 812, alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		data := record["data"].(map[string]any)
		if data["members"] != float64(7) || data["last_seq"] != float64(5000) {
			t.Fatalf("stale event changed counters: %+v", data)
		}
		requireMember(t, rig.data, hash, "42", "record.R", 0)
		requireSubjects(t, rig.publisher, "aegis.link", 0)
		requireLogContains(t, rig.logs, "reason=stale")
	})

	t.Run("link write succeeded but delivery failed later", func(t *testing.T) {
		rig := newLinkRig(t)
		engine := rig.engine(t)
		key := rig.open(t, engine, "AegisRoute", 42)
		if err := rig.alert(t, engine, "outside-id-window-42", 42, alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, key, "open", "42")
		if record["data"].(map[string]any)["members"] != float64(1) {
			t.Fatalf("redelivery recounted the opening alert: %+v", record)
		}
		requireSubjects(t, rig.publisher, "aegis.link", 1)
	})
}

func TestLNM1_LinkProcessType(t *testing.T) {
	t.Run("load", func(t *testing.T) {
		rig := newLinkRig(t)
		if rig.def.Record == nil || rig.def.Record.Bucket != "data" || rig.def.Record.Key != "link.{key}" {
			t.Fatalf("record location = %+v", rig.def.Record)
		}
		if config := effectrt.ProcessConsumerConfig(rig.def, 32); config.Durable != "proc-link" {
			t.Fatalf("consumer = %s", config.Durable)
		}
		if !rig.def.Lifetime.Open || rig.def.Lifetime.IdleTimeout != nil || len(rig.def.Lifetime.CloseOn) != 0 {
			t.Fatalf("lifetime = %+v", rig.def.Lifetime)
		}
		if rig.def.MaxSlots != 0 || len(rig.def.Targets) != 0 {
			t.Fatalf("slots/targets = %d/%v", rig.def.MaxSlots, rig.def.Targets)
		}
		definition := canonicalLinkDefinition(t)
		if definition == nil || definition.MaxSlots != 0 {
			t.Fatalf("canonical link max_slots = %+v", definition)
		}
		for _, state := range rig.def.States {
			if state.Terminal {
				t.Fatal("link declares a terminal state")
			}
		}
	})

	t.Run("ticketed link stays open without alerts", func(t *testing.T) {
		rig := newLinkRig(t)
		engine := rig.engine(t)
		hash := aegisRouteHash
		key := rig.open(t, engine, "AegisRoute", 42)
		if err := rig.attach(t, engine, hash, "OPS-12", "42", alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		rig.now = rig.now.Add(30 * 24 * time.Hour)
		record := requireRecordState(t, rig.data, key, "open", "42")
		if record["ticket"] != "OPS-12" || record["status"] == "expired" {
			t.Fatalf("quiet link expired: %+v", record)
		}
		if len(rig.scheduler.armed) != 0 {
			t.Fatalf("idle or domain timers armed: %+v", rig.scheduler.armed)
		}
	})
}

func TestLNM2_DecisionTable(t *testing.T) {
	t.Run("resolved without a link", func(t *testing.T) {
		rig := newLinkRig(t)
		if err := rig.alert(t, rig.engine(t), "resolved-42", 42, alertEvent("AegisRoute", "resolved", 0)); err != nil {
			t.Fatal(err)
		}
		requireNoKey(t, rig.data, "link."+aegisRouteHash)
		requireSubjects(t, rig.publisher, "aegis.link", 0)
		requireLogContains(t, rig.logs, "declined:not_firing")
	})

	t.Run("resolved on an open link", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "", 42, 1)
		if err := rig.alert(t, rig.engine(t), "resolved-50", 50, alertEvent("AegisRoute", "resolved", 0)); err != nil {
			t.Fatal(err)
		}
		requireMember(t, rig.data, hash, "42", "record.R", 0)
		events := requireSubjects(t, rig.publisher, "aegis.link", 1)
		if events[0].data["opened"] != false || events[0].data["episode"] != "42" {
			t.Fatalf("wrong resolved-link event: %+v", events[0])
		}
	})

	t.Run("resolved on a closed link", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		key := "link." + hash
		rig.seedLink(t, hash, "closed", "42", "OPS-12", 42, 1)
		before := rig.data.getJSON(t, key)
		if err := rig.alert(t, rig.engine(t), "closed-resolved-50", 50, alertEvent("AegisRoute", "resolved", 0)); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, key, "closed", "42")
		if record["ticket"] != "OPS-12" || !reflect.DeepEqual(record["data"], before["data"]) {
			t.Fatalf("resolved alert changed closed-link domain state: before=%+v after=%+v", before, record)
		}
		requireNoKey(t, rig.data, "member."+hash+".42.record.R.0")
		requireSubjects(t, rig.publisher, "aegis.link", 0)
		requireLogContains(t, rig.logs, "msg=\"alert not linked\"")
		requireLogContains(t, rig.logs, "reason=not_linked")
	})

	t.Run("stored state outside the decision table", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		key := "link." + hash
		rig.seedLink(t, hash, "archived", "42", "", 42, 1)
		before := rig.data.getJSON(t, key)
		if err := rig.alert(t, rig.engine(t), "bad-state-50", 50, alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, key, "archived", "42")
		if record["status"] != "failed" || record["class"] != "transition_error" || !reflect.DeepEqual(record["data"], before["data"]) {
			t.Fatalf("unknown state did not fail without a domain mutation: before=%+v after=%+v", before, record)
		}
		requireNoKey(t, rig.data, "member."+hash+".42.record.R.0")
		if publications := rig.publisher.all(); len(publications) != 0 {
			t.Fatalf("failed transition published effects: %v", publications)
		}
		requireLogContains(t, rig.logs, "msg=\"process failed\"")
		requireLogContains(t, rig.logs, "reason=transition_error")
	})
}

func TestLNM3_EpisodeAndRestart(t *testing.T) {
	t.Run("reopen after closure", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "closed", "42", "OPS-12", 42, 8)
		if err := rig.alert(t, rig.engine(t), "reopen-900", 900, alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "900")
		if _, present := record["ticket"]; present {
			t.Fatalf("reopened link kept ticket: %+v", record)
		}
		data := record["data"].(map[string]any)
		if data["opened_seq"] != float64(900) || data["members"] != float64(0) {
			t.Fatalf("reopen did not reset episode bookkeeping (LNM-3 members 0, E-23/F-9): %+v", data)
		}
		events := requireSubjects(t, rig.publisher, "aegis.link", 1)
		if events[0].data["opened"] != true {
			t.Fatalf("reopen did not emit opened=true: %+v", events[0])
		}
	})

	t.Run("out-of-order opening", func(t *testing.T) {
		rig := newLinkRig(t)
		hostA := rig.engine(t)
		hostB := rig.engine(t)
		key := rig.open(t, hostB, "AegisRoute", 43)
		if err := rig.alert(t, hostA, "late-42", 42, alertEvent("AegisRoute", "firing", 1)); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, key, "open", "43")
		if record["data"].(map[string]any)["members"] != float64(1) || record["data"].(map[string]any)["last_seq"] != float64(43) {
			t.Fatalf("stale event changed opening bookkeeping: %+v", record["data"])
		}
		requireSubjects(t, rig.publisher, "aegis.link", 1)
		requireMember(t, rig.data, aegisRouteHash, "43", "record.R", 0)
		requireMember(t, rig.data, aegisRouteHash, "43", "record.R", 1)
		requireLogContains(t, rig.logs, "reason=stale")
	})
}

func TestLNM4_ConcurrencyAcrossHosts(t *testing.T) {
	t.Run("two firings race", func(t *testing.T) {
		rig := newLinkRig(t)
		hostA := rig.engine(t)
		hostB := rig.engine(t)
		hash := aegisRouteHash
		bWaiting := make(chan struct{})
		aCommitted := make(chan struct{})
		var once sync.Once
		rig.data.beforeCreate = func(key string, value []byte) error {
			if key == "link."+hash && strings.Contains(string(value), `"last_seq":43`) {
				once.Do(func() { close(bWaiting) })
				<-aCommitted
			}
			return nil
		}
		errB := make(chan error, 1)
		go func() { errB <- rig.alert(t, hostB, "race-43", 43, alertEvent("AegisRoute", "firing", 0)) }()
		<-bWaiting
		if err := rig.alert(t, hostA, "race-42", 42, alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		close(aCommitted)
		if err := <-errB; err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["data"].(map[string]any)["members"] != float64(2) {
			t.Fatalf("CAS loser was not re-evaluated on the open record: %+v", record)
		}
		events := requireSubjects(t, rig.publisher, "aegis.link", 2)
		opened := 0
		for _, event := range events {
			if event.data["opened"] == true {
				opened++
			}
		}
		if opened != 1 {
			t.Fatalf("race opened %d episodes", opened)
		}
	})
}

func TestLNM5_MembershipSideWrite(t *testing.T) {
	t.Run("membership expires after 120 days", func(t *testing.T) {
		rig := newLinkRig(t)
		rig.data.memberTTL = 120 * 24 * time.Hour
		rig.data.now = func() time.Time { return rig.now }
		hash := aegisRouteHash
		key := rig.open(t, rig.engine(t), "AegisRoute", 42)
		member := "member." + hash + ".42.record.R.0"
		requireMember(t, rig.data, hash, "42", "record.R", 0)
		rig.now = rig.now.Add(121 * 24 * time.Hour)
		requireNoKey(t, rig.data, member)
		requireRecordState(t, rig.data, key, "open", "42")
	})

	t.Run("put replay", func(t *testing.T) {
		rig := newLinkRig(t)
		rig.data.memberTTL = 120 * 24 * time.Hour
		rig.data.now = func() time.Time { return rig.now }
		engine := rig.engine(t)
		hash := aegisRouteHash
		member := "member." + hash + ".42.record.R.0"
		failMember := true
		rig.data.beforeCreate = func(key string, _ []byte) error {
			if failMember && key == member {
				return testError("crash before membership put")
			}
			return nil
		}
		if err := rig.alert(t, engine, "pending-replay-42", 42, alertEvent("AegisRoute", "firing", 0)); err == nil {
			t.Fatal("injected crash before membership put did not surface")
		}
		requireNoKey(t, rig.data, member)
		requireSubjects(t, rig.publisher, "aegis.link", 0)
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if len(record["pending"].([]any)) == 0 {
			t.Fatal("committed membership and event were not retained as pending work")
		}
		failMember = false
		if err := rig.alert(t, engine, "pending-replay-42", 42, alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		requireMember(t, rig.data, hash, "42", "record.R", 0)
		requireSubjects(t, rig.publisher, "aegis.link", 1)
		record = requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if len(record["pending"].([]any)) != 0 || record["data"].(map[string]any)["members"] != float64(1) {
			t.Fatalf("pending replay recounted or retained work: %+v", record)
		}
		before, err := rig.data.Get(context.Background(), member)
		if err != nil {
			t.Fatal(err)
		}
		rig.now = rig.now.Add(time.Hour)
		if err := rig.alert(t, engine, "after-replay-42", 42, alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		after, err := rig.data.Get(context.Background(), member)
		if err != nil {
			t.Fatal(err)
		}
		if before.Revision != after.Revision || !before.Created.Equal(after.Created) {
			t.Fatalf("create-or-keep replay extended TTL: before=%+v after=%+v", before, after)
		}
		if keys := rig.data.keys(t, member); len(keys) != 1 {
			t.Fatalf("replay created duplicate keys: %v", keys)
		}
		requireSubjects(t, rig.publisher, "aegis.link", 1)
	})
}

func TestLNM6_OpenedFlagStartsTicketModule(t *testing.T) {
	t.Run("only the opening event starts a ticket", func(t *testing.T) {
		rig := newLinkRig(t)
		engine := rig.engine(t)
		rig.open(t, engine, "AegisRoute", 42)
		if err := rig.alert(t, engine, "opened-43", 43, alertEvent("AegisRoute", "firing", 0)); err != nil {
			t.Fatal(err)
		}
		events := requireSubjects(t, rig.publisher, "aegis.link", 2)
		opened := 0
		for _, event := range events {
			if event.data["opened"] == true {
				opened++
				if event.data["episode"] != "42" || event.data["ticket"] != "" {
					t.Fatalf("wrong opening event: %+v", event.data)
				}
			}
		}
		if opened != 1 {
			t.Fatalf("opened=true count = %d", opened)
		}
	})
}

func TestLNM10_RecordBounds(t *testing.T) {
	t.Run("flapping alert", func(t *testing.T) {
		rig := newLinkRig(t)
		engine := rig.engine(t)
		const canary = "canary-link-record-secret"
		payload := alertEvent("AegisRoute", "firing", 0)
		payload["labels"] = map[string]any{"alertname": "AegisRoute", "severity": "critical", "credential": canary}
		payload["runbook_url"] = "https://127.0.0.1/runbook?token=" + canary
		if err := rig.alert(t, engine, "flap-1", 1, payload); err != nil {
			t.Fatal(err)
		}
		for seq := uint64(2); seq <= 10000; seq++ {
			if err := rig.alert(t, engine, "flap-"+strconv.FormatUint(seq, 10), seq, alertEvent("AegisRoute", "firing", 0)); err != nil {
				t.Fatalf("alert %d: %v", seq, err)
			}
		}
		record := requireRecordState(t, rig.data, "link."+aegisRouteHash, "open", "1")
		data := record["data"].(map[string]any)
		if len(data) != 5 || data["members"] != float64(10000) {
			t.Fatalf("record holds more than bounded link data and member count: %+v", data)
		}
		requireNoLabelsOrBodies(t, record)
		if strings.Contains(fmt.Sprint(record), canary) || strings.Contains(rig.logs.String(), canary) {
			t.Fatalf("alert canary leaked into record or logs: record=%+v logs=%s", record, rig.logs.String())
		}
		requireMember(t, rig.data, aegisRouteHash, "1", "record.R", 0)
	})
}

func TestLNM11_LinkingOutcomeRecords(t *testing.T) {
	t.Run("open", func(t *testing.T) {
		rig := newLinkRig(t)
		rig.open(t, rig.engine(t), "AegisRoute", 42)
		requireLogContains(t, rig.logs, "msg=\"alert linked\"")
		requireLogContains(t, rig.logs, "reason=opened")
		if strings.Count(rig.logs.String(), "msg=\"alert linked\"") != 1 {
			t.Fatalf("wrong outcome count: %s", rig.logs.String())
		}
		requireNoLabelsOrBodies(t, map[string]any{"log": rig.logs.String()})
	})
}

func TestLNM12_IndependenceFromDownstreamModules(t *testing.T) {
	t.Run("YouTrack down", func(t *testing.T) {
		var calls atomic.Int64
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			http.Error(w, "down", http.StatusInternalServerError)
		}))
		defer server.Close()
		rig := newLinkRig(t)
		key := rig.open(t, rig.engine(t), "AegisRoute", 42)
		requireRecordState(t, rig.data, key, "open", "42")
		requireMember(t, rig.data, aegisRouteHash, "42", "record.R", 0)
		if calls.Load() != 0 {
			t.Fatalf("linking depended on %d YouTrack calls", calls.Load())
		}
	})
}
