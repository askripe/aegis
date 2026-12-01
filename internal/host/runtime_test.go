package host

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
)

func TestHST9RuntimePublicationAndHandlers(t *testing.T) {
	t.Run("same_definition_in_both_modes_with_unchanged_id", func(t *testing.T) {
		loaded := loadRuntimeWriter(t, "aegis.in.youtrack.state")
		for _, mode := range []string{NormalMode, ShadowMode} {
			server := testnats.Start(t)
			conn := openIntegrationHost(t, server.URL(), 1)
			proc, _ := conn.Store(store.KindProc)
			catalog, _ := conn.Store(store.KindCatalog)
			mapper, _ := NewSubjectMapper(mode)
			publisher := newFakePublisher()
			runtimeSet, err := BuildRuntime(loaded, RuntimeEnvironment{
				Proc: proc, Data: conn.Data(), Catalog: catalog, Bus: publisher,
				Scheduler: noOpScheduler(), Mapper: mapper,
			})
			if err != nil {
				t.Fatal(err)
			}
			if len(runtimeSet.Types) != 1 || len(runtimeSet.Types[0].DefinitionRev) != 16 {
				t.Fatalf("runtime types = %+v", runtimeSet.Types)
			}
			subject := "aegis.in.youtrack.state"
			if mode == ShadowMode {
				subject = "aegis.shadow.in.youtrack.state"
			}
			if err := runtimeSet.Types[0].Handler(context.Background(), fakeMessage{subject: subject, data: []byte(`{"key":"OPS-1"}`), seq: 1}); err != nil {
				t.Fatal(err)
			}
			if err := runtimeSet.Publisher.Publish(context.Background(), effectrt.Publication{Subject: "aegis.cmd.youtrack.set_state", MsgID: "cmd:fixed", Data: []byte(`{"issue":"OPS-1"}`)}); err != nil {
				t.Fatal(err)
			}
			publications, _ := publisher.snapshot()
			if len(publications) != 2 {
				t.Fatalf("mode %s publications = %+v", mode, publications)
			}
			wantEvent := "aegis.link"
			wantCommand := "aegis.cmd.youtrack.set_state"
			if mode == ShadowMode {
				wantEvent = "aegis.shadow.link"
				wantCommand = "aegis.shadow.cmd.youtrack.set_state"
			}
			if publications[0].publication.Subject != wantEvent || publications[0].publication.MsgID != "cmd:fixed" {
				t.Fatalf("mode %s event = %+v", mode, publications[0].publication)
			}
			if publications[1].publication.Subject != wantCommand || publications[1].publication.MsgID != "cmd:fixed" {
				t.Fatalf("mode %s command = %+v", mode, publications[1].publication)
			}
			entry, err := proc.Get(context.Background(), "proc.writer."+effectrt.ProcessID("writer", "OPS-1"))
			if err != nil {
				t.Fatal(err)
			}
			var record effectrt.Record
			if err := json.Unmarshal(entry.Value, &record); err != nil {
				t.Fatal(err)
			}
			wantRevision := loaded.Definitions["writer"].DefinitionRev[:16]
			if record.DefRev.Created != wantRevision || record.DefRev.Committed != wantRevision {
				t.Fatalf("record revisions = %+v, want %q", record.DefRev, wantRevision)
			}
		}
	})

	t.Run("normal_handler_rejects_shadow_input", func(t *testing.T) {
		loaded := loadRuntimeWriter(t, "aegis.in.youtrack.state")
		server := testnats.Start(t)
		conn := openIntegrationHost(t, server.URL(), 1)
		proc, _ := conn.Store(store.KindProc)
		catalog, _ := conn.Store(store.KindCatalog)
		runtimeSet, err := BuildRuntime(loaded, RuntimeEnvironment{Proc: proc, Data: conn.Data(), Catalog: catalog, Bus: newFakePublisher(), Scheduler: noOpScheduler()})
		if err != nil {
			t.Fatal(err)
		}
		if err := runtimeSet.Types[0].Handler(context.Background(), fakeMessage{subject: "aegis.shadow.in.youtrack.state", data: []byte(`{"key":"OPS-1"}`)}); err == nil {
			t.Fatal("normal host accepted shadow delivery")
		}
	})

	t.Run("prefixed_definition_stops_startup_naming_file", func(t *testing.T) {
		loaded := loadRuntimeWriter(t, "aegis.shadow.in.youtrack.state")
		server := testnats.Start(t)
		conn := openIntegrationHost(t, server.URL(), 1)
		proc, _ := conn.Store(store.KindProc)
		catalog, _ := conn.Store(store.KindCatalog)
		mapper, _ := NewSubjectMapper(ShadowMode)
		_, err := BuildRuntime(loaded, RuntimeEnvironment{Proc: proc, Data: conn.Data(), Catalog: catalog, Bus: newFakePublisher(), Scheduler: noOpScheduler(), Mapper: mapper})
		if err == nil || !strings.Contains(err.Error(), "writer.yaml") {
			t.Fatalf("startup error = %v, want definition filename", err)
		}
	})
}

func noOpScheduler() effectrt.Scheduler {
	return SchedulerFuncs{
		ArmFunc:    func(context.Context, effectrt.Timer) error { return nil },
		CancelFunc: func(context.Context, string) error { return nil },
	}
}

func loadRuntimeWriter(t *testing.T, subject string) *effectrt.LoadResult {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "processes"), 0o700); err != nil {
		t.Fatal(err)
	}
	yaml := `kind: process
name: writer
initial: ready
start:
  - subject: ` + subject + `
    key: 'event.data.key'
targets: [youtrack.set_state]
states:
  ready: {}
  done:
    terminal: true
transitions:
  start: '{"state":"done","data":{},"result":{"outcome":"ok"},"publish":[{"subject":"aegis.link","msg_id":"cmd:fixed","data":{"issue":"OPS-1"}}]}'
`
	if err := os.WriteFile(filepath.Join(dir, "processes", "writer.yaml"), []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := effectrt.LoadDefinitions(dir, effectrt.LoadOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if reason, disabled := loaded.Disabled["writer"]; disabled {
		t.Fatalf("writer disabled: %s", reason)
	}
	return loaded
}

var _ bus.V2 = (*fakePublisher)(nil)
