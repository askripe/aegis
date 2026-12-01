package command

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/modules/ticket"
)

// zzLinkHash is the durable link id of the cross-domain test: the command
// publishes the retry_create signal keyed "<hash>:<episode>" and the ticket
// process started by the aegis.link event below carries the same key.
const (
	zzLinkHash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	zzEpisode  = "4868"
	zzTicket   = "OPS-12"
)

// zzTicketRig drives the real ticket process definition inside the command
// package, so the command module's actual aegis.sig.ticket publication can be
// delivered to its real consumer after a failed create (F-256, TKM-15).
type zzTicketRig struct {
	t      *testing.T
	proc   *commandMemoryStore
	data   *commandMemoryStore
	engine *effectrt.Engine
	logs   bytes.Buffer

	mu   sync.Mutex
	pubs []effectrt.Publication
	cmds []effectrt.Command
	now  time.Time
	seq  uint64
}

func newZZTicketRig(t *testing.T) *zzTicketRig {
	t.Helper()
	settingsRaw, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", "settings", "ticket.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	settings, err := ticket.ParseSettings(settingsRaw)
	if err != nil {
		t.Fatalf("ticket settings: %v", err)
	}
	defRaw, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", "processes", "ticket.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	def, err := effectrt.ParseDefinition(defRaw, "ticket.yaml")
	if err != nil {
		t.Fatalf("parse ticket definition: %v", err)
	}
	def.Settings = settings.Map()
	r := &zzTicketRig{t: t, proc: newCommandMemoryStore(), data: newCommandMemoryStore(),
		now: time.Date(2026, 11, 24, 2, 0, 0, 0, time.UTC)}
	logger := slog.New(slog.NewJSONHandler(&r.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	engine, err := effectrt.New(def, effectrt.Dependencies{
		Proc: r.proc, Data: r.data, Catalog: newCommandMemoryStore(),
		Instance: "host-test-zz",
		Publisher: effectrt.PublisherFunc(func(_ context.Context, p effectrt.Publication) error {
			r.mu.Lock()
			p.Data = bytes.Clone(p.Data)
			r.pubs = append(r.pubs, p)
			r.mu.Unlock()
			if !strings.HasPrefix(p.Subject, "aegis.cmd.") {
				return nil
			}
			var cmd effectrt.Command
			if err := json.Unmarshal(p.Data, &cmd); err != nil {
				return err
			}
			r.mu.Lock()
			r.cmds = append(r.cmds, cmd)
			r.mu.Unlock()
			return nil
		}),
		Scheduler: SchedulerFuncs{
			ArmFunc:    func(context.Context, effectrt.Timer) error { return nil },
			CancelFunc: func(context.Context, string) error { return nil },
		},
		Resolver: ResolverFunc(func(_ context.Context, target string) (effectrt.TargetResolution, error) {
			return effectrt.TargetResolution{Status: "available", Queue: true, Keyed: target == "aggregate", Transparent: target == "aggregate"}, nil
		}),
		Modules: effectrt.Catalog{
			"aggregate": {Kind: "process", Name: "aggregate", Callable: true, Keyed: true, Depth: "transparent"},
		},
		Clock:  func() time.Time { return r.now },
		Logger: logger,
	})
	if err != nil {
		t.Fatalf("new ticket engine: %v", err)
	}
	r.engine = engine
	return r
}

func (r *zzTicketRig) deliverRaw(t *testing.T, subject string, data []byte, msgID string) {
	t.Helper()
	r.seq++
	r.now = r.now.Add(time.Second)
	if err := r.engine.Handle(context.Background(), effectrt.Delivery{
		Subject: subject, Data: bytes.Clone(data), MsgID: msgID, Seq: r.seq, StreamTime: r.now,
	}); err != nil {
		t.Fatalf("ticket engine delivered %s %s: %v\nlogs: %s", subject, msgID, err, r.logs.String())
	}
}

func (r *zzTicketRig) deliver(t *testing.T, subject string, payload any, msgID string) {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	r.deliverRaw(t, subject, raw, msgID)
}

func (r *zzTicketRig) commands(t *testing.T, target, op string) []effectrt.Command {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	subject := "aegis.cmd." + target + "." + op
	var out []effectrt.Command
	for _, pub := range r.pubs {
		if pub.Subject != subject {
			continue
		}
		var cmd effectrt.Command
		if err := json.Unmarshal(pub.Data, &cmd); err != nil {
			t.Fatalf("decode %s command: %v", subject, err)
		}
		out = append(out, cmd)
	}
	return out
}

func (r *zzTicketRig) lastCommand(t *testing.T, target, op string) effectrt.Command {
	t.Helper()
	cmds := r.commands(t, target, op)
	if len(cmds) == 0 {
		t.Fatalf("no %s.%s command\nlogs: %s", target, op, r.logs.String())
	}
	return cmds[len(cmds)-1]
}

func (r *zzTicketRig) answer(t *testing.T, cmd effectrt.Command, status string, output map[string]any, failure *effectrt.Error) {
	t.Helper()
	if output == nil {
		output = map[string]any{}
	}
	raw, err := json.Marshal(effectrt.Result{
		V: 1, Kind: "result", CmdID: cmd.CmdID, EffectKey: cmd.EffectKey,
		Corr: cmd.Corr, Target: cmd.Target, Op: cmd.Op, Caller: cmd.Caller,
		Status: status, Output: output, Error: failure, Attempts: 1,
		FinishedAt: r.now.Add(time.Second).UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		t.Fatal(err)
	}
	r.deliverRaw(t, "aegis.res.ticket", raw, "res:"+cmd.CmdID)
}

func (r *zzTicketRig) ticketRecord(t *testing.T) effectrt.Record {
	t.Helper()
	entry, err := r.data.Get(context.Background(), "tkr."+zzLinkHash+"."+zzEpisode)
	if err != nil {
		t.Fatalf("ticket record: %v\nlogs: %s", err, r.logs.String())
	}
	var record effectrt.Record
	if err := json.Unmarshal(entry.Value, &record); err != nil {
		t.Fatal(err)
	}
	return record
}

func zzLinkEvent() map[string]any {
	return map[string]any{
		"schema_version": 2,
		"link":           "link." + zzLinkHash,
		"episode":        zzEpisode,
		"opened":         false,
		"ticket":         "",
		"record":         "R",
		"alert":          0,
		"alertname":      "CbRtOrderExecLatency",
		"status":         "firing",
		"labels":         map[string]any{"alertname": "CbRtOrderExecLatency", "team": "example"},
		"starts_at":      "2026-11-24T02:00:00Z",
		"runbook_url":    "https://yt.example/articles/example-latency",
		"externalURL":    "http://am.example/#/alerts?receiver=aegis",
	}
}

// TestF256CommandRecreateRearsTicketCreate runs the TKM-15 scenario "Recreate
// after a terminal failure" end to end: the real command engine answers
// /aegis recreate with its actual aegis.sig.ticket publication, and that
// publication is delivered verbatim to the real ticket engine of a link whose
// create failed terminally. Exactly one create_issue is re-armed and it keeps
// the identity marker.
func TestF256CommandRecreateRearsTicketCreate(t *testing.T) {
	h := newCommandHarness(t)
	h.comment(t, "8-zz-recreate", zzTicket, "ivanov", "/aegis recreate", "in:zz-recreate")
	h.finishIndexAndOneLink(t, zzTicket, zzLinkHash, zzEpisode)
	publication := h.publisher.pop(t, "aegis.sig.ticket")
	shape := decodeCommandPublication(t, publication)
	if len(shape) != 4 || shape["signal"] != "retry_create" || shape["from"] != "command" ||
		shape["by"] != "ivanov" || shape["key"] != zzLinkHash+":"+zzEpisode {
		t.Fatalf("recreate publication is not the ticket retry_create control shape: %#v", shape)
	}
	// sha256("command\nyt:8-zz-recreate")[:32 hex], computed once and pasted.
	if publication.MsgID != "sig:c9416d487416aca26e6fe63b737f01ee:in:zz-recreate:0" {
		t.Fatalf("recreate message id = %q", publication.MsgID)
	}

	r := newZZTicketRig(t)
	r.deliver(t, "aegis.link", zzLinkEvent(), "linking:zz-1")
	first := r.lastCommand(t, "youtrack", "create_issue")
	if got := len(r.commands(t, "youtrack", "create_issue")); got != 1 {
		t.Fatalf("create_issue commands = %d, want 1", got)
	}
	r.answer(t, first, "failed", nil, &effectrt.Error{Class: "precondition", Code: "unknown_project"})
	if record := r.ticketRecord(t); record.State != "failed" || record.Data["fail_reason"] != "terminal" {
		t.Fatalf("create failure did not end in the failed state: %+v", record)
	}

	r.deliverRaw(t, "aegis.sig.ticket", publication.Data, publication.MsgID)
	creates := r.commands(t, "youtrack", "create_issue")
	if len(creates) != 2 {
		t.Fatalf("create_issue commands after recreate = %d, want 2; logs: %s", len(creates), r.logs.String())
	}
	if creates[1].Args["marker"] != first.Args["marker"] {
		t.Fatalf("re-armed create changed the marker: %v != %v", creates[1].Args["marker"], first.Args["marker"])
	}
	record := r.ticketRecord(t)
	if record.State != "creating" || record.Status != "running" {
		t.Fatalf("ticket process is not creating again: %+v", record)
	}
	if got := fmt.Sprint(record.Data["create_rearms"]); got != "0" {
		t.Fatalf("create_rearms = %#v, want 0", record.Data["create_rearms"])
	}
	if !strings.Contains(r.logs.String(), `"msg":"process transition"`) || !strings.Contains(r.logs.String(), "retry_create") {
		t.Fatalf("recreate transition outcome missing from logs: %s", r.logs.String())
	}
}

// TestCMD14DeclinedStartOutcomeRecords pins F-197: the self, not_command and
// stale declines of the command type each emit the INFO outcome record
// 'command declined' with the CMD-14 members (source, key, verb, author,
// ticket) and the declined reason; no process record is created.
func TestCMD14DeclinedStartOutcomeRecords(t *testing.T) {
	declinedRecord := func(t *testing.T, logs, reason string) {
		t.Helper()
		for _, line := range strings.Split(logs, "\n") {
			if !strings.Contains(line, `"msg":"command declined"`) {
				continue
			}
			if !strings.Contains(line, `"reason":"`+reason+`"`) || !strings.Contains(line, `"outcome":"declined"`) {
				t.Fatalf("command declined record must carry outcome declined and reason %s (CMD-14, E-37):\n%s", reason, line)
			}
			return
		}
		t.Fatalf("no command declined record:\n%s", logs)
	}
	declineCase := func(t *testing.T, deliver func(h *commandHarness)) {
		h := newCommandHarness(t)
		deliver(h)
		out := h.logs.String()
		if !strings.Contains(out, `"msg":"command declined"`) {
			t.Fatalf("missing command declined record:\n%s", out)
		}
		for _, member := range []string{`"source":"youtrack"`, `"key":"yt:`, `"author"`, `"ticket"`} {
			if !strings.Contains(out, member) {
				t.Fatalf("command declined record lacks %s:\n%s", member, out)
			}
		}
		if strings.Contains(out, `"msg":"process started"`) {
			t.Fatalf("decline created a process record:\n%s", out)
		}
	}
	t.Run("self decline", func(t *testing.T) {
		declineCase(t, func(h *commandHarness) {
			h.comment(t, "8-900", "OPS-12", "aegis-bot", "/aegis status", "in:ytc:8-900")
			declinedRecord(t, h.logs.String(), "self")
			if !strings.Contains(h.logs.String(), `"reason":"declined:self"`) {
				t.Fatalf("missing declined:self:\n%s", h.logs.String())
			}
		})
	})
	t.Run("not_command decline", func(t *testing.T) {
		declineCase(t, func(h *commandHarness) {
			h.comment(t, "8-901", "OPS-12", "ivanov", "not a command at all", "in:ytc:8-901")
			declinedRecord(t, h.logs.String(), "not_command")
			if !strings.Contains(h.logs.String(), `"reason":"declined:not_command"`) {
				t.Fatalf("missing declined:not_command:\n%s", h.logs.String())
			}
		})
	})
	t.Run("stale decline", func(t *testing.T) {
		declineCase(t, func(h *commandHarness) {
			h.oldComment(t, "8-902", h.clock.Add(-48*time.Hour), "/aegis status")
			declinedRecord(t, h.logs.String(), "stale")
			if !strings.Contains(h.logs.String(), `"reason":"declined:stale"`) {
				t.Fatalf("missing declined:stale:\n%s", h.logs.String())
			}
		})
	})
}
