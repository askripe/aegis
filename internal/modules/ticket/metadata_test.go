package ticket

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
)

func writeProcessFixture(t *testing.T, process string, schema bool) string {
	t.Helper()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "processes"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "settings"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"processes/" + process + ".yaml", "settings/" + process + ".yaml"} {
		raw, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, name), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if schema {
		if err := os.WriteFile(filepath.Join(root, "settings", "ticket.schema.json"), []byte(SettingsSchema), 0o600); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"processes/aggregate.yaml", "settings/aggregate.yaml"} {
			raw, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", name))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, name), raw, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	return root
}

func TestTKM_12_Settings(t *testing.T) {
	t.Run("Bad part limit", func(t *testing.T) {
		root := writeProcessFixture(t, "ticket", true)
		settingsPath := filepath.Join(root, "settings", "ticket.yaml")
		raw, err := os.ReadFile(settingsPath)
		if err != nil {
			t.Fatal(err)
		}
		bad := strings.Replace(string(raw), `"max_comment_parts": 4`, `"max_comment_parts": 20`, 1)
		if err := os.WriteFile(settingsPath, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(loaded.Disabled["ticket"], "settings:") || !strings.Contains(loaded.Disabled["ticket"], "max_comment_parts") {
			t.Fatalf("bad part limit was not rejected at load: %+v", loaded.Disabled)
		}
	})
	t.Run("Bad poll expression", func(t *testing.T) {
		root := writeProcessFixture(t, "ticket", true)
		settingsPath := filepath.Join(root, "settings", "ticket.yaml")
		raw, err := os.ReadFile(settingsPath)
		if err != nil {
			t.Fatal(err)
		}
		bad := strings.Replace(string(raw), `"when": "true"`, `"when": "data."`, 1)
		if err := os.WriteFile(settingsPath, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := ParseSettings([]byte(bad)); err == nil || !strings.Contains(err.Error(), "poll.when") {
			t.Fatalf("bad poll CEL was accepted by the domain validator: %v", err)
		}
		loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(loaded.Disabled["ticket"], "poll.when") {
			t.Fatalf("bad poll CEL was not rejected by the real loader: %+v", loaded.Disabled)
		}
	})
	t.Run("Semantic duration ranges use the real loader", func(t *testing.T) {
		for _, tc := range []struct{ name, member, bad, want string }{
			{name: "retry below minimum", member: `"create_retry_after": "2m"`, bad: `"create_retry_after": "9s"`, want: "create_retry_after"},
			{name: "poll below minimum", member: `"every": "1h"`, bad: `"every": "4m"`, want: "poll.every"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				root := writeProcessFixture(t, "ticket", true)
				settingsPath := filepath.Join(root, "settings", "ticket.yaml")
				raw, err := os.ReadFile(settingsPath)
				if err != nil {
					t.Fatal(err)
				}
				bad := strings.Replace(string(raw), tc.member, tc.bad, 1)
				if err := os.WriteFile(settingsPath, []byte(bad), 0o600); err != nil {
					t.Fatal(err)
				}
				loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(loaded.Disabled["ticket"], tc.want) {
					t.Fatalf("invalid duration was not rejected by the real loader: %+v", loaded.Disabled)
				}
			})
		}
	})
	t.Run("Defaults are materialized by the real loader", func(t *testing.T) {
		root := writeProcessFixture(t, "ticket", true)
		settingsPath := filepath.Join(root, "settings", "ticket.yaml")
		raw, err := os.ReadFile(settingsPath)
		if err != nil {
			t.Fatal(err)
		}
		for _, member := range []string{`  "create_retry_after": "2m",`, `  "create_retries": 3,`, `  "max_comment_parts": 4,`} {
			raw = []byte(strings.Replace(string(raw), member+"\n", "", 1))
		}
		if err := os.WriteFile(settingsPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		definition := loaded.Definitions["ticket"]
		settings := definition.Settings.(map[string]any)
		if settings["create_retry_after"] != "2m" || dataInt(settings["create_retries"]) != 3 || dataInt(settings["max_comment_parts"]) != 4 {
			t.Fatalf("real loader did not materialize defaults: %+v", settings)
		}
	})
}

func TestTKM_17_ExpectedDifferencesFromV1(t *testing.T) {
	t.Run("Three repeats inside the window", func(t *testing.T) {
		ticketRig := newTicketRig(t)
		root := writeProcessFixture(t, "aggregate", false)
		loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		aggregateDef := loaded.Definitions["aggregate"]
		if aggregateDef == nil || loaded.Disabled["aggregate"] != "" {
			t.Fatalf("aggregate did not load: %+v", loaded.Disabled)
		}
		aggregateRig := newRig(t, "aggregate", aggregateDef.Settings.(map[string]any))
		aggregateRig.def = aggregateDef
		aggregateRig.engine = aggregateRig.newEngine()

		ticketRig.publishHook = func(p effectrt.Publication) error {
			if p.Subject == "aegis.cmd.proc.aggregate" {
				var command map[string]any
				if err := json.Unmarshal(p.Data, &command); err != nil {
					return err
				}
				command["_record_revision"] = 1
				p.Data = mustJSON(t, command)
				return aggregateRig.route(p)
			}
			return nil
		}
		var sinkComments []effectrt.Command
		var sinkWork []effectrt.Publication
		var ticketReplies []effectrt.Publication
		aggregateRig.publishHook = func(p effectrt.Publication) error {
			switch p.Subject {
			case "aegis.res.ticket":
				ticketReplies = append(ticketReplies, p)
			case "aegis.cmd.youtrack.count_comments", "aegis.cmd.youtrack.comment":
				sinkWork = append(sinkWork, p)
			}
			return nil
		}

		openExisting(t, ticketRig, "SRE-12")
		unresolved(ticketRig, ticketRig.command("youtrack", "get_issue"))
		for _, id := range []string{"linking:813", "linking:814"} {
			ticketRig.mustDeliver("aegis.link", repeatLink("SRE-12", id), id)
			unresolved(ticketRig, ticketRig.command("youtrack", "get_issue"))
		}
		if len(ticketRig.commands("proc", "aggregate")) != 3 {
			t.Fatal("three repeats did not submit three items")
		}
		if len(aggregateRig.arms) == 0 {
			t.Fatalf("aggregate armed no timers\naggregate logs: %s\nticket logs: %s\naggregate publications: %+v", aggregateRig.logs.String(), ticketRig.logs.String(), aggregateRig.pubs)
		}
		aggregateRig.fireTimer("flush")
		for len(sinkWork) > 0 {
			work := sinkWork[0]
			sinkWork = sinkWork[1:]
			var cmd effectrt.Command
			if err := json.Unmarshal(work.Data, &cmd); err != nil {
				t.Fatal(err)
			}
			output := map[string]any{"items": []any{}}
			if work.Subject == "aegis.cmd.youtrack.comment" {
				sinkComments = append(sinkComments, cmd)
				output = map[string]any{"comment_id": "4-17", "reused": false}
			}
			result := effectrt.Result{V: 1, Kind: "result", CmdID: cmd.CmdID, Corr: cmd.Corr,
				Target: cmd.Target, Op: cmd.Op, Caller: cmd.Caller, Status: "ok", Output: output,
				FinishedAt: aggregateRig.now.Format(time.RFC3339), ReplyTo: cmd.ReplyTo}
			if err := aggregateRig.route(effectrt.Publication{Subject: cmd.ReplyTo, MsgID: "res:" + cmd.CmdID, Data: mustJSON(t, result)}); err != nil {
				t.Fatal(err)
			}
		}
		for _, reply := range ticketReplies {
			if err := ticketRig.route(reply); err != nil {
				t.Fatal(err)
			}
		}
		if len(sinkComments) != 1 {
			t.Fatalf("three repeats produced %d external comments, want one", len(sinkComments))
		}
		if got := len(ticketRig.publications("aegis.ticket.repeat")); got != 3 {
			t.Fatalf("merged comment produced %d repeat events, want three", got)
		}
	})
}

func testTargetRegistration(t *testing.T) {
	t.Run("Unregistered target blocks and registration unblocks", func(t *testing.T) {
		root := writeProcessFixture(t, "ticket", true)
		logger := slog.New(slog.NewTextHandler(&strings.Builder{}, nil))
		blocked, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{
			Logger: logger,
			Resolver: ResolverFunc(func(_ context.Context, target string) (effectrt.TargetResolution, error) {
				if target == "youtrack.get_issue" {
					return effectrt.TargetResolution{Status: "unknown"}, nil
				}
				return effectrt.TargetResolution{Status: "available", Queue: true, Keyed: target == "aggregate"}, nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if blocked.Definitions["ticket"] == nil || blocked.Disabled["ticket"] != "target_unknown:youtrack.get_issue" {
			t.Fatalf("unregistered get_issue did not block ticket: %+v", blocked.Disabled)
		}
		unblocked, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{
			Resolver: ResolverFunc(func(_ context.Context, target string) (effectrt.TargetResolution, error) {
				return effectrt.TargetResolution{Status: "available", Queue: true, Keyed: target == "aggregate"}, nil
			}),
		})
		if err != nil {
			t.Fatal(err)
		}
		if unblocked.Disabled["ticket"] != "" {
			t.Fatalf("registered target did not unblock ticket: %s", unblocked.Disabled["ticket"])
		}
	})
}

// yt18ConnectionKeys are the YouTrack connection key fragments the removed
// YT-18 owned: the connection moved to the YouTrack effector (YTE-1, YTE-6),
// so no ticket-owned settings member may carry them.
var yt18ConnectionKeys = []string{"youtrack", "base_url", "token"}

// collectTagMembers walks a type and appends the struct-tag name of every
// exported field it reaches, guarding against recursive types.
func collectTagMembers(tag string, typeOf reflect.Type, visited map[reflect.Type]bool, names *[]string) {
	if typeOf == nil || visited[typeOf] {
		return
	}
	visited[typeOf] = true
	switch typeOf.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
		collectTagMembers(tag, typeOf.Elem(), visited, names)
	case reflect.Struct:
		for i := 0; i < typeOf.NumField(); i++ {
			field := typeOf.Field(i)
			if !field.IsExported() {
				continue
			}
			name := strings.Split(field.Tag.Get(tag), ",")[0]
			if name == "" {
				name = strings.ToLower(field.Name)
			}
			if name != "-" {
				*names = append(*names, name)
			}
			collectTagMembers(tag, field.Type, visited, names)
		}
	}
}

// collectSchemaProperties appends every property name a decoded JSON Schema
// declares, descending into nested property objects.
func collectSchemaProperties(node any, names *[]string) {
	object, ok := node.(map[string]any)
	if !ok {
		return
	}
	properties, ok := object["properties"].(map[string]any)
	if !ok {
		return
	}
	for name, sub := range properties {
		*names = append(*names, name)
		collectSchemaProperties(sub, names)
	}
}

// TestYT_18_RemovedYouTrackConnectionConfiguration pins the disposition of the
// removed YT-18: the ticket process holds no YouTrack connection configuration;
// youtrack.base_url and the token belong to the YouTrack effector (YTE-1).
func TestYT_18_RemovedYouTrackConnectionConfiguration(t *testing.T) {
	t.Run("Ticket settings declare no connection members", func(t *testing.T) {
		var members []string
		collectTagMembers("yaml", reflect.TypeOf(Settings{}), map[reflect.Type]bool{}, &members)
		var schema map[string]any
		if err := json.Unmarshal([]byte(SettingsSchema), &schema); err != nil {
			t.Fatal(err)
		}
		collectSchemaProperties(schema, &members)
		if len(members) == 0 {
			t.Fatal("no ticket settings members were collected")
		}
		for _, member := range members {
			for _, key := range yt18ConnectionKeys {
				if strings.Contains(member, key) {
					t.Fatalf("ticket settings member %q carries the removed YouTrack connection key %q", member, key)
				}
			}
		}
	})
	t.Run("A YouTrack block in ticket.yaml is rejected", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", "settings", "ticket.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		var document map[string]any
		if err := json.Unmarshal(raw, &document); err != nil {
			t.Fatal(err)
		}
		document["youtrack"] = map[string]any{"base_url": "https://yt.example", "token_file": "/run/secrets/youtrack"}
		extended, err := json.Marshal(document)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ParseSettings(extended); err == nil || !strings.Contains(err.Error(), "youtrack") {
			t.Fatalf("a YouTrack connection block was accepted by the ticket settings: %v", err)
		}
	})
}

// tkm13Outcomes are the outcome record names of TKM-13, the requirement that
// replaced the removed YT-19 ticketing outcome records.
var tkm13Outcomes = map[string]bool{
	"ticket created": true, "comment added": true, "ticket skipped": true,
	"ticket failed": true, "retry_ignored": true, "ticket relinked": true,
	"state polled": true, "poll failed": true, "duplicate ticket": true,
}

// TestYT_19_RemovedTicketingOutcomeRecords pins the disposition of the removed
// YT-19: ticket transitions write TKM-13 outcome records, and neither those
// records nor the ticket record type carry the ordered-consumer fields
// (consumer, seq) that YT-19 demanded.
func TestYT_19_RemovedTicketingOutcomeRecords(t *testing.T) {
	t.Run("Transitions log TKM-13 outcomes without consumer or seq", func(t *testing.T) {
		r := newTicketRig(t)
		cmd := startTicket(t, r)
		r.result(cmd, "ok", map[string]any{"issue": "SRE-12", "reused": false}, nil)
		attachAnswer(r, "SRE-12")
		r.fireTimer("state_poll")
		r.result(r.command("youtrack", "get_issue"), "ok", effectorGetIssueOutput(t, "SRE-12", int64(1795430400123), false), nil)
		created := r.outcomeRecord("ticket created")
		polled := r.outcomeRecord("state polled")
		if created["ticket"] != "SRE-12" || polled["ticket"] != "SRE-12" {
			t.Fatalf("TKM-13 outcome records lost their ticket member:\ncreated: %+v\npolled: %+v", created, polled)
		}
		for _, line := range strings.Split(strings.TrimSpace(r.logs.String()), "\n") {
			var record map[string]any
			if err := json.Unmarshal([]byte(line), &record); err != nil {
				t.Fatalf("log line is not JSON: %q", line)
			}
			if _, exists := record["consumer"]; exists {
				t.Fatalf("log line carries the removed YT-19 consumer member: %s", line)
			}
			msg, _ := record["msg"].(string)
			if tkm13Outcomes[msg] {
				if _, exists := record["seq"]; exists {
					t.Fatalf("outcome %q carries the removed YT-19 seq member: %s", msg, line)
				}
			}
		}
	})
	t.Run("The ticket record type has no consumer or seq member", func(t *testing.T) {
		var members []string
		collectTagMembers("json", reflect.TypeOf(effectrt.Record{}), map[reflect.Type]bool{}, &members)
		for _, member := range members {
			if member == "consumer" || member == "seq" {
				t.Fatalf("the ticket record type serializes the removed YT-19 member %q", member)
			}
		}
	})
}
