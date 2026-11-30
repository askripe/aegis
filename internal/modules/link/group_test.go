package link

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

func groupSignal(t *testing.T, rig *linkRig, engine *effectrt.Engine, kind, id, hash, from, op, replyKey string) error {
	t.Helper()
	return rig.signal(t, engine, id, hash, map[string]any{
		"signal": kind, "from": from, "op": op, "reply_key": replyKey,
	})
}

func TestLNM17_GroupStepsCommitUndo(t *testing.T) {
	t.Run("close held until commit", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "SRE-40", 42, 1)
		engine := rig.engine(t)
		if err := closeLink(t, rig, engine, "group-close-o1", hash, "command", "SRE-40", "42", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "closed", "42")
		group := record["data"].(map[string]any)["group_op"].(map[string]any)
		if group["op"] != "o1" || group["kind"] != "close" {
			t.Fatalf("group state = %+v", group)
		}
		requireSubjects(t, rig.publisher, "aegis.ticket.closed", 0)
		if err := groupSignal(t, rig, engine, "commit", "group-commit-o1", hash, "command", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		record = requireRecordState(t, rig.data, "link."+hash, "closed", "42")
		if _, present := record["data"].(map[string]any)["group_op"]; present {
			t.Fatalf("commit retained group_op: %+v", record)
		}
		requireSubjects(t, rig.publisher, "aegis.ticket.closed", 1)
	})

	t.Run("undo reopens a closed link", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "SRE-40", 42, 7)
		engine := rig.engine(t)
		if err := closeLink(t, rig, engine, "group-close-undo", hash, "command", "SRE-40", "42", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		if err := groupSignal(t, rig, engine, "undo", "group-undo-o1", hash, "command", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["ticket"] != "SRE-40" || record["data"].(map[string]any)["members"] != float64(7) {
			t.Fatalf("undo did not restore previous state: %+v", record)
		}
		if _, present := record["data"].(map[string]any)["group_op"]; present {
			t.Fatalf("undo retained group_op: %+v", record)
		}
		requireSubjects(t, rig.publisher, "aegis.ticket.closed", 0)
		answers := requireSubjects(t, rig.publisher, "aegis.sig.command", 2)
		if answers[1].data["signal"] != "undo_result" || answers[1].data["outcome"] != "undone" || answers[1].data["op"] != "o1" {
			t.Fatalf("undo answer = %+v", answers[1])
		}
	})

	t.Run("undo moves a relinked link back", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := "A"
		rig.seedLink(t, hash, "open", "42", "SRE-12", 42, 3)
		engine := rig.engine(t)
		if err := relinkLink(t, rig, engine, "group-relink-o2", hash, "SRE-12", "SRE-40", "42", "o2", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		if err := groupSignal(t, rig, engine, "undo", "group-undo-o2", hash, "command", "o2", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["ticket"] != "SRE-12" {
			t.Fatalf("relink undo left ticket: %+v", record)
		}
		index := rig.data.getJSON(t, "ticket.SRE-40")
		if len(index["links"].([]any)) != 1 || index["links"].([]any)[0] != "link."+hash {
			t.Fatalf("undo removed the historical target index entry: %+v", index)
		}
		requireSubjects(t, rig.publisher, "aegis.ticket.closed", 0)
	})

	t.Run("unknown undo is idempotent and unknown commit drops", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "SRE-12", 42, 1)
		engine := rig.engine(t)
		if err := groupSignal(t, rig, engine, "commit", "unknown-commit", hash, "command", "missing", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		requireSubjects(t, rig.publisher, "aegis.sig.command", 0)
		if err := groupSignal(t, rig, engine, "undo", "unknown-undo", hash, "command", "missing", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		answers := requireSubjects(t, rig.publisher, "aegis.sig.command", 1)
		if answers[0].data["outcome"] != "undone" || answers[0].data["op"] != "missing" {
			t.Fatalf("unknown undo answer = %+v", answers[0])
		}
		requireRecordState(t, rig.data, "link."+hash, "open", "42")
	})

	t.Run("new operation restores older relink before applying", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "SRE-12", 42, 1)
		engine := rig.engine(t)
		if err := relinkLink(t, rig, engine, "group-relink-o1", hash, "SRE-12", "SRE-40", "42", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		if err := relinkLink(t, rig, engine, "group-relink-o2", hash, "SRE-12", "SRE-50", "42", "o2", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["ticket"] != "SRE-50" || record["data"].(map[string]any)["group_op"].(map[string]any)["op"] != "o2" {
			t.Fatalf("new operation did not replace older state: %+v", record)
		}
		if err := groupSignal(t, rig, engine, "undo", "group-undo-new-o2", hash, "command", "o2", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		record = requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["ticket"] != "SRE-12" {
			t.Fatalf("new operation undo did not restore original ticket: %+v", record)
		}
	})

	t.Run("new close operation restores older close before applying", func(t *testing.T) {
		rig := newLinkRig(t)
		hash := aegisRouteHash
		rig.seedLink(t, hash, "open", "42", "SRE-40", 42, 9)
		engine := rig.engine(t)
		if err := closeLink(t, rig, engine, "group-close-first", hash, "command", "SRE-40", "42", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		if err := closeLink(t, rig, engine, "group-close-second", hash, "command", "SRE-40", "42", "o2", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "closed", "42")
		if record["data"].(map[string]any)["group_op"].(map[string]any)["op"] != "o2" {
			t.Fatalf("new close did not replace old op: %+v", record)
		}
		if err := groupSignal(t, rig, engine, "undo", "group-undo-second", hash, "command", "o2", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		record = requireRecordState(t, rig.data, "link."+hash, "open", "42")
		if record["data"].(map[string]any)["members"] != float64(9) {
			t.Fatalf("close replacement lost original bookkeeping: %+v", record)
		}
		requireSubjects(t, rig.publisher, "aegis.ticket.closed", 0)
	})
}

func seedGroupMembership(t *testing.T, rig *linkRig, hash string) []string {
	t.Helper()
	rig.seedLink(t, hash, "open", "42", "SRE-40", 42, 3)
	keys := make([]string, 3)
	for alert := 0; alert < len(keys); alert++ {
		keys[alert] = "member." + hash + ".42.record.R." + strconv.Itoa(alert)
		value := []byte(fmt.Sprintf(`{"link":"link.%s","episode":"42","record":"record.R","alert":%d}`, hash, alert))
		if _, err := rig.data.Create(context.Background(), keys[alert], value); err != nil {
			t.Fatal(err)
		}
	}
	return keys
}

func requireGroupMembership(t *testing.T, rig *linkRig, hash string, wantMembers []string, wantCompacted bool) {
	t.Helper()
	gotMembers := rig.data.keys(t, "member.")
	if len(gotMembers) != len(wantMembers) {
		t.Fatalf("member keys = %v, want %v", gotMembers, wantMembers)
	}
	for i := range wantMembers {
		if gotMembers[i] != wantMembers[i] {
			t.Fatalf("member keys = %v, want %v", gotMembers, wantMembers)
		}
	}
	gotCompacted := rig.data.keys(t, "memberc.")
	if !wantCompacted {
		if len(gotCompacted) != 0 {
			t.Fatalf("memberc keys = %v, want none", gotCompacted)
		}
		return
	}
	wantKey := "memberc." + hash + ".42"
	if len(gotCompacted) != 1 || gotCompacted[0] != wantKey {
		t.Fatalf("memberc keys = %v, want [%s]", gotCompacted, wantKey)
	}
	value := rig.data.getJSON(t, wantKey)
	if len(value) != 5 || value["link"] != "link."+hash || value["episode"] != "42" ||
		value["members"] != float64(3) || value["first_seq"] != float64(42) || value["last_seq"] != float64(42) {
		t.Fatalf("compacted value = %+v", value)
	}
}

func TestLNM17_GroupCloseCompaction(t *testing.T) {
	t.Run("undo retains every original member", func(t *testing.T) {
		rig := newLinkRigWithSettings(t, map[string]any{"compact_membership": true})
		hash := aegisRouteHash
		members := seedGroupMembership(t, rig, hash)
		engine := rig.engine(t)
		if err := closeLink(t, rig, engine, "compact-group-close-undo", hash, "command", "SRE-40", "42", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		requireRecordState(t, rig.data, "link."+hash, "closed", "42")
		requireGroupMembership(t, rig, hash, members, false)
		if err := groupSignal(t, rig, engine, "undo", "compact-group-undo", hash, "command", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		requireRecordState(t, rig.data, "link."+hash, "open", "42")
		requireGroupMembership(t, rig, hash, members, false)
	})

	t.Run("final commit compacts the previous membership", func(t *testing.T) {
		rig := newLinkRigWithSettings(t, map[string]any{"compact_membership": true})
		hash := aegisRouteHash
		members := seedGroupMembership(t, rig, hash)
		engine := rig.engine(t)
		if err := closeLink(t, rig, engine, "compact-group-close-commit", hash, "command", "SRE-40", "42", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		requireGroupMembership(t, rig, hash, members, false)
		if err := groupSignal(t, rig, engine, "commit", "compact-group-commit", hash, "command", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		requireRecordState(t, rig.data, "link."+hash, "closed", "42")
		requireGroupMembership(t, rig, hash, nil, true)
	})

	t.Run("newer close does not compact the replaced operation", func(t *testing.T) {
		rig := newLinkRigWithSettings(t, map[string]any{"compact_membership": true})
		hash := aegisRouteHash
		members := seedGroupMembership(t, rig, hash)
		engine := rig.engine(t)
		if err := closeLink(t, rig, engine, "compact-group-close-first", hash, "command", "SRE-40", "42", "o1", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		requireGroupMembership(t, rig, hash, members, false)
		if err := closeLink(t, rig, engine, "compact-group-close-second", hash, "command", "SRE-40", "42", "o2", "yt:8-123"); err != nil {
			t.Fatal(err)
		}
		record := requireRecordState(t, rig.data, "link."+hash, "closed", "42")
		if record["data"].(map[string]any)["group_op"].(map[string]any)["op"] != "o2" {
			t.Fatalf("new close did not replace old op: %+v", record)
		}
		requireGroupMembership(t, rig, hash, members, false)
	})
}
