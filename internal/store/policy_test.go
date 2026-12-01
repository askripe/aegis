package store

import (
	"errors"
	"testing"
)

func TestIF14KeyPolicies(t *testing.T) {
	for _, tc := range []struct {
		kind      string
		allowed   []string
		forbidden []string
	}{
		{KindData, []string{"link.H", "member.H.1.R.0", "memberc.H.1", "ticket.DEMO-1", "tkr.H.1"}, []string{"", "link.", "tkx.H.1", "proc.link.1", "rl.x"}},
		{KindRecords, []string{"record.01ABC"}, []string{"link.H", "record.", "proc.link.1"}},
		{KindProc, []string{"proc.link.1"}, []string{"link.H", "proc."}},
		{KindEffects, []string{"done.c", "sent.c", "mark.h", "defer.c", "pre.c", "cancel.c", "bridge.cmd-1.1"}, []string{"rl.x", "done.", "other.c"}},
		{KindOutbox, []string{"ticket.1", "reconcile.report-2"}, []string{"ticket", "", ".ticket.", ".ticket.1", "ticket.1.", "ticket..1"}},
		{KindTimers, []string{"t.1", "cron.link.daily"}, []string{"scheduler", "t.", "other.1"}},
		{KindLocks, []string{"scheduler", "outbox-sweep", "yt.DEMO-1", "ytc.abcdef"}, []string{"yt.", "other", "scheduler.1"}},
		{KindRate, []string{"rl.youtrack.write"}, []string{"rl.", "defer.c"}},
		{KindRegistry, []string{"eff.youtrack.one", "mod.link.two"}, []string{"eff.", "proc.link.1"}},
		{KindCatalog, []string{"manifest.youtrack", "module.link", "reg.youtrack.ticket", "halt.link"}, []string{"manifest.", "eff.youtrack.one"}},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			policy, ok := PolicyForKind(tc.kind)
			if !ok {
				t.Fatalf("PolicyForKind(%s) missing", tc.kind)
			}
			for _, key := range tc.allowed {
				if err := policy.CheckKey(key); err != nil {
					t.Errorf("allowed key %q: %v", key, err)
				}
			}
			for _, key := range tc.forbidden {
				if err := policy.CheckKey(key); !errors.Is(err, ErrKeyNotAllowed) {
					t.Errorf("forbidden key %q: %v, want ErrKeyNotAllowed", key, err)
				}
			}
		})
	}
	if _, ok := PolicyForKind("unknown"); ok {
		t.Fatal("unknown store kind received a policy")
	}
	policy, _ := PolicyForKind(KindData)
	for _, tc := range []struct {
		key        string
		createOnly bool
		membership bool
	}{
		{"member.H.1.R.0", true, true},
		{"memberc.H.1", true, true},
		{"link.H", false, false},
		{"member", false, false},
		{"memberx.H", false, false},
	} {
		if got := policy.CreateOnlyKey(tc.key); got != tc.createOnly {
			t.Errorf("CreateOnlyKey(%q) = %v, want %v", tc.key, got, tc.createOnly)
		}
		if got := MembershipKey(tc.key); got != tc.membership {
			t.Errorf("MembershipKey(%q) = %v, want %v", tc.key, got, tc.membership)
		}
	}
}
