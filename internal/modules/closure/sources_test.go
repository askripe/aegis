package closure_test

import (
	"testing"
)

// TestCLM6_SourceComesFromTheBody covers the D-31 shape of the closure
// sources: the ING-3 envelope is closed (source stays "youtrack"), so the
// command and reconcile classifications are read from body.source, and the
// legacy envelope origin fallback is gone.
func TestCLM6_SourceComesFromTheBody(t *testing.T) {
	closeSource := func(t *testing.T, hook map[string]any, messageID string) string {
		t.Helper()
		h := newClosureHarness(t)
		h.startKnown(t, "SRE-12", "link.H", "4868")
		h.deliver(t, "aegis.in.youtrack.state", messageID, hook)
		_, command := h.publisher.popCommand(t, "store.get")
		h.answerStoreIndex(t, command, map[string]any{"link": "link.H", "links": []any{"link.H"}})
		publication := h.publisher.pop(t, "aegis.sig.link")
		signal := decodeObject(t, publication.Data)
		if signal["signal"] != "close" || signal["from"] != "closure" {
			t.Fatalf("close step = %#v", signal)
		}
		source, _ := signal["source"].(string)
		return source
	}

	t.Run("reconcile marks itself in body.source", func(t *testing.T) {
		body := resolutionBody("SRE-12", true, int64(1795430400000))
		body["source"] = "reconcile"
		body["by"] = "test"
		if got := closeSource(t, stateHook(body, "aegis", "youtrack"), "reconcile-body-source"); got != "reconcile" {
			t.Fatalf("source = %q, want reconcile", got)
		}
	})

	t.Run("command marks itself in body.source", func(t *testing.T) {
		body := resolutionBody("SRE-12", true, int64(1795430400000))
		body["source"] = "command"
		body["by"] = "ivanov"
		if got := closeSource(t, stateHook(body, "aegis", "youtrack"), "command-body-source"); got != "command" {
			t.Fatalf("source = %q, want command", got)
		}
	})

	t.Run("synthetic hook without body.source stays poll", func(t *testing.T) {
		if got := closeSource(t, stateHook(resolutionBody("SRE-12", true, int64(1795430400000)), "aegis", "youtrack"), "poll-body-source"); got != "poll" {
			t.Fatalf("source = %q, want poll", got)
		}
	})

	t.Run("legacy envelope origin member no longer classifies", func(t *testing.T) {
		hook := stateHook(resolutionBody("SRE-12", true, int64(1795430400000)), "aegis", "youtrack")
		hook["origin"] = "reconcile"
		if got := closeSource(t, hook, "legacy-envelope-origin"); got != "poll" {
			t.Fatalf("source = %q, want poll (envelope origin must be ignored)", got)
		}
	})
}
