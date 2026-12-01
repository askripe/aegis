package ingress

import (
	"net/http"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/config"
)

// rv23Sources is the production-like source set of the state-hook route: the
// youtrack source is enabled behind a named header credential, exactly as the
// installed workflow reaches ingress (RV-23). The secret is a made-up test
// literal, not a real credential.
func rv23Sources() map[string]config.SourceConfig {
	return map[string]config.SourceConfig{
		"youtrack": {AuthKind: "header", AuthHeader: "X-Aegis-Token", Secrets: map[string]string{"installed-workflow": "rv23-workflow-secret"}},
	}
}

// TestRV23_StateHookAuthentication drives the RV-23 scenarios through the real
// ingress handler with the loopback bus double: a state hook with a wrong
// credential is refused and nothing reaches aegis.in.youtrack.state, and an
// authenticated workflow hook is published on aegis.in.youtrack.state, never
// on the removed v1 subject aegis.youtrack.
func TestRV23_StateHookAuthentication(t *testing.T) {
	t.Run("Unauthenticated hook", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, rv23Sources())
		body := []byte(`{"issue":"DEMO-1","resolved":true,"changed_at":1700000000000}`)
		for _, headers := range []map[string]string{
			{"X-Aegis-Token": "wrong-secret"},
			{"X-Aegis-Token": ""},
			{"Authorization": "Bearer rv23-workflow-secret"},
		} {
			w := performRequest(s, http.MethodPost, YouTrackPath, body, headers)
			if w.Code != http.StatusUnauthorized || w.Body.String() != "Unauthorized\n" {
				t.Fatalf("wrong credential %v = %d %q", headers, w.Code, w.Body.String())
			}
		}
		stored, attempts := b.snapshot()
		if len(stored) != 0 || len(attempts) != 0 {
			t.Fatalf("unauthenticated hook produced %d stored and %d attempted publications", len(stored), len(attempts))
		}
		for _, publication := range stored {
			if publication.Subject == YouTrackSubject {
				t.Fatalf("unauthenticated hook reached %s", YouTrackSubject)
			}
		}
	})

	t.Run("Authenticated hook uses the state subject not the core route", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, rv23Sources())
		body := []byte(`{"issue":"DEMO-1","resolved":true,"changed_at":1700000000000}`)
		w := performRequest(s, http.MethodPost, YouTrackPath, body, map[string]string{"X-Aegis-Token": "rv23-workflow-secret"})
		if w.Code != http.StatusOK {
			t.Fatalf("authenticated hook = %d: %s", w.Code, w.Body.String())
		}
		stored, _ := b.snapshot()
		if len(stored) != 1 {
			t.Fatalf("authenticated hook stored %d publications, want one", len(stored))
		}
		if stored[0].Subject != YouTrackSubject {
			t.Fatalf("publication subject = %s, want %s", stored[0].Subject, YouTrackSubject)
		}
		if stored[0].Subject == "aegis.youtrack" {
			t.Fatal("ingress published on the removed v1 core subject")
		}
		envelope := decodeStoredHook(t, stored[0])
		if envelope.Source != "youtrack" || envelope.Type != "state" || envelope.Principal != "installed-workflow" {
			t.Fatalf("envelope = %+v", envelope)
		}
		if envelope.Body == nil || string(envelope.Body) != string(body) {
			t.Fatalf("body = %s, want %s", envelope.Body, body)
		}
		if !strings.HasPrefix(envelope.DedupKey, "yts:") {
			t.Fatalf("dedup key = %q, want the yts state key", envelope.DedupKey)
		}
	})
}
