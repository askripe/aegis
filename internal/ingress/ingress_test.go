package ingress

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/config"
	"github.com/oklog/ulid/v2"
)

type ingressRoundTripFunc func(*http.Request) (*http.Response, error)

func (f ingressRoundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

// ingressOutboundGuard records outbound HTTP transports and DNS resolutions.
// The subtests that install it are deliberately not parallel because both
// defaults are process-global and are restored by Cleanup.
type ingressOutboundGuard struct {
	mu         sync.Mutex
	violations []string
}

func newIngressOutboundGuard(t *testing.T) *ingressOutboundGuard {
	t.Helper()
	guard := &ingressOutboundGuard{}
	originalTransport := http.DefaultTransport
	http.DefaultTransport = ingressRoundTripFunc(func(request *http.Request) (*http.Response, error) {
		guard.record("http " + request.URL.Host)
		return nil, errors.New("forbidden ingress upstream call: " + request.URL.String())
	})
	originalResolver := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(_ context.Context, network, address string) (net.Conn, error) {
			guard.record("dns " + address)
			return nil, fmt.Errorf("forbidden ingress name resolution: %s", address)
		},
	}
	t.Cleanup(func() {
		http.DefaultTransport = originalTransport
		net.DefaultResolver = originalResolver
	})
	return guard
}

func (g *ingressOutboundGuard) record(where string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.violations = append(g.violations, where)
}

func (g *ingressOutboundGuard) hits() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.violations...)
}

func TestING_1_IngressRoleBoundary(t *testing.T) {
	t.Run("Ingress has no outbound path", func(t *testing.T) {
		guard := newIngressOutboundGuard(t)
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		requests := []struct{ path, body string }{
			{AlertmanagerPath, `{"alerts":[]}`},
			{YouTrackPath, `{"issue":"CBR-1","resolved":true,"changed_at":1}`},
			{CommentPath, `{"issue":"CBR-1","comment_id":"4-1187"}`},
		}
		for _, request := range requests {
			w := performRequest(s, http.MethodPost, request.path, []byte(request.body), nil)
			if w.Code != http.StatusOK {
				t.Fatalf("%s status = %d, body %s", request.path, w.Code, w.Body.String())
			}
		}
		stored, _ := b.snapshot()
		if len(stored) != 3 {
			t.Fatalf("stored hooks = %d, want 3", len(stored))
		}
		if hits := guard.hits(); len(hits) != 0 {
			t.Fatalf("outbound HTTP transports or DNS resolutions = %v, want none", hits)
		}
	})

	t.Run("Ingress instance killed", func(t *testing.T) {
		b := newFakeBus()
		var failed atomic.Bool
		b.hook = func(_ context.Context, p bus.Publication, _ int) (bus.PublishResult, error, bool) {
			if failed.CompareAndSwap(false, true) {
				result := b.persist(p) // acknowledgement was lost with replica A
				return result, errors.New("replica stopped before answer"), true
			}
			return bus.PublishResult{}, nil, false
		}
		a := newTestServer(t, b, noneSources())
		replicaB := newTestServer(t, b, noneSources())
		body := []byte(`{"alerts":[{"status":"firing"}]}`)
		first := performRequest(a, http.MethodPost, AlertmanagerPath, body, nil)
		if first.Code != http.StatusServiceUnavailable {
			t.Fatalf("killed replica status = %d", first.Code)
		}
		retry := performRequest(replicaB, http.MethodPost, AlertmanagerPath, body, nil)
		if retry.Code != http.StatusOK || !strings.Contains(retry.Body.String(), `"duplicate":true`) {
			t.Fatalf("retry = %d %s", retry.Code, retry.Body.String())
		}
		stored, _ := b.snapshot()
		if len(stored) != 1 {
			t.Fatalf("notification copies = %d, want exactly one", len(stored))
		}
	})
}

func TestING_2_HookRoutesAndSubjects(t *testing.T) {
	t.Run("Comment hook", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		w := performRequest(s, http.MethodPost, CommentPath, []byte(`{"issue":"CBR-1","comment_id":"4-1187"}`), nil)
		if w.Code != http.StatusOK {
			t.Fatalf("status = %d: %s", w.Code, w.Body.String())
		}
		stored, _ := b.snapshot()
		if len(stored) != 1 || stored[0].Subject != CommentSubject {
			t.Fatalf("publications = %+v", stored)
		}
	})

	t.Run("No Telegram route", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		for _, path := range []string{"/v1/telegram/aegis_bot", "/v1/telegram/", "/v1/telegram"} {
			w := performRequest(s, http.MethodPost, path, []byte(`{}`), nil)
			if w.Code != http.StatusNotFound {
				t.Errorf("%s status = %d", path, w.Code)
			}
		}
		stored, _ := b.snapshot()
		if len(stored) != 0 {
			t.Fatalf("Telegram published %d hooks", len(stored))
		}
	})

	t.Run("Exact methods paths and enablement", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		for path := range routes {
			for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete, http.MethodPatch} {
				w := performRequest(s, method, path, nil, nil)
				if w.Code != http.StatusMethodNotAllowed || w.Header().Get("Allow") != http.MethodPost {
					t.Errorf("%s %s = %d Allow %q", method, path, w.Code, w.Header().Get("Allow"))
				}
			}
		}
		for _, path := range []string{"/v1/youtrack/comment/", "/v1/youtrack%2fcomment", "/v1/unknown", "/"} {
			w := performRequest(s, http.MethodPost, path, []byte(`{}`), nil)
			if w.Code != http.StatusNotFound {
				t.Errorf("%s = %d, want 404", path, w.Code)
			}
		}
		stored, _ := b.snapshot()
		if len(stored) != 0 {
			t.Fatalf("invalid routes published %d hooks", len(stored))
		}

		disabledBus := newFakeBus()
		disabled := newTestServer(t, disabledBus, map[string]config.SourceConfig{"alertmanager": {AuthKind: "none"}})
		w := performRequest(disabled, http.MethodPost, CommentPath, []byte(`{"issue":"I","comment_id":"C"}`), nil)
		if w.Code != http.StatusNotFound {
			t.Fatalf("disabled source = %d, want 404", w.Code)
		}
	})

	t.Run("Every route publishes its exact subject", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		cases := []struct{ path, body, subject string }{
			{AlertmanagerPath, `{}`, AlertmanagerSubject},
			{YouTrackPath, `{"issue":"I","resolved":false,"changed_at":7}`, YouTrackSubject},
			{CommentPath, `{"issue":"I","comment_id":"C"}`, CommentSubject},
		}
		for _, tc := range cases {
			if w := performRequest(s, http.MethodPost, tc.path, []byte(tc.body), nil); w.Code != 200 {
				t.Fatalf("%s = %d", tc.path, w.Code)
			}
		}
		stored, _ := b.snapshot()
		for i, tc := range cases {
			if stored[i].Subject != tc.subject {
				t.Errorf("publication %d subject = %q, want %q", i, stored[i].Subject, tc.subject)
			}
		}
	})
}

func TestING_3_HookMessageEnvelope(t *testing.T) {
	t.Run("Envelope of an Alertmanager hook", func(t *testing.T) {
		b := newFakeBus()
		opts := testOptions(noneSources())
		opts.Now = func() time.Time { return time.Date(2026, 11, 24, 10, 0, 0, 123000000, time.UTC) }
		s, err := New(b, opts, nil)
		if err != nil {
			t.Fatal(err)
		}
		body := []byte(` {"receiver":"team","alerts":[{"status":"firing"}],"n":1.0} `)
		w := performRequest(s, http.MethodPost, AlertmanagerPath, body, map[string]string{"X-Secret": "do-not-copy"})
		if w.Code != 200 {
			t.Fatalf("status = %d: %s", w.Code, w.Body.String())
		}
		stored, _ := b.snapshot()
		if len(stored) != 1 {
			t.Fatal("hook not stored")
		}
		envelope := decodeStoredHook(t, stored[0])
		exactKeys(t, stored[0].Data, "v", "kind", "source", "type", "dedup_key", "received_at", "ingress", "principal", "body")
		if envelope.Version != 1 || envelope.Kind != "hook" || envelope.Source != "alertmanager" || envelope.Type != "notification" {
			t.Errorf("envelope identity = %+v", envelope)
		}
		if envelope.ReceivedAt != "2026-11-24T10:00:00.123Z" || envelope.Ingress != "aegis-ingress-7f9c-x2" || envelope.Principal != "none" {
			t.Errorf("envelope metadata = %+v", envelope)
		}
		var gotBody, wantBody any
		_ = json.Unmarshal(envelope.Body, &gotBody)
		_ = json.Unmarshal(body, &wantBody)
		gotCanonical, _ := json.Marshal(gotBody)
		wantCanonical, _ := json.Marshal(wantBody)
		if !bytes.Equal(gotCanonical, wantCanonical) {
			t.Errorf("body changed: %s versus %s", gotCanonical, wantCanonical)
		}
		if stored[0].MsgID != "in:"+envelope.DedupKey {
			t.Errorf("message id = %q, dedup %q", stored[0].MsgID, envelope.DedupKey)
		}
		if bytes.Contains(stored[0].Data, []byte("do-not-copy")) || bytes.Contains(stored[0].Data, []byte("X-Secret")) {
			t.Fatal("request header leaked into envelope")
		}
		if got := stored[0].Headers[HookAtHeader]; got != "1795514400123" {
			t.Errorf("hook acceptance header = %q", got)
		}
		if got := stored[0].Headers[HookSourceHeader]; got != "alertmanager" {
			t.Errorf("hook source header = %q", got)
		}
		if len(stored[0].Headers) != 2 {
			t.Errorf("application headers copied beyond Aegis-Hook-At and Aegis-Hook-Source: %v", stored[0].Headers)
		}
	})

	t.Run("Authenticated principal and YouTrack envelope", func(t *testing.T) {
		b := newFakeBus()
		sources := noneSources()
		sources["youtrack"] = config.SourceConfig{AuthKind: "header", AuthHeader: "X-Aegis-Token", Secrets: map[string]string{"installed-workflow": "secret"}}
		s := newTestServer(t, b, sources)
		w := performRequest(s, http.MethodPost, CommentPath, []byte(`{"issue":"I","comment_id":"C"}`), map[string]string{"X-Aegis-Token": "secret"})
		if w.Code != 200 {
			t.Fatalf("status = %d", w.Code)
		}
		stored, _ := b.snapshot()
		envelope := decodeStoredHook(t, stored[0])
		if envelope.Source != "youtrack" || envelope.Type != "comment" || envelope.Principal != "installed-workflow" {
			t.Fatalf("envelope = %+v", envelope)
		}
		if got := stored[0].Headers[HookSourceHeader]; got != "youtrack" {
			t.Errorf("hook source header = %q", got)
		}
		if bytes.Contains(stored[0].Data, []byte("secret")) {
			t.Fatal("credential leaked into hook")
		}
	})
}

func TestING_4_HookDeduplicationKeys(t *testing.T) {
	t.Run("Same comment through two replicas", func(t *testing.T) {
		b := newFakeBus()
		a, replicaB := newTestServer(t, b, noneSources()), newTestServer(t, b, noneSources())
		body := []byte(`{"issue":"CBR-1","comment_id":"4-1187"}`)
		for _, replica := range []*Server{a, replicaB} {
			if w := performRequest(replica, http.MethodPost, CommentPath, body, nil); w.Code != 200 {
				t.Fatalf("status = %d", w.Code)
			}
		}
		stored, attempts := b.snapshot()
		digest := sha256.Sum256([]byte("4-1187"))
		want := fmt.Sprintf("in:ytc:%x", digest[:20])
		if len(stored) != 1 || len(attempts) != 2 || attempts[0].MsgID != want || attempts[1].MsgID != want {
			t.Fatalf("stored/attempted ids = %+v / %+v, want %s", stored, attempts, want)
		}
	})

	t.Run("Alertmanager repeat after the window", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		body := []byte(`{"b":2e0,"a":1.0}`)
		first := performRequest(s, http.MethodPost, AlertmanagerPath, body, nil)
		b.expireDeduplication() // models four hours, beyond the duplicate window
		second := performRequest(s, http.MethodPost, AlertmanagerPath, body, nil)
		if first.Code != 200 || second.Code != 200 {
			t.Fatal("repeat was not accepted")
		}
		stored, _ := b.snapshot()
		if len(stored) != 2 || stored[0].MsgID != stored[1].MsgID {
			t.Fatalf("post-window repeat = %+v", stored)
		}
		canonical := `{"a":1,"b":2}`
		digest := sha256.Sum256([]byte(canonical))
		if want := fmt.Sprintf("in:am:%x", digest[:20]); stored[0].MsgID != want {
			t.Fatalf("canonical id = %q, want %q", stored[0].MsgID, want)
		}
	})

	t.Run("State hook with the legacy field name", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		body := []byte(`{"issue":"CBR-1","resolved":true,"updated_ms":123}`)
		ids := map[string]bool{}
		for range 2 {
			w := performRequest(s, http.MethodPost, YouTrackPath, body, nil)
			if w.Code != 200 {
				t.Fatalf("legacy status = %d", w.Code)
			}
			stored, _ := b.snapshot()
			envelope := decodeStoredHook(t, stored[len(stored)-1])
			if !strings.HasPrefix(envelope.DedupKey, "yts-req:") {
				t.Fatalf("legacy key = %q", envelope.DedupKey)
			}
			if _, err := ulid.Parse(strings.TrimPrefix(envelope.DedupKey, "yts-req:")); err != nil {
				t.Fatalf("legacy suffix is not ULID: %v", err)
			}
			ids[envelope.DedupKey] = true
		}
		stored, _ := b.snapshot()
		if len(ids) != 2 || len(stored) != 2 {
			t.Fatalf("legacy requests deduplicated: ids %v messages %d", ids, len(stored))
		}
	})

	t.Run("State and comment key vectors", func(t *testing.T) {
		state := StateDedupKey("CBR-1", true, 1700000000000)
		digest := sha256.Sum256([]byte("CBR-1\ntrue\n1700000000000"))
		if want := "yts:" + fmt.Sprintf("%x", digest[:20]); state != want {
			t.Fatalf("state key = %q, want %q", state, want)
		}
		if CommentDedupKey("4-1187") != "ytc:"+hash40("4-1187") {
			t.Fatal("comment framing changed")
		}
	})

	t.Run("Missing and invalid key fields are refused", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		cases := []struct{ path, body string }{
			{YouTrackPath, `{}`}, {YouTrackPath, `{"issue":"I","resolved":true}` + ``},
			{YouTrackPath, `{"issue":1,"resolved":true,"changed_at":1}`},
			{YouTrackPath, `{"issue":"I","resolved":"yes","changed_at":1}`},
			{YouTrackPath, `{"issue":"I","resolved":true,"changed_at":1.0}`},
			{YouTrackPath, `{"issue":"I","resolved":true,"changed_at":"1"}`},
			{CommentPath, `{"issue":"I"}`}, {CommentPath, `{"issue":"I","comment_id":1}`},
			{CommentPath, `[]`},
		}
		for _, tc := range cases {
			w := performRequest(s, http.MethodPost, tc.path, []byte(tc.body), nil)
			// The second case is the deliberate changed_at-free legacy payload.
			if tc.body == `{"issue":"I","resolved":true}` {
				if w.Code != 200 {
					t.Errorf("legacy %s = %d, want 200", tc.body, w.Code)
				}
				continue
			}
			if w.Code != 400 {
				t.Errorf("%s %s = %d, want 400", tc.path, tc.body, w.Code)
			}
		}
		stored, _ := b.snapshot()
		if len(stored) != 1 {
			t.Fatalf("invalid key-field requests produced %d hooks, want only the legacy hook", len(stored))
		}
	})

	t.Run("Non-object state body is published for closure to interpret", func(t *testing.T) {
		// RV-3: a valid non-object JSON value on the state route is published
		// as the same JSON value and interpretation belongs to closure; it has
		// no key fields, so it takes the non-deduplicated request identity.
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		w := performRequest(s, http.MethodPost, YouTrackPath, []byte(`null`), nil)
		if w.Code != 200 {
			t.Fatalf("null state body = %d, want 200", w.Code)
		}
		publications, _ := b.snapshot()
		if len(publications) != 1 {
			t.Fatalf("null state body produced %d publications, want 1", len(publications))
		}
		publication := publications[0]
		if publication.Subject != "aegis.in.youtrack.state" {
			t.Fatalf("subject = %s", publication.Subject)
		}
		if !strings.HasPrefix(publication.MsgID, "in:yts-req:") {
			t.Fatalf("message id = %s, want the request identity", publication.MsgID)
		}
		var envelope struct {
			Body json.RawMessage `json:"body"`
		}
		if err := json.Unmarshal(publication.Data, &envelope); err != nil {
			t.Fatal(err)
		}
		if string(envelope.Body) != "null" {
			t.Fatalf("body = %s, want the same JSON value null", envelope.Body)
		}
		// The comment route keeps refusing non-object bodies.
		w = performRequest(s, http.MethodPost, CommentPath, []byte(`null`), nil)
		if w.Code != 400 {
			t.Fatalf("null comment body = %d, want 400", w.Code)
		}
	})
}

func TestING_5_PublicationDeduplicationWindowAndAnswer(t *testing.T) {
	t.Run("Retry of a published hook", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		body := []byte(`{"alerts":[]}`)
		first := performRequest(s, http.MethodPost, AlertmanagerPath, body, nil)
		second := performRequest(s, http.MethodPost, AlertmanagerPath, body, nil)
		if first.Code != 200 || second.Code != 200 {
			t.Fatalf("responses = %d %d", first.Code, second.Code)
		}
		answer := exactKeys(t, second.Body.Bytes(), "accepted", "duplicate")
		if answer["duplicate"] != true || !strings.HasPrefix(answer["accepted"].(string), "in:am:") {
			t.Fatalf("duplicate answer = %v", answer)
		}
		stored, _ := b.snapshot()
		if len(stored) != 1 {
			t.Fatalf("stored = %d", len(stored))
		}
	})

	t.Run("NATS unavailable", func(t *testing.T) {
		b := newFakeBus()
		var calls atomic.Int32
		b.hook = func(_ context.Context, p bus.Publication, _ int) (bus.PublishResult, error, bool) {
			if calls.Add(1) == 1 {
				result := b.persist(p) // server stored it but the PubAck was lost
				return result, context.DeadlineExceeded, true
			}
			return bus.PublishResult{}, nil, false
		}
		s := newTestServer(t, b, noneSources())
		body := []byte(`{}`)
		first := performRequest(s, http.MethodPost, AlertmanagerPath, body, nil)
		if first.Code != 503 || first.Body.String() != "Service Unavailable\n" {
			t.Fatalf("timeout answer = %d %q", first.Code, first.Body.String())
		}
		second := performRequest(s, http.MethodPost, AlertmanagerPath, body, nil)
		if second.Code != 200 || !strings.Contains(second.Body.String(), `"duplicate":true`) {
			t.Fatalf("retry = %d %s", second.Code, second.Body.String())
		}
		stored, _ := b.snapshot()
		if len(stored) != 1 {
			t.Fatalf("stored after ambiguous timeout = %d", len(stored))
		}
	})

	t.Run("Stream full", func(t *testing.T) {
		b := newFakeBus()
		old := b.persist(bus.Publication{Subject: "aegis.old", MsgID: "old", Data: []byte("keep")})
		if old.Sequence != 1 {
			t.Fatal("failed to seed old message")
		}
		var full atomic.Bool
		full.Store(true)
		b.hook = func(_ context.Context, _ bus.Publication, _ int) (bus.PublishResult, error, bool) {
			if full.Load() {
				return bus.PublishResult{}, bus.ErrStreamFull, true
			}
			return bus.PublishResult{}, nil, false
		}
		s := newTestServer(t, b, noneSources())
		w := performRequest(s, http.MethodPost, AlertmanagerPath, []byte(`{}`), nil)
		if w.Code != 503 || w.Body.String() != "Service Unavailable\n" {
			t.Fatalf("full answer = %d %q", w.Code, w.Body.String())
		}
		stored, _ := b.snapshot()
		if len(stored) != 1 || string(stored[0].Data) != "keep" {
			t.Fatalf("discard-new removed old data: %+v", stored)
		}
		full.Store(false)
		retry := performRequest(s, http.MethodPost, AlertmanagerPath, []byte(`{}`), nil)
		if retry.Code != 200 {
			t.Fatalf("retry after space = %d", retry.Code)
		}
		stored, _ = b.snapshot()
		if len(stored) != 2 || string(stored[0].Data) != "keep" {
			t.Fatalf("recovery publications = %+v", stored)
		}
	})
}

func TestING_6_PerSourceAuthentication(t *testing.T) {
	t.Run("Wrong secret", func(t *testing.T) {
		b := newFakeBus()
		sources := noneSources()
		sources["youtrack"] = config.SourceConfig{AuthKind: "header", AuthHeader: "X-Aegis-Token", Secrets: map[string]string{"workflow": "right"}}
		s := newTestServer(t, b, sources)
		w := performRequest(s, http.MethodPost, CommentPath, []byte(`{"issue":"I","comment_id":"C"}`), map[string]string{"X-Aegis-Token": "wrong"})
		if w.Code != 401 || w.Body.String() != "Unauthorized\n" {
			t.Fatalf("wrong secret = %d %q", w.Code, w.Body.String())
		}
		stored, _ := b.snapshot()
		if len(stored) != 0 {
			t.Fatal("unauthenticated hook was published")
		}
	})

	t.Run("Bearer header basic and named principals", func(t *testing.T) {
		cases := []struct {
			name, kind, header, secret, principal string
			basic                                 bool
		}{
			{"bearer first", "bearer", "Authorization", "Bearer one", "one", false},
			{"bearer second", "bearer", "Authorization", "Bearer two", "two", false},
			{"header", "header", "X-Aegis-Token", "two", "two", false},
			{"basic", "basic", "", "two", "two", true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				b := newFakeBus()
				sources := noneSources()
				sources["youtrack"] = config.SourceConfig{AuthKind: tc.kind, AuthHeader: "X-Aegis-Token", Secrets: map[string]string{"one": "one", "two": "two"}}
				s := newTestServer(t, b, sources)
				r := httptest.NewRequest(http.MethodPost, CommentPath, strings.NewReader(`{"issue":"I","comment_id":"C"}`))
				if tc.basic {
					r.SetBasicAuth(tc.principal, tc.secret)
				} else {
					r.Header.Set(tc.header, tc.secret)
				}
				w := httptest.NewRecorder()
				s.ServeHTTP(w, r)
				if w.Code != 200 {
					t.Fatalf("status = %d: %s", w.Code, w.Body.String())
				}
				stored, _ := b.snapshot()
				if got := decodeStoredHook(t, stored[0]).Principal; got != tc.principal {
					t.Fatalf("principal = %q, want %q", got, tc.principal)
				}
			})
		}
	})

	t.Run("Explicit none and malformed credentials", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		if w := performRequest(s, http.MethodPost, AlertmanagerPath, []byte(`{}`), nil); w.Code != 200 {
			t.Fatalf("explicit none = %d", w.Code)
		}
		sources := noneSources()
		sources["alertmanager"] = config.SourceConfig{AuthKind: "bearer", Secrets: map[string]string{"p": "secret"}}
		secured := newTestServer(t, newFakeBus(), sources)
		for _, authorization := range []string{"", "secret", "Basic c2VjcmV0", "Bearer wrong"} {
			w := performRequest(secured, http.MethodPost, AlertmanagerPath, []byte(`{}`), map[string]string{"Authorization": authorization})
			if w.Code != 401 {
				t.Errorf("Authorization %q = %d", authorization, w.Code)
			}
		}
		if _, err := New(newFakeBus(), Options{InstanceID: "i", Sources: map[string]config.SourceConfig{"alertmanager": {AuthKind: "none"}, "youtrack": {AuthKind: "bearer"}}}, nil); err == nil {
			t.Fatal("authenticated source without secret was accepted")
		}
	})
}

func TestING_7_BodyLimitsAndValidation(t *testing.T) {
	t.Run("Server at the NATS default payload", func(t *testing.T) {
		b := newFakeBus()
		opts := testOptions(noneSources())
		opts.MaxPayload = 1 << 20
		s, err := New(b, opts, nil)
		if err != nil {
			t.Fatal(err)
		}
		body := []byte(`"` + strings.Repeat("x", (2<<20)-2) + `"`)
		w := performRequest(s, http.MethodPost, AlertmanagerPath, body, nil)
		if w.Code != 413 {
			t.Fatalf("2 MiB at 1 MiB max_payload = %d", w.Code)
		}
		stored, _ := b.snapshot()
		if len(stored) != 0 {
			t.Fatal("oversized body was published")
		}
		if limit, _ := s.EffectiveBodyLimit("alertmanager"); limit != (1<<20)-(16<<10) {
			t.Fatalf("effective limit = %d", limit)
		}
	})

	t.Run("Startup logs the effective body limit per source", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			maxPayload int64
			sources    map[string]config.SourceConfig
			want       map[string]float64
		}{
			// 4 MiB default max_body capped at 1 MiB - 16 KiB = 1032192.
			{"default payload", 1 << 20, noneSources(), map[string]float64{"alertmanager": 1032192, "youtrack": 1032192}},
			// A configured max_body below the server limit stays; a disabled
			// source logs nothing.
			{"configured max_body", 8 << 20, map[string]config.SourceConfig{"alertmanager": {AuthKind: "none", MaxBody: 64}}, map[string]float64{"alertmanager": 64}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var logs bytes.Buffer
				opts := testOptions(tc.sources)
				opts.MaxPayload = tc.maxPayload
				if _, err := New(newFakeBus(), opts, slog.New(slog.NewJSONHandler(&logs, nil))); err != nil {
					t.Fatal(err)
				}
				got := map[string]float64{}
				for _, line := range bytes.Split(bytes.TrimSpace(logs.Bytes()), []byte("\n")) {
					var record map[string]any
					if err := json.Unmarshal(line, &record); err != nil {
						t.Fatalf("log line %q: %v", line, err)
					}
					if record["msg"] != "body limit" {
						continue
					}
					source, _ := record["source"].(string)
					if record["level"] != "INFO" {
						t.Fatalf("body limit record level = %v: %s", record["level"], line)
					}
					if _, seen := got[source]; seen {
						t.Fatalf("second body limit record for %s: %s", source, logs.String())
					}
					effective, ok := record["effective"].(float64)
					if !ok {
						t.Fatalf("body limit record without numeric effective: %s", line)
					}
					got[source] = effective
				}
				if fmt.Sprint(got) != fmt.Sprint(tc.want) {
					t.Fatalf("body limit records = %v, want %v\n%s", got, tc.want, logs.String())
				}
			})
		}
	})

	t.Run("Server raised in the rollout", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		body := []byte(`"` + strings.Repeat("x", (2<<20)-2) + `"`)
		w := performRequest(s, http.MethodPost, AlertmanagerPath, body, nil)
		if w.Code != 200 {
			t.Fatalf("2 MiB at 8 MiB max_payload = %d: %s", w.Code, w.Body.String())
		}
		stored, _ := b.snapshot()
		if len(stored) != 1 {
			t.Fatal("raised-payload hook not published")
		}
	})

	t.Run("Alertmanager body without alerts", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		w := performRequest(s, http.MethodPost, AlertmanagerPath, []byte(`{"receiver":"team"}`), nil)
		if w.Code != 200 {
			t.Fatalf("domain-valid object without alerts = %d", w.Code)
		}
	})

	t.Run("Effective body limit boundaries", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			size int
			want int
		}{{"at limit", 64, 200}, {"one over", 65, 413}} {
			t.Run(tc.name, func(t *testing.T) {
				b := newFakeBus()
				sources := noneSources()
				sources["alertmanager"] = config.SourceConfig{AuthKind: "none", MaxBody: 64}
				s := newTestServer(t, b, sources)
				body := []byte(`{"x":"` + strings.Repeat("a", tc.size-8) + `"}`)
				if len(body) != tc.size {
					t.Fatal("bad test body size")
				}
				if w := performRequest(s, http.MethodPost, AlertmanagerPath, body, nil); w.Code != tc.want {
					t.Fatalf("size %d = %d, want %d", tc.size, w.Code, tc.want)
				}
			})
		}
	})

	t.Run("Encoded hook payload boundary", func(t *testing.T) {
		b := newFakeBus()
		opts := testOptions(noneSources())
		opts.MaxPayload = 100000
		s, err := New(b, opts, nil)
		if err != nil {
			t.Fatal(err)
		}
		body := []byte(`"` + strings.Repeat("x", 80000-2) + `"`)
		if int64(len(body)) >= opts.MaxPayload-payloadReserve {
			t.Fatal("test body must pass raw body limit")
		}
		headers := map[string]string{
			"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
			"tracestate":  strings.Repeat("v", 30000),
		}
		if w := performRequest(s, http.MethodPost, AlertmanagerPath, body, headers); w.Code != 413 {
			t.Fatalf("encoded oversized message = %d, want 413", w.Code)
		}
		stored, _ := b.snapshot()
		if len(stored) != 0 {
			t.Fatal("oversized encoded message published")
		}
	})

	t.Run("Unreadable invalid UTF8 JSON and BOM", func(t *testing.T) {
		b := newFakeBus()
		s := newTestServer(t, b, noneSources())
		cases := []struct {
			name string
			body []byte
			read bool
		}{{"read error", nil, true}, {"utf8", []byte{'"', 0xff, '"'}, false}, {"json", []byte(`{"x":`), false}, {"bom", append([]byte{0xef, 0xbb, 0xbf}, []byte(`{}`)...), false}}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var w *httptest.ResponseRecorder
				if tc.read {
					w = requestWithReader(s, AlertmanagerPath, failingReader{err: errReadFailed})
				} else {
					w = performRequest(s, http.MethodPost, AlertmanagerPath, tc.body, nil)
				}
				if w.Code != 400 {
					t.Fatalf("status = %d, want 400", w.Code)
				}
			})
		}
		stored, _ := b.snapshot()
		if len(stored) != 0 {
			t.Fatal("invalid input produced state")
		}
	})
}

func TestING_8_ReadinessAndGracefulStop(t *testing.T) {
	t.Run("Readiness follows NATS stream while liveness is independent", func(t *testing.T) {
		b := newFakeBus()
		var unavailable atomic.Bool
		b.saturation = func(ctx context.Context) (bus.Saturation, error) {
			if unavailable.Load() {
				return bus.Saturation{}, errors.New("stream unavailable")
			}
			return bus.Saturation{}, nil
		}
		s := newTestServer(t, b, noneSources())
		if w := performRequest(s, http.MethodGet, "/readyz", nil, nil); w.Code != 200 {
			t.Fatalf("initial ready = %d", w.Code)
		}
		unavailable.Store(true)
		if w := performRequest(s, http.MethodGet, "/readyz", nil, nil); w.Code != 503 {
			t.Fatalf("outage ready = %d", w.Code)
		}
		if w := performRequest(s, http.MethodGet, "/livez", nil, nil); w.Code != 200 {
			t.Fatalf("liveness = %d", w.Code)
		}
		unavailable.Store(false)
		if w := performRequest(s, http.MethodGet, "/readyz", nil, nil); w.Code != 200 {
			t.Fatalf("recovered ready = %d", w.Code)
		}
	})

	t.Run("Rolling restart", func(t *testing.T) {
		b := newFakeBus()
		started := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		b.hook = func(ctx context.Context, _ bus.Publication, _ int) (bus.PublishResult, error, bool) {
			once.Do(func() { close(started) })
			select {
			case <-release:
				return bus.PublishResult{}, nil, false
			case <-ctx.Done():
				return bus.PublishResult{}, ctx.Err(), true
			}
		}
		opts := testOptions(noneSources())
		opts.Drain = 30 * time.Millisecond
		s, err := New(b, opts, nil)
		if err != nil {
			t.Fatal(err)
		}
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		serveResult := make(chan error, 1)
		go func() { serveResult <- s.Serve(listener) }()
		client := &http.Client{Timeout: 3 * time.Second}
		url := "http://" + listener.Addr().String()
		s.BeginDrain()
		ready, err := client.Get(url + "/readyz")
		if err != nil || ready.StatusCode != 503 {
			t.Fatalf("draining readiness = %v %v", ready, err)
		}
		_ = ready.Body.Close()
		answer := make(chan error, 1)
		go func() {
			response, err := client.Post(url+AlertmanagerPath, "application/json", strings.NewReader(`{"alerts":[]}`))
			if err != nil {
				answer <- err
				return
			}
			defer response.Body.Close()
			if response.StatusCode != 200 {
				answer <- fmt.Errorf("status %d", response.StatusCode)
				return
			}
			answer <- nil
		}()
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("request accepted after readiness false was not handled")
		}
		shutdownResult := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			shutdownResult <- s.Shutdown(ctx)
		}()
		time.Sleep(60 * time.Millisecond) // beyond drain; publication is still in flight
		close(release)
		if err := <-answer; err != nil {
			t.Fatalf("in-flight request reset or failed: %v", err)
		}
		if err := <-shutdownResult; err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
		if err := <-serveResult; !errors.Is(err, http.ErrServerClosed) {
			t.Fatalf("Serve = %v", err)
		}
		stored, _ := b.snapshot()
		if len(stored) != 1 {
			t.Fatalf("hooks lost during drain: %d", len(stored))
		}
		if _, err := client.Post(url+AlertmanagerPath, "application/json", strings.NewReader(`{}`)); err == nil {
			t.Fatal("listener still accepts after shutdown")
		}
	})
}

func TestING_11_IngressOutcomeRecords(t *testing.T) {
	t.Run("Duplicate logged", func(t *testing.T) {
		var output bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&output, nil))
		b := newFakeBus()
		s, err := New(b, testOptions(noneSources()), logger)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			performRequest(s, http.MethodPost, AlertmanagerPath, []byte(`{}`), nil)
		}
		lines := strings.Split(strings.TrimSpace(output.String()), "\n")
		found := false
		for _, line := range lines {
			var record map[string]any
			if json.Unmarshal([]byte(line), &record) != nil {
				continue
			}
			if record["msg"] == "hook published" && record["duplicate"] == true {
				found = true
				for _, key := range []string{"source", "type", "dedup_key", "sequence"} {
					if _, ok := record[key]; !ok {
						t.Errorf("published log lacks %s: %v", key, record)
					}
				}
			}
		}
		if !found {
			t.Fatalf("no duplicate INFO record: %s", output.String())
		}
	})

	t.Run("Refusals failures and redaction", func(t *testing.T) {
		var output bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&output, nil))
		b := newFakeBus()
		sources := noneSources()
		sources["alertmanager"] = config.SourceConfig{AuthKind: "none", MaxBody: 16}
		sources["youtrack"] = config.SourceConfig{AuthKind: "header", AuthHeader: "X-Aegis-Token", Secrets: map[string]string{"workflow": "very-secret-value"}}
		s, err := New(b, testOptions(sources), logger)
		if err != nil {
			t.Fatal(err)
		}
		performRequest(s, http.MethodPost, CommentPath, []byte(`{"issue":"I","comment_id":"private-body"}`), map[string]string{"X-Aegis-Token": "wrong-secret"})
		performRequest(s, http.MethodPost, AlertmanagerPath, []byte(`{"private-body":`), nil)
		performRequest(s, http.MethodPost, "/v1/unknown", []byte(`{}`), nil)
		performRequest(s, http.MethodGet, AlertmanagerPath, nil, nil)
		performRequest(s, http.MethodPost, AlertmanagerPath, []byte(`{"x":"`+strings.Repeat("a", 20)+`"}`), nil)
		b.hook = func(context.Context, bus.Publication, int) (bus.PublishResult, error, bool) {
			return bus.PublishResult{}, bus.ErrStreamFull, true
		}
		performRequest(s, http.MethodPost, AlertmanagerPath, []byte(`{}`), nil)
		logText := output.String()
		for _, forbidden := range []string{"very-secret-value", "wrong-secret", "private-body"} {
			if strings.Contains(logText, forbidden) {
				t.Errorf("log contains %q: %s", forbidden, logText)
			}
		}
		for _, fragment := range []string{`"msg":"webhook refused"`, `"status":401`, `"status":400`, `"status":404`, `"status":405`, `"status":413`, `"msg":"hook publish failed"`, `"error_class":"stream_full"`, `"msg":"source unauthenticated"`} {
			if !strings.Contains(logText, fragment) {
				t.Errorf("log lacks %s: %s", fragment, logText)
			}
		}
	})
}
