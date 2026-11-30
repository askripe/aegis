package amhandler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/store"
	"github.com/oklog/ulid/v2"
)

var keyRe = regexp.MustCompile(`^record\.[0-9A-HJKMNP-TV-Z]{26}$`)

// storedValue decodes a record value and fails unless it has exactly the four
// fields of the stored record schema.
func storedValue(t *testing.T, raw []byte) (id string, receivedAt time.Time, path string, body json.RawMessage) {
	t.Helper()
	if !json.Valid(raw) {
		t.Fatalf("record value is not valid JSON: %q", raw)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("record value %q: %v", raw, err)
	}
	var names []string
	for k := range fields {
		names = append(names, k)
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"body", "id", "path", "received_at"}) {
		t.Fatalf("record value fields %v, want exactly id, received_at, path, body", names)
	}
	var v struct {
		ID         string `json:"id"`
		ReceivedAt string `json:"received_at"`
		Path       string `json:"path"`
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	ts, err := time.Parse(time.RFC3339Nano, v.ReceivedAt)
	if err != nil || !strings.HasSuffix(v.ReceivedAt, "Z") || ts.Format(time.RFC3339Nano) != v.ReceivedAt {
		t.Fatalf("received_at %q is not Go's RFC 3339 form in UTC: %v", v.ReceivedAt, err)
	}
	return v.ID, ts, v.Path, fields["body"]
}

// jsonEqual reports whether a and b hold the same JSON value.
func jsonEqual(t *testing.T, a, b []byte) bool {
	t.Helper()
	var x, y any
	if err := json.Unmarshal(a, &x); err != nil {
		t.Fatalf("%q: %v", a, err)
	}
	if err := json.Unmarshal(b, &y); err != nil {
		t.Fatalf("%q: %v", b, err)
	}
	return reflect.DeepEqual(x, y)
}

type answerBody struct {
	Record string   `json:"record"`
	Events []uint64 `json:"events"`
}

// postOK posts body to the webhook path and returns the decoded 200 answer and its raw body.
func postOK(t *testing.T, e *env, body string, hdr map[string]string) (answerBody, string) {
	t.Helper()
	if hdr == nil {
		hdr = map[string]string{"Content-Type": "application/json"}
	}
	status, h, raw := e.do(t, http.MethodPost, Path, body, hdr)
	if status != http.StatusOK {
		t.Fatalf("status %d (%q), want 200", status, raw)
	}
	if ct := h.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("200 answer has Content-Type %q", ct)
	}
	var a answerBody
	if err := json.Unmarshal([]byte(raw), &a); err != nil {
		t.Fatalf("200 body %q: %v", raw, err)
	}
	return a, raw
}

// TestHandler verifies accepted-ingestion persistence, event fan-out, failure
// ordering, response mapping, and the shared route boundary.
// See openspec/specs/ingestion/spec.md, MOD-3, MOD-4, MOD-7, MOD-8, MOD-9, MOD-10, MOD-11, MOD-18, MOD-19, MOD-20 and MOD-21.
// See openspec/specs/process-lifecycle/spec.md, IF-19.
func TestAlertmanagerHandler(t *testing.T) {
	t.Run("key_and_ulid", func(t *testing.T) {
		e := newEnv(t)
		before := time.Now()
		a1, _ := postOK(t, e, alerts(1), nil)
		a2, _ := postOK(t, e, alerts(1), nil)
		after := time.Now()
		for _, a := range []answerBody{a1, a2} {
			if !keyRe.MatchString(a.Record) {
				t.Fatalf("key %q does not match %s", a.Record, keyRe)
			}
		}
		if a1.Record == a2.Record {
			t.Fatalf("two webhooks got the same key %s", a1.Record)
		}
		creates := e.calls.of("create")
		if len(creates) != 2 {
			t.Fatalf("%d creates, want 2", len(creates))
		}
		for i, c := range creates {
			if c.key != []string{a1.Record, a2.Record}[i] {
				t.Fatalf("create %d key %s, answer key %s", i, c.key, []string{a1.Record, a2.Record}[i])
			}
			id, receivedAt, _, _ := storedValue(t, c.data)
			if c.key != KeyPrefix+id {
				t.Fatalf("value id %q does not repeat the key %q", id, c.key)
			}
			u, err := ulid.ParseStrict(id)
			if err != nil {
				t.Fatalf("id %q is not a ULID: %v", id, err)
			}
			// The 48-bit timestamp is the receive time in milliseconds.
			if int64(u.Time()) != receivedAt.UnixMilli() {
				t.Fatalf("ULID time %d ms, received_at %d ms", u.Time(), receivedAt.UnixMilli())
			}
			if receivedAt.Before(before.Truncate(time.Millisecond)) || receivedAt.After(after) {
				t.Fatalf("received_at %s outside the request window %s..%s", receivedAt, before, after)
			}
			// 80 random bits: not all zero, and different between the two ids.
			if bytes.Equal(u.Entropy(), make([]byte, 10)) {
				t.Fatalf("ULID %s has zero entropy", id)
			}
		}
		u1, _ := ulid.ParseStrict(strings.TrimPrefix(a1.Record, KeyPrefix))
		u2, _ := ulid.ParseStrict(strings.TrimPrefix(a2.Record, KeyPrefix))
		if bytes.Equal(u1.Entropy(), u2.Entropy()) {
			t.Fatal("two ids share their random bits")
		}
	})

	t.Run("value_fields_body_no_header", func(t *testing.T) {
		e := newEnv(t)
		body := "{\n  \"version\": \"4\",\n  \"alerts\": [ {\"labels\": {\"a\": \"" + bodyMarker + "\"}} ]\n}"
		a, _ := postOK(t, e, body, map[string]string{"Content-Type": "application/json", "X-Test-Header": headerMarker, "Authorization": "Basic " + headerMarker})
		c := e.calls.of("create")[0]
		id, _, path, stored := storedValue(t, c.data)
		if a.Record != KeyPrefix+id || path != Path {
			t.Fatalf("id %q path %q, want key %s and path %s", id, path, a.Record, Path)
		}
		if !jsonEqual(t, stored, []byte(body)) {
			t.Fatalf("stored body %s is not JSON-equal to the request %s", stored, body)
		}
		if bytes.Contains(c.data, []byte(headerMarker)) || bytes.Contains(c.data, []byte("X-Test-Header")) {
			t.Fatalf("the record keeps a header: %s", c.data)
		}
	})

	for _, tc := range []struct{ name, body string }{
		{"alerts_absent", `{"version":"4","status":"firing"}`},
		{"alerts_null", `{"alerts":null}`},
		{"alerts_string", `{"alerts":"x"}`},
		{"alerts_object", `{"alerts":{"0":{}}}`},
		{"alerts_number", `{"alerts":3}`},
		{"not_object_array", `[{"alerts":[1,2]}]`},
		{"not_object_string", `"alerts"`},
		{"not_object_number", `42`},
		{"not_object_null", `null`},
		{"alerts_empty", `{"alerts":[]}`},
	} {
		t.Run("zero_alerts_"+tc.name, func(t *testing.T) {
			e := newEnv(t)
			a, raw := postOK(t, e, tc.body, nil)
			if n := len(e.calls.of("create")); n != 1 {
				t.Fatalf("%d creates, want 1 record", n)
			}
			if n := len(e.calls.of("publish")); n != 0 {
				t.Fatalf("%d publishes, want none", n)
			}
			if !strings.Contains(raw, `"events":[]`) || a.Events == nil || len(a.Events) != 0 {
				t.Fatalf("200 body %s, want events []", raw)
			}
			_, _, _, stored := storedValue(t, e.calls.of("create")[0].data)
			if !jsonEqual(t, stored, []byte(tc.body)) {
				t.Fatalf("stored body %s, want %s", stored, tc.body)
			}
		})
	}

	t.Run("n_alerts_in_order_after_record", func(t *testing.T) {
		e := newEnv(t)
		a, raw := postOK(t, e, alerts(3), nil)
		got := e.calls.list()
		if len(got) != 4 || got[0].kind != "create" {
			t.Fatalf("calls %+v, want the record write then 3 publishes", got)
		}
		id := strings.TrimPrefix(a.Record, KeyPrefix)
		for i, p := range got[1:] {
			if p.kind != "publish" || p.key != Subject {
				t.Fatalf("call %d = %s on %s, want a publish on %s", i+1, p.kind, p.key, Subject)
			}
			if want := "alertmanager:" + id + ":" + strconv.Itoa(i); p.msgID != want {
				t.Fatalf("publish %d msgID %q, want %q", i, p.msgID, want)
			}
			var ev map[string]any
			if err := json.Unmarshal(p.data, &ev); err != nil || len(ev) != 2 || ev["record"] != a.Record || ev["alert"] != float64(i) {
				t.Fatalf("publish %d payload %s, want {record:%s, alert:%d}", i, p.data, a.Record, i)
			}
			if p.started.Before(got[i].ended) {
				t.Fatalf("publish %d started before the previous call ended", i)
			}
		}
		if !slices.Equal(a.Events, []uint64{100, 101, 102}) {
			t.Fatalf("events %v, want the sequences 100, 101, 102 in index order (body %s)", a.Events, raw)
		}
		stored := logcheck.Find(e.log.String(), "webhook stored")
		if len(stored) != 1 || stored[0].String("status") != "200" || stored[0].String("record") != a.Record ||
			stored[0].String("alerts") != "3" || stored[0].String("events") != "[100,101,102]" {
			t.Fatalf("webhook stored lines %v", stored)
		}
	})

	t.Run("collision_once_then_new_id", func(t *testing.T) {
		e := newEnv(t)
		e.store.create = func(_ context.Context, n int, _ string) error {
			if n == 1 {
				return fmt.Errorf("fake: %w", store.ErrExists)
			}
			return nil
		}
		a, _ := postOK(t, e, alerts(1), nil)
		creates := e.calls.of("create")
		if len(creates) != 2 || creates[0].key == creates[1].key || creates[1].key != a.Record {
			t.Fatalf("creates %v / answer %s: want a second create under a new key", creates, a.Record)
		}
		if n := len(e.calls.of("publish")); n != 1 {
			t.Fatalf("%d publishes, want 1", n)
		}
	})

	t.Run("collision_twice_500", func(t *testing.T) {
		e := newEnv(t)
		e.store.create = func(context.Context, int, string) error { return fmt.Errorf("fake: %w", store.ErrExists) }
		status, h, body := e.do(t, http.MethodPost, Path, alerts(1), nil)
		wantPlain(t, status, h, body, http.StatusInternalServerError)
		if n := len(e.calls.of("create")); n != 2 {
			t.Fatalf("%d creates, want 2 (one new id only)", n)
		}
		if n := len(e.calls.of("publish")); n != 0 {
			t.Fatalf("%d publishes after a failed record write", n)
		}
	})

	t.Run("store_failure_500", func(t *testing.T) {
		e := newEnv(t)
		e.store.create = func(context.Context, int, string) error { return errors.New("fake: nats unreachable") }
		status, h, body := e.do(t, http.MethodPost, Path, alerts(2), nil)
		wantPlain(t, status, h, body, http.StatusInternalServerError)
		if n := len(e.calls.of("publish")); n != 0 {
			t.Fatalf("%d publishes after a failed record write", n)
		}
	})

	t.Run("publish_failure_at_second_event", func(t *testing.T) {
		e := newEnv(t)
		e.bus.publish = func(_ context.Context, n int) error {
			if n == 2 {
				return errors.New("fake: no ack")
			}
			return nil
		}
		status, h, body := e.do(t, http.MethodPost, Path, alerts(3), nil)
		wantPlain(t, status, h, body, http.StatusInternalServerError)
		if n := len(e.calls.of("publish")); n != 2 {
			t.Fatalf("%d publishes, want 2 (no third after the failure)", n)
		}
		refused := logcheck.Find(e.log.String(), "webhook refused")
		key := e.calls.of("create")[0].key
		if len(refused) != 1 || refused[0].String("record") != key || refused[0].String("status") != "500" {
			t.Fatalf("webhook refused lines %v, want one with status 500 and record %s", refused, key)
		}
	})

	t.Run("too_large_record_413", func(t *testing.T) {
		e := newEnv(t)
		e.store.create = func(context.Context, int, string) error { return fmt.Errorf("fake: %w", store.ErrTooLarge) }
		status, h, body := e.do(t, http.MethodPost, Path, alerts(2), nil)
		wantPlain(t, status, h, body, http.StatusRequestEntityTooLarge)
		if n := len(e.calls.of("create")); n != 1 {
			t.Fatalf("%d creates, want 1", n)
		}
		if n := len(e.calls.of("publish")); n != 0 {
			t.Fatalf("%d publishes after ErrTooLarge", n)
		}
	})

	t.Run("body_over_4MiB_413", func(t *testing.T) {
		e := newEnv(t)
		var read atomic.Int64
		size := int64(MaxBody + 1<<20)
		r := httptest.NewRequest(http.MethodPost, Path, &countReader{n: size, read: &read})
		w := httptest.NewRecorder()
		e.h.ServeHTTP(w, r)
		wantPlain(t, w.Code, w.Header(), w.Body.String(), http.StatusRequestEntityTooLarge)
		if got := read.Load(); got > MaxBody+1 {
			t.Fatalf("read %d bytes of a %d byte body, want at most %d", got, size, MaxBody+1)
		}
		if n := len(e.calls.list()); n != 0 {
			t.Fatalf("%d store or bus calls for a body over 4 MiB", n)
		}
	})

	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodHead, http.MethodOptions, http.MethodDelete, http.MethodPatch} {
		t.Run("405_"+method, func(t *testing.T) {
			e := newEnv(t)
			r := httptest.NewRequest(method, Path, strings.NewReader(alerts(1)))
			w := httptest.NewRecorder()
			e.h.ServeHTTP(w, r)
			wantPlain(t, w.Code, w.Header(), w.Body.String(), http.StatusMethodNotAllowed)
			if got := w.Header().Get("Allow"); got != http.MethodPost {
				t.Fatalf("Allow %q, want POST", got)
			}
			// The same through a real connection.
			status, h, _ := e.do(t, method, Path, "", nil)
			if status != http.StatusMethodNotAllowed || h.Get("Allow") != http.MethodPost {
				t.Fatalf("over HTTP: status %d Allow %q", status, h.Get("Allow"))
			}
			if n := len(e.calls.list()); n != 0 {
				t.Fatalf("%d store or bus calls", n)
			}
		})
	}

	for _, path := range []string{"/v1/youtrack", "/v1/alertmanager/", "/v1//alertmanager", "/v1/./alertmanager", "/", "/v1/alertmanager/x", "/V1/alertmanager", "/v1/%61lertmanager", "/v1%2Falertmanager"} {
		t.Run("404_"+path, func(t *testing.T) {
			e := newEnv(t)
			body := alerts(1)
			// Sent as raw bytes, so no client cleans the path.
			status, h, rb := e.raw(t, fmt.Sprintf("POST %s HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s", path, len(body), body))
			wantPlain(t, status, h, rb, http.StatusNotFound)
			if n := len(e.calls.list()); n != 0 {
				t.Fatalf("%d store or bus calls", n)
			}
		})
	}

	for _, tc := range []struct{ name, body string }{
		{"not_json", `{"alerts": [` + bodyMarker},
		{"empty", ``},
		{"bom", "\xef\xbb\xbf" + `{"alerts":[]}`},
		{"invalid_utf8_in_string", `{"alerts":[],"s":"` + "\xff\xfe" + `"}`},
		{"two_values", `{"alerts":[]} {}`},
	} {
		t.Run("400_"+tc.name, func(t *testing.T) {
			e := newEnv(t)
			status, h, body := e.do(t, http.MethodPost, Path, tc.body, nil)
			wantPlain(t, status, h, body, http.StatusBadRequest)
			if n := len(e.calls.of("create")); n != 0 {
				t.Fatalf("%d creates for a refused body", n)
			}
		})
	}

	t.Run("400_read_error", func(t *testing.T) {
		e := newEnv(t)
		// A broken chunked encoding fails while reading, not because of size.
		status, h, body := e.raw(t, "POST "+Path+" HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n5\r\n{\"a\":\r\nzz\r\n\r\n")
		wantPlain(t, status, h, body, http.StatusBadRequest)
		// The same with a reader that fails directly.
		r := httptest.NewRequest(http.MethodPost, Path, io.MultiReader(strings.NewReader(`{"alerts":`), errReader{}))
		w := httptest.NewRecorder()
		e.h.ServeHTTP(w, r)
		wantPlain(t, w.Code, w.Header(), w.Body.String(), http.StatusBadRequest)
		if n := len(e.calls.of("create")); n != 0 {
			t.Fatalf("%d creates after a read error", n)
		}
	})

	t.Run("escaping_and_forms", func(t *testing.T) {
		e := newEnv(t)
		body := "{ \"alerts\" : [ ] ,\n\t\"s\": \"<b>&amp;</b> \u2028 \u2029\", \"e\": \"\\u00e9\\n\", \"n\": 1.0e2, \"m\": -0.50, \"z\": 1E+2 }"
		postOK(t, e, body, nil)
		_, _, _, stored := storedValue(t, e.calls.of("create")[0].data)
		s := string(stored)
		for _, want := range []string{`\u003cb\u003e\u0026amp;\u003c/b\u003e`, `\u2028`, `\u2029`, `\u00e9\n`, `1.0e2`, `-0.50`, `1E+2`, `{"alerts":[],"s":`} {
			if !strings.Contains(s, want) {
				t.Errorf("stored body %s lacks %s", s, want)
			}
		}
		if strings.ContainsAny(s, "<>&\u2028\u2029\n\t") || strings.Contains(s, " :") {
			t.Errorf("stored body %s keeps an unescaped character or whitespace", s)
		}
		if !jsonEqual(t, stored, []byte(body)) {
			t.Errorf("stored body %s is not JSON-equal to %s", s, body)
		}
	})

	t.Run("duplicate_alerts_last_counts", func(t *testing.T) {
		e := newEnv(t)
		body := `{"alerts":[{"a":1}],"x":1,"alerts":[{"b":1},{"b":2},{"b":3}]}`
		a, _ := postOK(t, e, body, nil)
		_, _, _, stored := storedValue(t, e.calls.of("create")[0].data)
		if string(stored) != body {
			t.Fatalf("stored body %s, want both alerts keys kept: %s", stored, body)
		}
		if n := len(e.calls.of("publish")); n != 3 || len(a.Events) != 3 {
			t.Fatalf("%d publishes, %d events, want 3 (the last alerts counts)", n, len(a.Events))
		}
	})

	for _, tc := range []struct {
		name  string
		path  string
		hdr   map[string]string
		ctype string
	}{
		{"content_type_text_plain", Path, map[string]string{"Content-Type": "text/plain"}, ""},
		{"no_content_type", Path, map[string]string{}, ""},
		{"query_string", Path + "?a=1&b=" + headerMarker, map[string]string{"Content-Type": "application/json"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			body := alerts(2)
			status, _, raw := e.do(t, http.MethodPost, tc.path, body, tc.hdr)
			if status != http.StatusOK {
				t.Fatalf("status %d (%q), want 200", status, raw)
			}
			c := e.calls.of("create")
			if len(c) != 1 || len(e.calls.of("publish")) != 2 {
				t.Fatalf("%d creates and %d publishes, want 1 and 2", len(c), len(e.calls.of("publish")))
			}
			_, _, path, stored := storedValue(t, c[0].data)
			if path != Path || !jsonEqual(t, stored, []byte(body)) {
				t.Fatalf("path %q body %s", path, stored)
			}
		})
	}

	t.Run("concurrent_requests_overlap", func(t *testing.T) {
		e := newEnv(t)
		var inside sync.WaitGroup
		inside.Add(2)
		both := make(chan struct{})
		go func() { inside.Wait(); close(both) }()
		var overlapped atomic.Int32
		e.store.create = func(context.Context, int, string) error {
			inside.Done()
			select {
			case <-both:
				overlapped.Add(1)
			case <-time.After(5 * time.Second):
			}
			return nil
		}
		var wg sync.WaitGroup
		codes := make([]int, 2)
		for i := range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				req, _ := http.NewRequest(http.MethodPost, e.srv.URL+Path, strings.NewReader(alerts(1)))
				resp, err := e.srv.Client().Do(req)
				if err == nil {
					codes[i] = resp.StatusCode
					resp.Body.Close()
				}
			}()
		}
		wg.Wait()
		if overlapped.Load() != 2 || codes[0] != 200 || codes[1] != 200 {
			t.Fatalf("overlapping store calls %d (want 2), statuses %v", overlapped.Load(), codes)
		}
	})

	t.Run("refused_lines", func(t *testing.T) {
		e := newEnv(t)
		e.do(t, http.MethodGet, Path, "", nil)
		e.do(t, http.MethodPost, "/v1/youtrack", alerts(1), nil)
		e.do(t, http.MethodPost, Path, "not json "+bodyMarker, map[string]string{"X-Test-Header": headerMarker})
		var statuses []string
		for _, l := range logcheck.Find(e.log.String(), "webhook refused") {
			statuses = append(statuses, l.String("status"))
			if l.String("record") != "" {
				t.Errorf("refused line without a written record has a record key: %v", l.Fields)
			}
		}
		if !slices.Equal(statuses, []string{"405", "404", "400"}) {
			t.Fatalf("webhook refused statuses %v, want 405, 404, 400", statuses)
		}
	})
}

// countReader yields n bytes of 'a' and counts what was read.
type countReader struct {
	n    int64
	read *atomic.Int64
}

func (c *countReader) Read(p []byte) (int, error) {
	left := c.n - c.read.Load()
	if left <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > left {
		p = p[:left]
	}
	for i := range p {
		p[i] = 'a'
	}
	c.read.Add(int64(len(p)))
	return len(p), nil
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("fake read failure") }

// TestHandlerDetached verifies that accepted ingestion survives client cancellation.
// See openspec/specs/ingestion/spec.md, MOD-22 and IF-23.
func TestWebhookDetached(t *testing.T) {
	e := newEnv(t)
	const wait = time.Second
	e.store.create = func(ctx context.Context, _ int, _ string) error {
		time.Sleep(wait)
		return ctx.Err()
	}
	e.bus.publish = func(ctx context.Context, _ int) error {
		time.Sleep(wait)
		return ctx.Err()
	}
	body := alerts(2)
	conn, err := net.Dial("tcp", e.srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, fmt.Sprintf("POST %s HTTP/1.1\r\nHost: test\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", Path, len(body), body)); err != nil {
		t.Fatal(err)
	}
	// The client goes away once the body is sent.
	time.Sleep(100 * time.Millisecond)
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for len(logcheck.Find(e.log.String(), "webhook stored")) == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("no webhook stored line; calls %+v; log:\n%s", e.calls.list(), e.log)
		}
		time.Sleep(20 * time.Millisecond)
	}
	got := e.calls.list()
	if len(got) != 3 || got[0].kind != "create" || got[1].kind != "publish" || got[2].kind != "publish" {
		t.Fatalf("calls %+v, want the record write and both publishes", got)
	}
	for i, c := range got {
		if c.ctxErr != nil {
			t.Fatalf("call %d (%s) saw a cancelled context: %v", i, c.kind, c.ctxErr)
		}
	}
	stored := logcheck.Find(e.log.String(), "webhook stored")
	if stored[0].String("record") != got[0].key || stored[0].String("events") != "[100,101]" {
		t.Fatalf("webhook stored line %v", stored[0].Fields)
	}
}
