package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// prefixProc fails at the place payload field "at" names (the list of the
// for_each step is payload field "l", the fields of the "fields" log step
// payload field "f"); prefixed says
// whether the procedure states an error_prefix.
func prefixProc(prefixed bool) string {
	head := "name: px\nlisten:\n  subject: aegis.px\n"
	if prefixed {
		head += "error_prefix: pre\n"
	}
	return head + `steps:
  - do: assert
    when: 'input.data.at == "check"'
    checks:
      - that: 'false'
        error: '[1][3]'
  - do: assert
    when: 'input.data.at == "notbool"'
    checks:
      - that: '1'
        error: '"x"'
  - do: assert
    when: 'input.data.at == "checktext"'
    checks:
      - that: 'false'
        error: '1'
  - name: a
    do: compute
    when: 'input.data.at == "absent"'
    value: '[1][3]'
  - name: b
    do: compute
    when: 'input.data.at == "failing"'
    value: '[1][3]'
    error: '[1][4]'
  - name: c
    do: compute
    when: 'input.data.at == "nostring"'
    value: '[1][3]'
    error: '7'
  - do: store_get
    when: 'input.data.at == "key"'
    store: data
    key: '7'
  - do: log
    for_each: 'input.data.l'
    message: l
    fields: '{}'
  - do: log
    when: 'input.data.at == "fields"'
    message: f
    fields: 'input.data.f'
  - do: log
    when: 'input.data.at == "bytes"'
    message: b
    fields: '{"c": b"x"}'
  - do: stop
    when: 'input.data.at == "stopfields"'
    message: s
    fields: 'input.data.f'
  - do: store_get
    when: 'input.data.at == "store"'
    store: data
    key: '"k"'
  - do: comment
    when: 'input.data.at == "yt"'
    issue: '"T1"'
    text: '"t"'
  - do: log
    message: done
    fields: '{}'
`
}

// TestErrorPrefixOnCoreTexts asserts that the core's own texts of a run (an
// absent, failing, or non-string
// error-text argument; a check whose error fails; a non-bool, non-string or
// non-list expression; no YouTrack client) are written after the running
// procedure's error_prefix and ": ", the cause stays reachable, and a
// procedure without error_prefix keeps them as they are. A payload parse
// failure without payload_error is written the same way.
// See openspec/specs/procedure-runtime/spec.md, PRC-20.
func TestErrorPrefixOnCoreTexts(t *testing.T) {
	cases := []struct{ at, text, f string }{
		{"check", `check "false" failed`, ""},
		{"notbool", `expression "1" gives int, not bool`, ""},
		{"checktext", `check "false" failed`, ""},
		{"absent", "index out of bounds: 3", ""},
		{"failing", "index out of bounds: 3", ""},
		{"nostring", "index out of bounds: 3", ""},
		{"key", `expression "7" gives int, not string`, ""},
		{"list", `for_each "input.data.l" gives int, not list`, ""},
		{"yt", "runner: no YouTrack client", ""},
		{"fields", "value of type int is not a map", ""},
		{"fields", `field "a" of type list is not a scalar`, `{"a":[1]}`},
		{"fields", `field "b" of type map is not a scalar`, `{"b":{"c":2}}`},
		{"bytes", `field "c" of type bytes is not a scalar`, ""},
		{"stopfields", `field "a" of type list is not a scalar`, `{"a":[1]}`},
		{"store", "store failed", ""},
		{"inprogress", "in-progress failed", ""},
	}
	for _, prefixed := range []bool{true, false} {
		set := loadFiles(t, map[string]string{"px.yaml": prefixProc(prefixed)})
		for _, c := range cases {
			want := c.text
			if prefixed {
				want = "pre: " + c.text
			}
			e := newEnv(t, set)
			e.rn = New(set, Deps{Records: e.records, Data: e.data, Bus: e.bus, Logger: newLogger(e.logs), Outbox: e.outbox})
			e.data.err["get k"] = errors.New("store failed")
			l := "[]"
			if c.at == "list" {
				l = "7"
			}
			f := "7"
			if c.f != "" {
				f = c.f
			}
			payload := `{"at":"` + c.at + `","l":` + l + `,"f":` + f + `}`
			var err error
			if c.at == "inprogress" {
				// The in-progress ack before the store call fails; the step
				// has no in_progress text.
				m := &fakeMsg{r: e.r, data: []byte(`{"at":"store","l":[]}`), seq: 1, failAt: 1, failErr: errors.New("in-progress failed")}
				err = e.rn.RunBus(context.Background(), e.proc("px"), m)
			} else {
				_, err = e.run("px", payload, 1)
			}
			wantErr(t, c.at, err, want)
			if err == nil {
				continue
			}
			var re *Error
			if errors.As(err, &re) {
				t.Errorf("%s: the core's text %q is an *Error (a procedure text)", c.at, err)
			}
			if prefixed && errors.Unwrap(err) == nil {
				t.Errorf("%s: the cause of %q is not reachable", c.at, err)
			}
			if strings.Contains(err.Error(), "pre: pre:") {
				t.Errorf("%s: prefix written twice: %q", c.at, err)
			}
			if len(e.logs.lines()) != 0 {
				t.Errorf("%s: a line after a failure: %v", c.at, e.logs.lines())
			}
		}
		// A payload parse failure without payload_error: the parse text after
		// error_prefix and ": ", or the bare parse text without it; the parse
		// cause stays reachable.
		e := newEnv(t, set)
		_, err := e.run("px", `{"at":`, 1)
		wantPayload := "unexpected end of JSON input"
		if prefixed {
			wantPayload = "pre: " + wantPayload
		}
		wantErr(t, "payload", err, wantPayload)
		if prefixed && err != nil && errors.Unwrap(err) == nil {
			t.Errorf("payload: the parse cause of %q is not reachable", err)
		}
	}
	// A payload_error that fails or gives no string: the parse text after
	// error_prefix.
	for _, pe := range []string{"'[1][3]'", "'7'"} {
		for _, prefixed := range []bool{true, false} {
			head := "name: pe\nlisten:\n  subject: aegis.pe\n"
			want := "unexpected end of JSON input"
			if prefixed {
				head += "error_prefix: pre\n"
				want = "pre: " + want
			}
			set := loadFiles(t, map[string]string{"pe.yaml": head + "payload_error: " + pe + "\nsteps:\n  - do: log\n    message: done\n    fields: '{}'\n"})
			e := newEnv(t, set)
			_, err := e.run("pe", `{"at":`, 1)
			wantErr(t, "payload_error "+pe, err, want)
			var re *Error
			if errors.As(err, &re) {
				t.Errorf("payload_error %s: the core's text is an *Error", pe)
			}
		}
	}
	// The cause of a failed store call stays reachable after the prefix.
	set := loadFiles(t, map[string]string{"pg.yaml": `name: pg
listen:
  subject: aegis.pg
error_prefix: pre
steps:
  - do: store_get
    store: data
    key: '"k"'
  - do: log
    message: done
    fields: '{}'
`})
	e := newEnv(t, set)
	e.data.err["get k"] = errBoom
	_, err := e.run("pg", `{}`, 1)
	wantErr(t, "store error without error argument", err, "pre: boom")
	if !errors.Is(err, errBoom) {
		t.Errorf("cause lost: %v", err)
	}
}

// TestErrorPrefixOnEveryCoreText asserts that every error text the core writes
// itself during a run — an
// encode failure of store_put and publish_event, a map key that is not a
// string, a value with no JSON form, a CEL error, the request texts of an HTTP
// trigger — is written after the running procedure's error_prefix and ": ";
// without error_prefix it is written as it is. The YouTrack client's own text
// is not a core text of the run and is kept as it is.
func TestErrorPrefixOnEveryCoreText(t *testing.T) {
	steps := `steps:
  - do: store_put
    when: 'input.data.at == "put"'
    store: data
    mode: overwrite
    key: '"k"'
    value: '{1: "a"}'
  - do: publish_event
    when: 'input.data.at == "publish"'
    subject: aegis.x
    data: '{"a": {2: 1}}'
  - do: log
    when: 'input.data.at == "mapkey"'
    message: m
    fields: '{1: "a"}'
  - do: store_put
    when: 'input.data.at == "nojson"'
    store: data
    mode: overwrite
    key: '"k"'
    value: '{"a": type(1)}'
  - do: store_get
    when: 'input.data.at == "cel"'
    store: data
    key: 'input.data.nokey'
  - do: log
    when: 'input.data.at == "celwhen" && input.data.nokey == 1'
    message: m
    fields: '{}'
  - name: jk
    do: compute
    when: 'input.data.at == "jsonkind"'
    value: 'json_kind(b"x")'
  - name: mt
    do: compute
    when: 'input.data.at == "member"'
    value: 'json_member_text("{}", "b")'
  - name: mo
    do: compute
    when: 'input.data.at == "memberarr"'
    value: 'json_member_text("[1]", "b")'
  - name: mn
    do: compute
    when: 'input.data.at == "membernull"'
    value: 'json_member_text("null", "b")'
  - name: mj
    do: compute
    when: 'input.data.at == "membernojson"'
    value: 'json_member_text("x", "b")'
  - name: jd
    do: compute
    when: 'input.data.at == "decode"'
    value: 'json_decode(b"{}x")'
  - name: jr
    do: compute
    when: 'input.data.at == "decoderange"'
    value: 'json_decode(b''{"n":1e400}'')'
  - do: comment
    when: 'input.data.at == "yt"'
    issue: '"T1"'
    text: '"t"'
  - do: log
    message: done
    fields: '{}'
`
	cases := []struct{ at, text string }{
		{"put", "encode k: map key of type int is not a string"},
		{"publish", "encode the event on aegis.x: map key of type int is not a string"},
		{"mapkey", "map key of type int is not a string"},
		{"nojson", "encode k: a value of type type has no JSON form"},
		{"cel", "no such key: nokey"},
		{"celwhen", "no such key: nokey"},
		{"jsonkind", `json_kind: a bytes value has no JSON kind`},
		{"member", `json_member_text: the object has no member "b"`},
		{"memberarr", `json_member_text: json: cannot unmarshal array into Go value of type map[string]json.RawMessage`},
		{"membernull", `json_member_text: the document is not a JSON object`},
		{"membernojson", `json_member_text: invalid character 'x' looking for beginning of value`},
		{"decode", `invalid character 'x' after top-level value`},
		{"decoderange", `json: cannot unmarshal number 1e400 into Go value of type float64`},
	}
	clientText := "ticket: POST /api/issues/T1/comments: HTTP 500"
	for _, prefixed := range []bool{true, false} {
		head := "name: ev\nlisten:\n  subject: aegis.ev\n"
		if prefixed {
			head += "error_prefix: pre\n"
		}
		set := loadFiles(t, map[string]string{"ev.yaml": head + steps})
		for _, c := range cases {
			want := c.text
			if prefixed {
				want = "pre: " + c.text
			}
			e := newEnv(t, set)
			_, err := e.run("ev", `{"at":"`+c.at+`"}`, 1)
			wantErr(t, c.at, err, want)
			if err == nil {
				continue
			}
			var re *Error
			if errors.As(err, &re) {
				t.Errorf("%s: the core's text %q is an *Error (a procedure text)", c.at, err)
			}
			if prefixed && errors.Unwrap(err) == nil {
				t.Errorf("%s: the cause of %q is not reachable", c.at, err)
			}
			if len(e.bus.published()) != 0 {
				t.Errorf("%s: published after a failure", c.at)
			}
			if _, ok := e.data.value("k"); ok {
				t.Errorf("%s: written after a failure", c.at)
			}
		}
		// The YouTrack client's text stays as the client writes it.
		e := newEnv(t, set)
		cerr := errors.New(clientText)
		e.yt.err["comment"] = cerr
		_, err := e.run("ev", `{"at":"yt"}`, 1)
		wantErr(t, "client text", err, clientText)
		if !errors.Is(err, cerr) {
			t.Errorf("client text: cause lost: %v", err)
		}
	}
	// The request texts and the input id text of an HTTP trigger are core
	// texts too: one case per text, with and without error_prefix.
	type hcase struct {
		name, method, body, text string
		status                   int
		entropy                  bool
	}
	hcases := []hcase{
		{"method", http.MethodGet, "", "method not allowed", http.StatusMethodNotAllowed, false},
		{"too large", http.MethodPost, strings.Repeat(" ", MaxBody+1), "body over 4194304 bytes", http.StatusRequestEntityTooLarge, false},
		{"utf8", http.MethodPost, "\"\xff\"", "body is not valid UTF-8", http.StatusBadRequest, false},
		{"json", http.MethodPost, "{", "body is not valid JSON", http.StatusBadRequest, false},
		{"range", http.MethodPost, `{"n":1e400}`, "json: cannot unmarshal number 1e400 into Go value of type float64", http.StatusBadRequest, false},
		{"input id", http.MethodPost, "{}", "hv: input id: entropy failed", http.StatusInternalServerError, true},
		{"run", http.MethodPost, `{}`, "no such key: nokey", http.StatusInternalServerError, false},
	}
	for _, prefixed := range []bool{true, false} {
		head := "name: hv\nlisten:\n  http: /v1/hv\n"
		if prefixed {
			head += "error_prefix: pre\n"
		}
		set := loadFiles(t, map[string]string{"hv.yaml": head + "steps:\n  - do: log\n    when: 'has(input.data.go)'\n    message: m\n    fields: '{}'\n  - do: log\n    when: 'input.data.nokey == 1'\n    message: done\n    fields: '{}'\n"})
		for _, c := range hcases {
			want := c.text
			if prefixed {
				want = "pre: " + want
			}
			e := newEnv(t, set)
			if c.entropy {
				e.rn = New(set, Deps{Records: e.records, Data: e.data, Bus: e.bus, Logger: newLogger(e.logs), Entropy: failReader{}})
			}
			srv := httptest.NewServer(e.rn.HTTPHandler(e.proc("hv")))
			req, err := http.NewRequest(c.method, srv.URL, strings.NewReader(c.body))
			if err != nil {
				srv.Close()
				t.Fatal(err)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				srv.Close()
				t.Fatal(err)
			}
			resp.Body.Close()
			srv.Close()
			if resp.StatusCode != c.status {
				t.Errorf("http %s prefixed=%v: status %d, want %d", c.name, prefixed, resp.StatusCode, c.status)
			}
			if _, ok := lineWith(e.logs.lines(), `"msg":"webhook refused"`, `"error":`+q(want)); !ok {
				t.Errorf("http %s prefixed=%v: no refusal line with %q: %v", c.name, prefixed, want, e.logs.lines())
			}
		}
	}
}

// TestErrorPrefixOnHTTPRunTexts covers the HTTP refusal texts that a client
// cannot provoke through a server (a failing body read) and the 413 of a run
// whose publish NATS refuses as over the maximum payload, with and without
// error_prefix.
// See openspec/specs/procedure-runtime/spec.md, PRC-20.
func TestErrorPrefixOnHTTPRunTexts(t *testing.T) {
	readErr := errors.New("read broke")
	maxErr := fmt.Errorf("natsx: publish on aegis.hp: %w", errors.New("nats: maximum payload exceeded"))
	for _, prefixed := range []bool{true, false} {
		head := "name: hp\nlisten:\n  http: /v1/hp\n"
		if prefixed {
			head += "error_prefix: pre\n"
		}
		set := loadFiles(t, map[string]string{"hp.yaml": head + "steps:\n  - do: publish_event\n    subject: aegis.hp\n    data: '{\"a\": 1}'\n"})
		pre := ""
		if prefixed {
			pre = "pre: "
		}
		// body read: <cause>, 400; the handler is called directly because a
		// client cannot send a body whose read fails.
		e := newEnv(t, set)
		req := httptest.NewRequest(http.MethodPost, "/v1/hp", io.NopCloser(errBody{readErr}))
		rec := httptest.NewRecorder()
		e.rn.HTTPHandler(e.proc("hp")).ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("body read prefixed=%v: status %d, want 400", prefixed, rec.Code)
		}
		want := pre + "body read: read broke"
		if _, ok := lineWith(e.logs.lines(), `"msg":"webhook refused"`, `"error":`+q(want)); !ok {
			t.Errorf("body read prefixed=%v: no refusal line with %q: %v", prefixed, want, e.logs.lines())
		}
		if len(e.bus.published()) != 0 {
			t.Errorf("body read prefixed=%v: published after a refusal", prefixed)
		}
		// 413 of a run whose publish is refused as over the maximum payload.
		e = newEnv(t, set)
		e.bus.err = maxErr
		srv := httptest.NewServer(e.rn.HTTPHandler(e.proc("hp")))
		resp, err := http.Post(srv.URL, "application/json", strings.NewReader(`{}`))
		if err != nil {
			srv.Close()
			t.Fatal(err)
		}
		resp.Body.Close()
		srv.Close()
		if resp.StatusCode != http.StatusRequestEntityTooLarge {
			t.Errorf("publish too large prefixed=%v: status %d, want 413", prefixed, resp.StatusCode)
		}
		want = pre + maxErr.Error()
		if _, ok := lineWith(e.logs.lines(), `"msg":"webhook refused"`, `"status":413`, `"error":`+q(want)); !ok {
			t.Errorf("publish too large prefixed=%v: no 413 refusal line with %q: %v", prefixed, want, e.logs.lines())
		}
	}
}

// errBody is a request body whose read fails.
type errBody struct{ err error }

func (b errBody) Read([]byte) (int, error) { return 0, b.err }

// failReader is an entropy source that always fails.
type failReader struct{}

func (failReader) Read([]byte) (int, error) { return 0, errors.New("entropy failed") }
