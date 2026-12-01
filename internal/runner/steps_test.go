package runner

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/store"
)

// TestStepAssertCompute verifies that assert runs inline and named entries in
// order, the first false fails with its text after error_prefix; a named
// check runs its all in order with the with values; compute outputs the
// value, a CEL error worded by error with cause, or the core's text.
// See openspec/specs/procedure-runtime/spec.md, PRC-9 and PRC-11.
func TestStepAssertCompute(t *testing.T) {
	set := loadFiles(t, map[string]string{
		"p.yaml": `name: p
listen:
  subject: aegis.p
use: [m]
error_prefix: pre
steps:
  - do: assert
    checks:
      - that: 'input.data.a'
        error: '"first is " + string(input.data.a)'
      - check: m.c
        with: {x: 'input.data.x', y: 'input.data.y'}
      - that: 'input.data.b'
        error: '"third"'
  - name: v
    do: compute
    value: 'input.data.v'
  - name: w
    do: compute
    value: 'json_decode(bytes(input.data.j))'
    error: '"decode: " + cause'
  - name: z
    do: compute
    value: '[1][input.data.i]'
  - do: log
    message: done
    fields: '{"v": v, "w": w.k, "z": z}'
`,
		"modules/m.yaml": `module: m
checks:
  c:
    params: [x, y]
    all:
      - that: 'params.x == 1'
        error: '"x is " + string(params.x)'
      - that: 'params.y == 2'
        error: '"y is " + string(params.y)'
`,
	})
	payload := func(a, x, y, b string) string {
		return `{"a":` + a + `,"x":` + x + `,"y":` + y + `,"b":` + b + `,"v":"val","j":"{\"k\":5}","i":0}`
	}
	cases := []struct{ name, payload, text string }{
		{"first inline entry", payload("false", "3", "0", "false"), "pre: first is false"},
		{"named check, first condition", payload("true", "3", "0", "false"), "pre: x is 3"},
		{"named check, second condition", payload("true", "1", "0", "false"), "pre: y is 0"},
		{"last inline entry", payload("true", "1", "2", "false"), "pre: third"},
		{"compute error worded with cause", `{"a":true,"x":1,"y":2,"b":true,"v":"val","j":"{}x","i":0}`,
			"pre: decode: invalid character 'x' after top-level value"},
		{"compute error without error argument", `{"a":true,"x":1,"y":2,"b":true,"v":"val","j":"{\"k\":5}","i":3}`,
			"pre: index out of bounds: 3"}, // the cause after error_prefix
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, set)
			_, err := e.run("p", c.payload, 1)
			wantErr(t, c.name, err, c.text)
			var re *Error
			isRunner := errors.As(err, &re)
			switch {
			case strings.HasPrefix(c.name, "compute error worded"):
				if !isRunner || re.Cause == nil || re.Cause.Error() != "invalid character 'x' after top-level value" {
					t.Errorf("cause of %v not kept", err)
				}
			case strings.HasPrefix(c.name, "compute error without"):
				if isRunner {
					t.Errorf("core's text is a procedure text: %#v", re)
				}
			default:
				if !isRunner || re.Cause != nil {
					t.Errorf("check entry error %#v has a cause", err)
				}
			}
			if len(e.logs.lines()) != 0 {
				t.Errorf("a line after a failure: %v", e.logs.lines())
			}
		})
	}
	t.Run("all pass", func(t *testing.T) {
		e := newEnv(t, set)
		if _, err := e.run("p", payload("true", "1", "2", "true"), 4); err != nil {
			t.Fatal(err)
		}
		if l := e.logs.String(); l != `{"level":"INFO","msg":"done","consumer":"p","seq":4,"v":"val","w":5,"z":1}` {
			t.Errorf("line %s", l)
		}
	})
}

// storeSet is a procedure over the two stores: a read of records, a read of
// data, then a write in each mode, every text with cause.
const storeProc = `name: s
listen:
  subject: aegis.s
error_prefix: pre
steps:
  - name: r
    do: store_get
    store: records
    key: '"k"'
    in_progress: '"ip get r: " + cause'
    error: '"get r: " + cause'
  - name: d
    do: store_get
    store: data
    key: '"k"'
    error: '"get d: " + cause'
  - name: rr
    do: store_get
    store: records
    key: '"need"'
    absent: error
    error: '"read need: " + cause'
    when: 'input.data.need'
  - do: store_put
    store: data
    mode: overwrite
    key: '"o"'
    value: '{"r": r == null ? "null" : string(r), "d": d == null ? "null" : string(d)}'
    in_progress: '"ip put o: " + cause'
    error: '"put o: " + cause'
  - do: store_put
    store: data
    mode: create_or_keep
    key: '"ck"'
    value: '{"n": input.id}'
    error: '"keep ck: " + cause'
  - do: store_put
    store: records
    mode: create
    key: '"c" + input.id'
    value: '{"n": input.id}'
    error: '"create c: " + cause'
  - do: log
    message: stored
    fields: '{"r": r == null, "rb": r == null ? false : r == b"rv", "d": d == null}'
`

// TestStepStore verifies store_get and store_put on records = aegis_records
// and data = aegis, the absent rule, the three modes, the 5 s bound and the
// in_progress and error texts.
// See openspec/specs/procedure-runtime/spec.md, PRC-13 and PRC-16.
func TestStepStore(t *testing.T) {
	set := loadFiles(t, map[string]string{"s.yaml": storeProc})
	t.Run("embedded", func(t *testing.T) {
		em := startEmbedded(t)
		r := &recorder{}
		rn := New(set, Deps{Records: em.conn.Records(), Data: em.conn.Data(), Bus: em.conn.Bus(), Logger: newLogger(em.logs), Outbox: newFakeOutbox()})
		ctx := context.Background()
		run := func(seq uint64, payload string) error {
			return rn.RunBus(ctx, set.Procedure("s"), &fakeMsg{r: r, data: []byte(payload), seq: seq})
		}
		// Both keys absent: null, null.
		if err := run(1, `{"need":false}`); err != nil {
			t.Fatal(err)
		}
		get := func(st store.Store, k string) string {
			t.Helper()
			e, err := st.Get(ctx, k)
			if err != nil {
				t.Fatalf("get %s: %v", k, err)
			}
			return string(e.Value)
		}
		if v := get(em.conn.Data(), "o"); v != `{"r":"null","d":"null"}` {
			t.Errorf("o = %s", v)
		}
		// records holds k = rv, data holds k = dv: each read reaches its bucket.
		if _, err := em.conn.Records().Put(ctx, "k", []byte("rv")); err != nil {
			t.Fatal(err)
		}
		if _, err := em.conn.Data().Put(ctx, "k", []byte("dv")); err != nil {
			t.Fatal(err)
		}
		if err := run(2, `{"need":false}`); err != nil {
			t.Fatal(err)
		}
		if v := get(em.conn.Data(), "o"); v != `{"r":"rv","d":"dv"}` {
			t.Errorf("o = %s (overwrite)", v)
		}
		if v := get(em.conn.Data(), "ck"); v != `{"n":"1"}` {
			t.Errorf("ck = %s, create_or_keep must keep the first value", v)
		}
		if v := get(em.conn.Records(), "c2"); v != `{"n":"2"}` {
			t.Errorf("c2 = %s", v)
		}
		lines := em.logs.lines()
		if _, ok := lineWith(lines, `"msg":"stored","consumer":"s","seq":2,"r":false,"rb":true,"d":false}`); !ok {
			t.Errorf("no stored line for 2 in %v", lines)
		}
		// absent: error -> the error Store.Get returned as cause.
		err := run(3, `{"need":true}`)
		wantErr(t, "absent: error", err, "pre: read need: natsx: get aegis_records: store: key not found: nats: key not found")
		if !errors.Is(err, store.ErrNotFound) {
			t.Errorf("%v is not ErrNotFound", err)
		}
		// create on an existing key fails.
		err = run(2, `{"need":false}`)
		if err == nil || !strings.HasPrefix(err.Error(), "pre: create c: natsx: create aegis_records: store: key exists: ") || !errors.Is(err, store.ErrExists) {
			t.Errorf("%v is not ErrExists", err)
		}
	})

	t.Run("texts", func(t *testing.T) {
		for _, c := range []struct {
			name string
			prep func(e *env, m *fakeMsg)
			text string
		}{
			{"in_progress", func(e *env, m *fakeMsg) { m.failAt, m.failErr = 1, errBoom }, "pre: ip get r: boom"},
			{"get error", func(e *env, m *fakeMsg) { e.records.err["get k"] = errBoom }, "pre: get r: boom"},
			{"get error of data", func(e *env, m *fakeMsg) { e.data.err["get k"] = errBoom }, "pre: get d: boom"},
			{"in_progress absent: core's text", func(e *env, m *fakeMsg) { m.failAt, m.failErr = 2, errBoom }, "pre: boom"}, // after error_prefix
			{"put in_progress", func(e *env, m *fakeMsg) { m.failAt, m.failErr = 3, errBoom }, "pre: ip put o: boom"},
			{"put error", func(e *env, m *fakeMsg) { e.data.err["put o"] = errBoom }, "pre: put o: boom"},
			{"create_or_keep error", func(e *env, m *fakeMsg) { e.data.err["create ck"] = errBoom }, "pre: keep ck: boom"},
			{"create error", func(e *env, m *fakeMsg) { e.records.err["create c5"] = errBoom }, "pre: create c: boom"},
		} {
			e := newEnv(t, set)
			m := &fakeMsg{r: e.r, data: []byte(`{"need":false}`), seq: 5}
			c.prep(e, m)
			err := e.rn.RunBus(context.Background(), e.proc("s"), m)
			wantErr(t, c.name, err, c.text)
			if !errors.Is(err, errBoom) {
				t.Errorf("%s: cause lost", c.name)
			}
			if c.name == "in_progress" {
				if ev := e.r.events(); len(ev) != 1 {
					t.Errorf("the call was made after a failed InProgress: %v", ev)
				}
			}
		}
	})

	// The upper bound is the timeout plus 10 s: wide enough for a loaded
	// machine (-race, parallel sub-tests), still far below any other wait, so
	// with the lower bound and DeadlineExceeded it proves the call ended by
	// the five-second deadline. Each sub-test blocks only the call it names:
	// get blocks the records Get of step r; put blocks only the Put
	// of the overwrite o; create blocks only the Create of records (step c,
	// after the get, the overwrite and the create_or_keep on data passed).
	t.Run("each call bounded by 5 s", func(t *testing.T) {
		for _, c := range []struct{ which, prefix string }{
			{"get", "pre: get r: "},
			{"put", "pre: put o: "},
			{"create", "pre: create c: "},
		} {
			t.Run(c.which, func(t *testing.T) {
				t.Parallel()
				e := newEnv(t, set)
				switch c.which {
				case "get":
					e.records.block = true
				case "put":
					e.data.blockOps = map[string]bool{"put": true}
				case "create":
					e.records.blockOps = map[string]bool{"create": true}
				}
				start := time.Now()
				m := &fakeMsg{r: e.r, data: []byte(`{"need":false}`), seq: 6}
				err := e.rn.RunBus(context.Background(), e.proc("s"), m)
				d := time.Since(start)
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("error %v, want DeadlineExceeded", err)
				}
				if !strings.HasPrefix(err.Error(), c.prefix) {
					t.Errorf("error %v, want prefix %q", err, c.prefix)
				}
				if d < StoreTimeout || d > StoreTimeout+10*time.Second {
					t.Errorf("ended after %s, want %s", d, StoreTimeout)
				}
				// The bound of the blocked call itself.
				switch c.which {
				case "get", "create":
					wantBudget(t, e.records.budgets, StoreTimeout)
				case "put":
					wantBudget(t, e.data.budgets, StoreTimeout)
				}
			})
		}
	})
	if StoreTimeout != 5*time.Second {
		t.Errorf("StoreTimeout %s", StoreTimeout)
	}
}

const publishProc = `name: pb
listen:
  subject: aegis.pb
error_prefix: pre
steps:
  - name: s
    do: publish_event
    subject: aegis.out
    data: '{"z": input.data.z, "a": "<&>", "n": 1}'
    in_progress: '"ip publish: " + cause'
    error: '"publish: " + cause'
  - do: log
    message: published
    fields: '{"s": s}'
`

const rawProc = `name: raw
listen:
  subject: aegis.raw
steps:
  - name: s
    do: publish_event
    subject: aegis.out
    raw: 'input.raw'
  - do: log
    message: published
    fields: '{"s": s}'
`

// TestStepPublish verifies publish_event with data and raw, the
// message id, the stream sequence as output after the acknowledgement, the
// duplicate window, the five-second bound, and error texts.
// See openspec/specs/procedure-runtime/spec.md, PRC-14 and PRC-16.
func TestStepPublish(t *testing.T) {
	set := loadFiles(t, map[string]string{"pb.yaml": publishProc, "raw.yaml": rawProc})
	t.Run("embedded", func(t *testing.T) {
		em := startEmbedded(t)
		r := &recorder{}
		rn := New(set, Deps{Records: em.conn.Records(), Data: em.conn.Data(), Bus: em.conn.Bus(), Logger: newLogger(em.logs), Outbox: newFakeOutbox()})
		ctx := context.Background()
		if err := rn.RunBus(ctx, set.Procedure("pb"), &fakeMsg{r: r, data: []byte(`{"z":"q"}`), seq: 7}); err != nil {
			t.Fatal(err)
		}
		raw := "{\"b\": 1 ,\n \"a\":2}"
		if err := rn.RunBus(ctx, set.Procedure("raw"), &fakeMsg{r: r, data: []byte(raw), seq: 8}); err != nil {
			t.Fatal(err)
		}
		if m := em.msg(t, 1); m != (streamMsg{"aegis.out", `{"z":"q","a":"\u003c\u0026\u003e","n":1}`, "pb:7"}) {
			t.Errorf("data event %+v", m)
		}
		if m := em.msg(t, 2); m != (streamMsg{"aegis.out", raw, "raw:8"}) {
			t.Errorf("raw event %+v", m)
		}
		// The same id again inside the duplicate window: dropped, same sequence.
		if err := rn.RunBus(ctx, set.Procedure("pb"), &fakeMsg{r: r, data: []byte(`{"z":"other"}`), seq: 7}); err != nil {
			t.Fatal(err)
		}
		si, err := em.srv.Stream(streamName)
		if err != nil {
			t.Fatal(err)
		}
		if si.State.Msgs != 2 {
			t.Errorf("stream holds %d messages, want 2", si.State.Msgs)
		}
		lines := em.logs.lines()
		for _, want := range []string{
			`"msg":"published","consumer":"pb","seq":7,"s":1}`,
			`"msg":"published","consumer":"raw","seq":8,"s":2}`,
		} {
			if n := strings.Count(em.logs.String(), want); n == 0 {
				t.Errorf("no line %s in %v", want, lines)
			}
		}
		if n := strings.Count(em.logs.String(), `"msg":"published","consumer":"pb","seq":7,"s":1}`); n != 2 {
			t.Errorf("the duplicate publish did not output the first sequence: %v", lines)
		}
	})
	t.Run("texts", func(t *testing.T) {
		e := newEnv(t, set)
		m := &fakeMsg{r: e.r, data: []byte(`{"z":1}`), seq: 9, failAt: 1, failErr: errBoom}
		wantErr(t, "in_progress", e.rn.RunBus(context.Background(), e.proc("pb"), m), "pre: ip publish: boom")
		if len(e.bus.published()) != 0 || len(e.r.events()) != 1 {
			t.Errorf("published after a failed InProgress: %v", e.r.events())
		}
		e.bus.err = errBoom
		_, err := e.run("pb", `{"z":1}`, 9)
		wantErr(t, "publish error", err, "pre: publish: boom")
		if !errors.Is(err, errBoom) {
			t.Errorf("cause lost")
		}
		_, err = e.run("raw", `{"z":1}`, 9)
		wantErr(t, "publish error without error argument", err, "boom")
	})
	t.Run("bounded by 5 s", func(t *testing.T) {
		e := newEnv(t, set)
		e.bus.block = true
		start := time.Now()
		_, err := e.run("pb", `{"z":1}`, 9)
		if d := time.Since(start); d < StoreTimeout || d > StoreTimeout+10*time.Second { // load-tolerant upper bound
			t.Errorf("ended after %s", d)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("error %v", err)
		}
		wantBudget(t, e.bus.budgets, StoreTimeout) // the publish call's own bound
	})
}

const logStopProc = `name: ls
listen:
  subject: aegis.ls
use: [lm]
steps:
  - do: log
    message: first
    fields: '{"z": input.data.z, "a": 1, "m": true}'
  - name: c
    do: call
    action: lm.say
    with: {v: 'input.data.z'}
  - do: if
    that: 'input.data.stop == "branch"'
    then:
      - do: stop
        message: stopped in branch
        fields: '{"where": "branch"}'
  - do: stop
    when: 'input.data.stop == "top"'
    message: stopped
    fields: '{"where": "top", "b": 2}'
  - do: store_put
    store: data
    mode: overwrite
    key: '"after"'
    value: '{"x": 1}'
  - do: log
    message: last
    fields: '{"end": true}'
`

const logModule = `module: lm
actions:
  say:
    params: [v]
    steps:
      - do: log
        message: in action
        fields: '{"v": params.v}'
`

const httpStopProc = `name: hs
listen:
  http: /v1/hs
steps:
  - do: stop
    when: 'input.data.stop'
    message: http stopped
    fields: '{"id": size(input.id)}'
  - do: publish_event
    subject: aegis.hs
    raw: 'input.raw'
  - do: log
    message: http done
    fields: '{"n": 1}'
`

// TestStepLogStop verifies log lines with the frame and fields in
// literal order; stop writes its line and ends the run as a success, also
// from a branch; an action's line carries the caller's frame.
// See openspec/specs/procedure-runtime/spec.md, PRC-9 and PRC-20.
func TestStepLogStop(t *testing.T) {
	set := loadFiles(t, map[string]string{"ls.yaml": logStopProc, "hs.yaml": httpStopProc, "modules/lm.yaml": logModule})
	frame := `{"level":"INFO","msg":`
	t.Run("run to the end", func(t *testing.T) {
		e := newEnv(t, set)
		if _, err := e.run("ls", `{"z":"zz","stop":""}`, 11); err != nil {
			t.Fatal(err)
		}
		want := []string{
			frame + `"first","consumer":"ls","seq":11,"z":"zz","a":1,"m":true}`,
			frame + `"in action","consumer":"ls","seq":11,"v":"zz"}`,
			frame + `"last","consumer":"ls","seq":11,"end":true}`,
		}
		if got := e.logs.lines(); strings.Join(got, "\n") != strings.Join(want, "\n") {
			t.Errorf("lines\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
		if _, ok := e.data.value("after"); !ok {
			t.Errorf("no write")
		}
	})
	for _, c := range []struct{ name, stop, line string }{
		{"stop", "top", frame + `"stopped","consumer":"ls","seq":12,"where":"top","b":2}`},
		{"stop in a branch", "branch", frame + `"stopped in branch","consumer":"ls","seq":12,"where":"branch"}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, set)
			// a nil error is the ack of the bus trigger (bus.Handler).
			if err := e.rn.BusHandler(e.proc("ls"))(context.Background(), &fakeMsg{r: e.r, data: []byte(`{"z":"zz","stop":"` + c.stop + `"}`), seq: 12}); err != nil {
				t.Fatal(err)
			}
			lines := e.logs.lines()
			if len(lines) != 3 || lines[2] != c.line {
				t.Errorf("lines %v", lines)
			}
			if _, ok := e.data.value("after"); ok || len(e.r.events()) != 0 {
				t.Errorf("a step after stop ran: %v", e.r.events())
			}
		})
	}
	t.Run("HTTP stop answers 200", func(t *testing.T) {
		e := newEnv(t, set)
		srv := httptest.NewServer(e.rn.HTTPHandler(e.proc("hs")))
		defer srv.Close()
		resp, err := http.Post(srv.URL, "application/json", strings.NewReader(`{"stop":true}`))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Errorf("status %d", resp.StatusCode)
		}
		if l := e.logs.String(); l != frame+`"http stopped","id":26}` {
			t.Errorf("line %s", l)
		}
		if len(e.bus.published()) != 0 {
			t.Errorf("published after stop")
		}
	})
}

const ifCallProc = `name: ic
listen:
  subject: aegis.ic
use: [im]
error_prefix: icp
steps:
  - do: if
    that: 'input.data.a == 1'
    then:
      - name: t1
        do: compute
        value: '"then"'
      - do: if
        that: 'input.data.b == 1'
        then:
          - name: t2
            do: compute
            value: '"inner then"'
        else:
          - name: e2
            do: compute
            value: '"inner else"'
    else:
      - name: e1
        do: compute
        value: '"else"'
  - do: if
    that: 'input.data.a == 2'
    then:
      - name: t3
        do: compute
        value: '"then3"'
  - name: r
    do: call
    action: im.pick
    with: {x: 'input.data.a', y: 'input.data.b'}
  - name: none
    do: call
    action: im.none
  - name: f
    do: call
    when: 'input.data.fail'
    action: im.fail
    with: {v: 'input.data.a'}
  - do: store_put
    store: data
    mode: overwrite
    key: '"out"'
    value: '{"t1": t1, "t2": t2, "e2": e2, "e1": e1, "t3": t3, "r": r, "none": none}'
`

const ifCallModule = `module: im
actions:
  pick:
    params: [x, y]
    steps:
      - do: if
        that: 'params.x == 1'
        then:
          - do: return
            value: '{"from": "branch", "y": params.y}'
      - name: late
        do: compute
        value: '"after the branch"'
      - do: return
        value: '{"from": late, "y": params.y}'
      - name: never
        do: compute
        value: '[1][5]'
  none:
    steps:
      - name: z
        do: compute
        value: '1'
  fail:
    params: [v]
    steps:
      - do: assert
        checks:
          - that: 'params.v == 0'
            error: '"value " + string(params.v) + " is not zero"'
`

// TestStepIfCallReturn verifies nested branches, calls with scoped params,
// return values and null, failures with the caller's prefix, returns inside a
// branch, and procedure-specific error prefixes in the active files.
// See openspec/specs/procedure-runtime/spec.md, PRC-5 and PRC-11.
func TestStepIfCallReturn(t *testing.T) {
	set := loadFiles(t, map[string]string{"ic.yaml": ifCallProc, "modules/im.yaml": ifCallModule})
	for _, c := range []struct{ payload, out string }{
		{`{"a":1,"b":1,"fail":false}`, `{"t1":"then","t2":"inner then","e2":null,"e1":null,"t3":null,"r":{"from":"branch","y":1},"none":null}`},
		{`{"a":1,"b":0,"fail":false}`, `{"t1":"then","t2":null,"e2":"inner else","e1":null,"t3":null,"r":{"from":"branch","y":0},"none":null}`},
		{`{"a":2,"b":5,"fail":false}`, `{"t1":null,"t2":null,"e2":null,"e1":"else","t3":"then3","r":{"from":"after the branch","y":5},"none":null}`},
	} {
		e := newEnv(t, set)
		if _, err := e.run("ic", c.payload, 1); err != nil {
			t.Fatalf("%s: %v", c.payload, err)
		}
		if v, _ := e.data.value("out"); v != c.out {
			t.Errorf("%s:\n got  %s\n want %s", c.payload, v, c.out)
		}
	}
	e := newEnv(t, set)
	_, err := e.run("ic", `{"a":2,"b":5,"fail":true}`, 1)
	wantErr(t, "failure inside the action", err, "icp: value 2 is not zero")
	if _, ok := e.data.value("out"); ok {
		t.Errorf("the run went on after the action failed")
	}

	now := loadNow(t)
	for _, c := range []struct{ proc, payload, text string }{
		{"linking", `{"record":"N1","alert":0}`, "linker: record value has no body"},
		{"ticket", `{"link":"` + linkKey + `","record":"N1","alert":0}`, "ticket: record value has no body"},
	} {
		e := newEnv(t, now)
		e.records.set(recordKey, `{"x":1}`)
		e.data.set(linkKey, openLinkT1)
		_, err := e.run(c.proc, c.payload, 3)
		wantErr(t, c.proc, err, c.text)
	}
}

const forEachProc = `name: fe
listen:
  subject: aegis.fe
steps:
  - name: skipped
    do: compute
    when: 'false'
    value: '[1][9]'
  - name: each
    do: compute
    for_each: 'input.data.list'
    when: 'item != "b"'
    value: 'item + string(index)'
  - name: empty
    do: compute
    for_each: '[]'
    value: '[1][9]'
  - name: pubs
    do: publish_event
    for_each: 'input.data.list'
    when: 'index != 1'
    subject: aegis.fe.out
    data: '{"item": item, "index": index}'
  - do: store_put
    store: data
    mode: overwrite
    key: '"out"'
    value: '{"skipped": skipped, "each": each, "empty": empty, "pubs": pubs}'
`

const forEachFailProc = `name: ff
listen:
  subject: aegis.ff
steps:
  - name: pubs
    do: publish_event
    for_each: '["x", [1][2]]'
    subject: aegis.ff.out
    raw: 'item'
`

// TestStepWhenForEach verifies conditional skips and ordered for_each execution;
// evaluates the list first, runs per element in order with item and index,
// outputs the list (null where when is false, [] for an empty list), message
// ids with :<index>, and InProgress before each element's call.
// See openspec/specs/procedure-runtime/spec.md, PRC-12 and PRC-16.
func TestStepWhenForEach(t *testing.T) {
	set := loadFiles(t, map[string]string{"fe.yaml": forEachProc, "ff.yaml": forEachFailProc})
	e := newEnv(t, set)
	if _, err := e.run("fe", `{"list":["a","b","c"]}`, 21); err != nil {
		t.Fatal(err)
	}
	if v, _ := e.data.value("out"); v != `{"skipped":null,"each":["a0",null,"c2"],"empty":[],"pubs":[101,null,102]}` {
		t.Errorf("out %s", v)
	}
	wantPubs := []pub{{"aegis.fe.out", "fe:21:0", `{"item":"a","index":0}`}, {"aegis.fe.out", "fe:21:2", `{"item":"c","index":2}`}}
	if got := e.bus.published(); len(got) != 2 || got[0] != wantPubs[0] || got[1] != wantPubs[1] {
		t.Errorf("published %+v", got)
	}
	wantEv := []string{"inprogress", "publish aegis.fe.out fe:21:0", "inprogress", "publish aegis.fe.out fe:21:2", "inprogress", "put data out"}
	if got := e.r.events(); strings.Join(got, "|") != strings.Join(wantEv, "|") {
		t.Errorf("calls %v, want %v", got, wantEv)
	}
	// The list is evaluated first: a failing element stops the step before
	// any element runs.
	e = newEnv(t, set)
	_, err := e.run("ff", `{}`, 22)
	wantErr(t, "list", err, "index out of bounds: 2")
	if len(e.r.events()) != 0 {
		t.Errorf("an element ran before the list was evaluated: %v", e.r.events())
	}
}

// inProgressCase is one path of an active procedure with the external calls it
// makes and the in_progress text of each.
type inProgressCase struct {
	name, proc, payload string
	prep                func(e *env)
	calls               []string // the external calls, in order
	texts               []string // the run's text when the InProgress before calls[i] fails
}

func inProgressCases() []inProgressCase {
	linkPayload := `{"link":"` + linkKey + `","record":"N1","alert":0}`
	member := "member." + hash(alertName) + ".5.N1.0"
	lk := func(what string) string { return "linker: in progress before the " + what + ": boom" }
	tk := func(what string) string { return "ticket: in progress before the " + what + ": boom" }
	cl := func(what string) string { return "closure: in progress before the " + what + ": boom" }
	return []inProgressCase{
		{"linking, absent link", "linking", `{"record":"N1","alert":0}`,
			func(e *env) { e.records.set(recordKey, goodRecord) },
			[]string{"get records N1", "get data " + linkKey, "create data " + linkKey, "create data " + member, "publish aegis.link linking:5"},
			[]string{lk("record read"), lk("link read"), lk("link write"), lk("member write"), lk("publish")}},
		{"linking, closed link", "linking", `{"record":"N1","alert":0}`,
			func(e *env) {
				e.records.set(recordKey, goodRecord)
				e.data.set(linkKey, `{"state":"closed","ticket":"T1","episode":"3"}`)
			},
			[]string{"get records N1", "get data " + linkKey, "put data " + linkKey, "create data " + member, "publish aegis.link linking:5"},
			[]string{lk("record read"), lk("link read"), lk("link write"), lk("member write"), lk("publish")}},
		{"ticket, create", "ticket", linkPayload,
			func(e *env) {
				e.records.set(recordKey, goodRecord)
				e.data.set(linkKey, `{"state":"open","episode":"7"}`)
			},
			[]string{"get data " + linkKey, "get records N1", "resolve OPS", "create 0-1", "create data ticket.OPS-1", "stage ticket_created.OPS-1", "put data " + linkKey},
			[]string{tk("link read"), tk("record read"), tk("resolve"), tk("create"), tk("index write"), tk("ticket-created outbox write"), tk("link write")}},
		{"ticket, comment", "ticket", linkPayload,
			func(e *env) {
				e.records.set(recordKey, goodRecord)
				e.data.set(linkKey, openLinkT1)
			},
			[]string{"get data " + linkKey, "get records N1", "poll T1", "comment T1", "stage ticket_repeat.T1.5"},
			[]string{tk("link read"), tk("record read"), tk("poll"), tk("comment"), tk("ticket-repeat outbox write")}},
		{"ticket, closure event", "ticket", linkPayload,
			func(e *env) {
				e.records.set(recordKey, goodRecord)
				e.data.set(linkKey, openLinkT1)
				e.yt.resolved = true
			},
			[]string{"get data " + linkKey, "get records N1", "poll T1", "publish aegis.youtrack ticket:5"},
			[]string{tk("link read"), tk("record read"), tk("poll"), tk("publish")}},
		{"closure", "closure", `{"issue":"T1","resolved":true}`,
			func(e *env) {
				e.data.set("ticket.T1", `{"link":"`+linkKey+`"}`)
				e.data.set(linkKey, openLinkT1)
			},
			[]string{"get data ticket.T1", "get data " + linkKey, "stage ticket_closed.T1.7", "put data " + linkKey},
			[]string{cl("index read"), cl("link read"), cl("ticket-closed outbox write"), cl("link write")}},
	}
}

// TestStepInProgress verifies one InProgress directly before each external
// call of the active procedures, including action calls; a failing k-th
// InProgress fails with the step's text and the call is not made; the HTTP
// procedure makes no InProgress call.
// See openspec/specs/procedure-runtime/spec.md, PRC-16.
func TestStepInProgress(t *testing.T) {
	set := loadNow(t)
	for _, c := range inProgressCases() {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, set)
			c.prep(e)
			if _, err := e.run(c.proc, c.payload, 5); err != nil {
				t.Fatal(err)
			}
			want := []string{}
			for _, call := range c.calls {
				want = append(want, "inprogress", call)
			}
			if got := e.r.events(); strings.Join(got, "|") != strings.Join(want, "|") {
				t.Fatalf("calls\n got  %v\n want %v", got, want)
			}
			for k := 1; k <= len(c.calls); k++ {
				e := newEnv(t, set)
				c.prep(e)
				m := &fakeMsg{r: e.r, data: []byte(c.payload), seq: 5, failAt: k, failErr: errBoom}
				err := e.rn.RunBus(context.Background(), e.proc(c.proc), m)
				wantErr(t, c.name+" k="+strconv.Itoa(k), err, c.texts[k-1])
				if !errors.Is(err, errBoom) {
					t.Errorf("k=%d: cause lost", k)
				}
				ev := e.r.events()
				if len(ev) != 2*k-1 || ev[len(ev)-1] != "inprogress" {
					t.Errorf("k=%d: calls after the failed InProgress: %v", k, ev)
				}
			}
		})
	}
	t.Run("youtrack over HTTP", func(t *testing.T) {
		e := newEnv(t, set)
		srv := httptest.NewServer(e.rn.HTTPHandler(e.proc("youtrack")))
		defer srv.Close()
		resp, err := http.Post(srv.URL, "application/json", strings.NewReader(`{"issue":"T1","resolved":true}`))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		ev := e.r.events()
		if resp.StatusCode != 200 || len(ev) != 1 || !strings.HasPrefix(ev[0], "publish aegis.youtrack youtrack:") {
			t.Errorf("status %d calls %v", resp.StatusCode, ev)
		}
	})
}
