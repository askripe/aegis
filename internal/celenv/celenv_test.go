package celenv

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
)

// procScope is the scope of an expression of a procedure with the earlier
// step names names.
func procScope(names ...string) Scope {
	return Scope{Root: RootInput, Fields: InputFields, Names: names}
}

// eval compiles src in sc and evaluates it with vars.
func eval(t *testing.T, env *Env, src string, sc Scope, vars Vars) (Value, error) {
	t.Helper()
	p, err := env.Compile(src, sc)
	if err != nil {
		t.Fatalf("compile %q: %v", src, err)
	}
	return p.Eval(vars)
}

// evalJSON evaluates src and returns its value as JSON.
func evalJSON(t *testing.T, env *Env, src string, sc Scope, vars Vars) string {
	t.Helper()
	v, err := eval(t, env, src, sc, vars)
	if err != nil {
		t.Fatalf("%s: %v", src, err)
	}
	b, err := v.JSON(nil)
	if err != nil {
		t.Fatalf("%s: %v", src, err)
	}
	return string(b)
}

func newEnv(t *testing.T) *Env {
	t.Helper()
	env, err := New()
	if err != nil {
		t.Fatal(err)
	}
	return env
}

const inputProc = `name: in
listen:
  subject: aegis.in
steps:
  - do: store_put
    store: data
    mode: overwrite
    key: '"out"'
    value: >-
      {"id": input.id, "raw": input.raw, "a": input.data.a,
      "a_int": type(input.data.a) == int, "b_int": type(input.data.b) == int,
      "c_int": type(input.data.c) == int, "d_int": type(input.data.d) == int,
      "big_int": type(input.data.big) == int, "max_int": type(input.data.max) == int,
      "dup": input.data.dup}
`

const inputHTTP = `name: inh
listen:
  http: /v1/inh
steps:
  - do: store_put
    store: data
    mode: overwrite
    key: '"out"'
    value: '{"id": input.id, "raw": input.raw}'
`

const bareProc = `name: bare
listen:
  subject: aegis.bare
steps:
  - do: log
    message: m
    fields: '{}'
`

// TestCELInput verifies input.id, input.data decoding and number handling,
// parse errors, and input.raw.
// See openspec/specs/procedure-runtime/spec.md, PRC-6.
func TestCELInput(t *testing.T) {
	r := newTestRig(t, map[string]string{"in.yaml": inputProc, "inh.yaml": inputHTTP, "bare.yaml": bareProc})
	payload := "{\"a\":7, \"b\":7.0,\"c\":1e0,\"d\":1.5,\"big\":9223372036854775808,\"max\":9223372036854775807,\"dup\":1,\"dup\":2}\n"
	for _, seq := range []uint64{7, 120, 18446744073709551615} {
		if err := r.Run("in", payload, seq); err != nil {
			t.Fatal(err)
		}
		want := `{"id":"` + map[uint64]string{7: "7", 120: "120", 18446744073709551615: "18446744073709551615"}[seq] +
			`","raw":"{\"a\":7, \"b\":7.0,\"c\":1e0,\"d\":1.5,\"big\":9223372036854775808,\"max\":9223372036854775807,\"dup\":1,\"dup\":2}\n",` +
			`"a":7,"a_int":true,"b_int":false,"c_int":false,"d_int":false,"big_int":false,"max_int":true,"dup":2}`
		if got := r.Value("out"); got != want {
			t.Errorf("seq %d:\n got  %s\n want %s", seq, got, want)
		}
	}
	// The double kind itself (the type name double is refused in CEL, so it is
	// asserted in Go): each of these numbers is a CEL double, 7 and the max
	// int64 a CEL int.
	for text, want := range map[string]any{
		`7.0`: float64(7), `1e0`: float64(1), `1.5`: 1.5, `9223372036854775808`: float64(9223372036854775808),
		`7`: int64(7), `9223372036854775807`: int64(9223372036854775807),
	} {
		v, err := DecodeJSON([]byte(text))
		if err != nil {
			t.Fatalf("DecodeJSON(%q): %v", text, err)
		}
		n, err := v.Native()
		if err != nil || n != want {
			t.Errorf("DecodeJSON(%q).Native() = %T %v %v, want %T %v", text, n, n, err, want, want)
		}
		wantType := map[bool]string{true: "double", false: "int"}[fmt.Sprintf("%T", want) == "float64"]
		if got := v.TypeName(); got != wantType {
			t.Errorf("DecodeJSON(%q) type %s, want %s", text, got, wantType)
		}
	}
	d, err := DecodeJSON([]byte(`{"b":7.0,"c":1e0,"d":1.5,"big":9223372036854775808}`))
	if err != nil {
		t.Fatal(err)
	}
	dn, err := d.Native()
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]float64{"b": 7, "c": 1, "d": 1.5, "big": 9223372036854775808} {
		if got, ok := dn.(map[string]any)[k].(float64); !ok || got != want {
			t.Errorf("input.data.%s = %T %v, want float64 %v", k, dn.(map[string]any)[k], dn.(map[string]any)[k], want)
		}
	}
	// The parse: the texts of json.Unmarshal, also as a bus run's own text.
	for text, want := range map[string]string{
		`1e400`:         "json: cannot unmarshal number 1e400 into Go value of type float64",
		`{"a":[1e400]}`: "json: cannot unmarshal number 1e400 into Go value of type float64",
		`{}x`:           "invalid character 'x' after top-level value",
		`{"a":`:         "unexpected end of JSON input",
		``:              "unexpected end of JSON input",
		`{} {}`:         "invalid character '{' after top-level value",
	} {
		if _, err := DecodeJSON([]byte(text)); err == nil || err.Error() != want {
			t.Errorf("DecodeJSON(%q) = %v, want %q", text, err, want)
		}
		if err := r.Run("bare", text, 1); err == nil || err.Error() != want {
			t.Errorf("run on %q = %v, want %q", text, err, want)
		}
	}
	// HTTP: a 26-character ULID, the body exactly.
	srv := httptest.NewServer(r.HTTPHandler("inh"))
	defer srv.Close()
	ids := map[string]bool{}
	for i := 0; i < 2; i++ {
		body := "{\"x\": \"é\" }"
		resp, err := http.Post(srv.URL, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		out := r.Value("out")
		m := regexp.MustCompile(`^\{"id":"([0-9A-HJKMNP-TV-Z]{26})","raw":"\{\\"x\\": \\"é\\" \}"\}$`).FindStringSubmatch(out)
		if resp.StatusCode != 200 || m == nil {
			t.Fatalf("status %d out %s", resp.StatusCode, out)
		}
		ids[m[1]] = true
	}
	if len(ids) != 2 {
		t.Errorf("the same id twice")
	}
}

// TestCELFunctions verifies every function in the closed CEL surface.
// See openspec/specs/procedure-runtime/spec.md, PRC-7.
func TestCELFunctions(t *testing.T) {
	env := newEnv(t)
	sc := procScope("x")
	h := sha256.Sum256([]byte("N1"))
	for src, want := range map[string]string{
		`sha256("N1")`:         `"` + hex.EncodeToString(h[:]) + `"`,
		`sha256("é")`:          `"` + func() string { h := sha256.Sum256([]byte("é")); return hex.EncodeToString(h[:]) }() + `"`,
		`json_decode(b"null")`: `null`,
		`json_decode(b"{\"a\":[1,2.5,\"s\",true,null]}")`:         `{"a":[1,2.5,"s",true,null]}`,
		`type(json_decode(b"7")) == int`:                          `true`,
		`type(json_decode(b"7.0")) == int`:                        `false`,
		`json_kind(json_decode(b"{}"))`:                           `"object"`,
		`json_kind(json_decode(b"[]"))`:                           `"array"`,
		`json_kind(json_decode(b"\"s\""))`:                        `"string"`,
		`json_kind(json_decode(b"1"))`:                            `"number"`,
		`json_kind(json_decode(b"1.5"))`:                          `"number"`,
		`json_kind(json_decode(b"false"))`:                        `"bool"`,
		`json_kind(json_decode(b"null"))`:                         `"null"`,
		`json_kind(null)`:                                         `"null"`,
		`json_member_text("{\"a\":1,\"a\":2}", "a")`:              `"2"`,
		`json_member_text("{\"alert\": 1.0 , \"b\":2}", "alert")`: `"1.0"`,
		`json_member_text("{\"a\": {\"b\": [1, 2]} }", "a")`:      `"{\"b\": [1, 2]}"`,
		`"abcdef".substring(2)`:                                   `"cdef"`,
		`"abcdef".substring(1, 3)`:                                `"bc"`,
		`"aé1".substring(1)`:                                      `"é1"`,
		`size("é1")`:                                              `2`,
		`size(bytes("é1"))`:                                       `3`,
		`size([1, 2, 3])`:                                         `3`,
		`size({"a": 1})`:                                          `1`,
		`string(12)`:                                              `"12"`,
		`string(true)`:                                            `"true"`,
		`string(b"ab")`:                                           `"ab"`,
		`bytes("é") == b"\xc3\xa9"`:                               `true`,
		`type(1) == int && type("") == string && type(true) == bool && type({}) == map`: `true`,
		`type(1.5) == int`:   `false`,
		`has({"k": null}.k)`: `true`,
		`has({"k": 1}.j)`:    `false`,
		`1 == 1 && 1 != 2 && 1 < 2 && 2 >= 2 && !(1 >= 2)`: `true`,
		`"a" + "b"`:                 `"ab"`,
		`1 + 2`:                     `3`,
		`[1] + [2]`:                 `[1,2]`,
		`false || true ? "t" : "f"`: `"t"`,
		`[10, 20][1]`:               `20`,
		`{"a": 5}["a"]`:             `5`,
	} {
		if got := evalJSON(t, env, src, sc, nil); got != want {
			t.Errorf("%s = %s, want %s", src, got, want)
		}
	}
	for src, want := range map[string]string{
		`json_decode(b"x")`:             "invalid character 'x' looking for beginning of value",
		`json_decode(b"{}x")`:           "invalid character 'x' after top-level value",
		`json_decode(b"")`:              "unexpected end of JSON input",
		`json_decode(b"1e400")`:         "json: cannot unmarshal number 1e400 into Go value of type float64",
		`json_decode(b"[1, -1e400]")`:   "json: cannot unmarshal number -1e400 into Go value of type float64",
		`json_member_text("[1]", "a")`:  "json_member_text: json: cannot unmarshal array into Go value of type map[string]json.RawMessage",
		`json_member_text("1", "a")`:    "json_member_text: json: cannot unmarshal number into Go value of type map[string]json.RawMessage",
		`json_member_text("{}", "a")`:   `json_member_text: the object has no member "a"`,
		`json_member_text("{x", "a")`:   "json_member_text: invalid character 'x' looking for beginning of object key string",
		`json_kind(b"x")`:               "json_kind: a bytes value has no JSON kind",
		`json_member_text("null", "a")`: "json_member_text: the document is not a JSON object",
	} {
		_, err := eval(t, env, src, sc, nil)
		if err == nil || err.Error() != want {
			t.Errorf("%s: error %v, want %q", src, err, want)
		}
	}
	// The Go side of json_member_text.
	if s, err := MemberText(`{"alert": 1.0 , "b":2}`, "alert"); err != nil || s != "1.0" {
		t.Errorf("MemberText %q %v", s, err)
	}
	// json_decode of 7.0 is a CEL double, asserted in Go.
	if v, err := eval(t, newEnv(t), `json_decode(b"7.0")`, procScope(), nil); err != nil || v.TypeName() != "double" {
		t.Errorf("json_decode(b\"7.0\") = %v %v, want a double", v, err)
	} else if n, err := v.Native(); err != nil || n != float64(7) {
		t.Errorf("json_decode(b\"7.0\") native %T %v %v", n, n, err)
	}
}

const evalProc = `name: ev
listen:
  subject: aegis.ev
use: [em]
steps:
  - name: w
    do: compute
    when: 'input.data.when_err ? [1][5] == 1 : true'
    value: '"w"'
  - name: skip
    do: compute
    when: 'false'
    value: '[1][5]'
  - name: c
    do: call
    when: 'input.data.call'
    action: em.a
    with: {p: '[1][input.data.i]'}
  - name: ok
    do: compute
    value: 'input.data.v'
    error: '"never " + string([1][9])'
  - name: bad
    do: compute
    when: 'input.data.bad'
    value: '[1][3]'
    error: '"worded " + string([1][9])'
  - do: assert
    checks:
      - that: 'input.data.check'
        error: '"check " + string([1][9])'
  - do: assert
    when: 'input.data.nc'
    checks:
      - check: em.k
        with: {p: '[1][input.data.i]'}
  - do: log
    message: m
    fields: '{"w": w, "skip": skip, "c": c, "ok": ok}'
`

const evalModule = `module: em
checks:
  k:
    params: [p]
    all:
      - that: 'params.p == 1'
        error: '"k"'
actions:
  a:
    params: [p]
    steps:
      - do: return
        value: 'params.p'
`

// TestCELEvaluation verifies evaluation order, failure handling, and checked facts.
// See openspec/specs/procedure-runtime/spec.md, PRC-8.
func TestCELEvaluation(t *testing.T) {
	env := newEnv(t)
	sc := procScope("x")
	null := Vars{"x": Null()}
	for src, want := range map[string]string{
		`false && x.y.z`:        `false`,
		`x == null || x.y.z`:    `true`,
		`x.y.z || true`:         `true`,
		`type({"a": 1}) == map`: `true`,
		`type([1]) == map`:      `false`,
		`type(x) == map`:        `false`,
		`type(x) == string`:     `false`,
		`type("s") == string`:   `true`,
	} {
		if got := evalJSON(t, env, src, sc, null); got != want {
			t.Errorf("%s = %s, want %s", src, got, want)
		}
	}
	if _, err := eval(t, env, `[1][3]`, sc, nil); err == nil || !strings.Contains(err.Error(), "index out of bounds") {
		t.Errorf("index past the end: %v", err)
	}

	r := newTestRig(t, map[string]string{"ev.yaml": evalProc, "modules/em.yaml": evalModule})
	base := `"when_err":false,"call":false,"i":0,"v":"v","bad":false,"check":true,"nc":false`
	run := func(over string) error { return r.Run("ev", "{"+base+","+over+"}", 1) }
	// The happy path: arguments of a skipped step and the with of an unreached
	// call are not evaluated; an error text is not evaluated without its failure.
	if err := r.Run("ev", "{"+base+"}", 1); err != nil {
		t.Fatal(err)
	}
	if l := r.Logs(); !strings.Contains(l, `"w":"w","skip":null,"c":null,"ok":"v"}`) {
		t.Errorf("line %s", l)
	}
	for _, c := range []struct{ over, text string }{
		{`"when_err":true`, "index out of bounds: 5"},        // an error in when fails the step
		{`"call":true,"i":4`, "index out of bounds: 4"},      // with evaluated when the call is reached
		{`"bad":true`, "index out of bounds: 3"},             // a failing error text leaves the core's text
		{`"check":false`, `check "input.data.check" failed`}, // the same for a check entry
	} {
		if err := run(c.over); err == nil || err.Error() != c.text {
			t.Errorf("%s: %v, want %q", c.over, err, c.text)
		}
	}
	// The with of a call or of a named check entry is evaluated only after its
	// when: with when false a with that would fail is never evaluated.
	for _, over := range []string{`"call":false,"i":4`, `"nc":false,"i":4`} {
		r.ResetLogs()
		if err := run(over); err != nil {
			t.Errorf("%s: %v", over, err)
		}
		if l := r.Logs(); !strings.Contains(l, `"w":"w","skip":null,"c":null,"ok":"v"}`) {
			t.Errorf("%s: line %s", over, l)
		}
	}
	if err := run(`"nc":true,"i":4`); err == nil || err.Error() != "index out of bounds: 4" {
		t.Errorf("named check with reached: %v", err)
	}
	if err := run(`"nc":true,"i":0`); err != nil {
		t.Errorf("named check passes: %v", err)
	}
	r.ResetLogs()
	if err := run(`"call":true,"i":0`); err != nil {
		t.Fatal(err)
	}
	if l := r.Logs(); !strings.Contains(l, `"c":1,`) {
		t.Errorf("call output %s", l)
	}
}

const scopeProc = `name: sc
listen:
  subject: aegis.sc
use: [sm]
steps:
  - name: a
    do: compute
    value: 'input.data.v'
  - do: if
    that: 'input.data.branch'
    then:
      - name: inb
        do: compute
        value: '"in branch"'
  - name: sk
    do: compute
    when: 'input.data.branch'
    value: '"not skipped"'
  - name: c
    do: call
    action: sm.act
    with: {p: 'a'}
  - do: assert
    checks:
      - check: sm.chk
        with: {p: 'a'}
  - do: store_put
    store: data
    mode: overwrite
    key: '"out"'
    value: '{"a": a, "inb": inb, "sk": sk, "c": c, "id": input.id}'
`

const scopeModule = `module: sm
checks:
  chk:
    params: [p]
    all:
      - that: 'params.p != "bad"'
        error: '"p is " + params.p'
actions:
  act:
    params: [p]
    steps:
      - name: a
        do: compute
        value: '"own " + params.p'
      - do: return
        value: '{"a": a, "p": params.p}'
`

// TestCELScopes verifies lexical visibility for procedures, actions, and named checks.
// See openspec/specs/procedure-runtime/spec.md, PRC-5.
func TestCELScopes(t *testing.T) {
	r := newTestRig(t, map[string]string{"sc.yaml": scopeProc, "modules/sm.yaml": scopeModule})
	for _, c := range []struct{ payload, out string }{
		{`{"v":"x","branch":false}`, `{"a":"x","inb":null,"sk":null,"c":{"a":"own x","p":"x"},"id":"3"}`},
		{`{"v":"x","branch":true}`, `{"a":"x","inb":"in branch","sk":"not skipped","c":{"a":"own x","p":"x"},"id":"3"}`},
	} {
		if err := r.Run("sc", c.payload, 3); err != nil {
			t.Fatal(err)
		}
		if got := r.Value("out"); got != c.out {
			t.Errorf("%s:\n got  %s\n want %s", c.payload, got, c.out)
		}
	}
	if err := r.Run("sc", `{"v":"bad","branch":false}`, 3); err == nil || err.Error() != "p is bad" {
		t.Errorf("named check: %v", err)
	}
	// What a module cannot see is refused at load time.
	for name, mod := range map[string]string{
		"input in an action":              strings.Replace(scopeModule, `'"own " + params.p'`, `'"own " + input.id'`, 1),
		"caller's name in action":         strings.Replace(scopeModule, `'"own " + params.p'`, `'"own " + string(c)'`, 1),
		"caller's earlier name in action": strings.Replace(scopeModule, `'"own " + params.p'`, `'"own " + sk'`, 1),
		"input in a named check":          strings.Replace(scopeModule, `'params.p != "bad"'`, `'input.id != "bad"'`, 1),
		"a step name in a check":          strings.Replace(scopeModule, `'params.p != "bad"'`, `'a != "bad"'`, 1),
		"undeclared parameter":            strings.Replace(scopeModule, `'params.p != "bad"'`, `'params.q != "bad"'`, 1),
	} {
		if err := loadProcedures(t, writeDir(t, map[string]string{"sc.yaml": scopeProc, "modules/sm.yaml": mod})); err == nil {
			t.Errorf("%s: loaded", name)
		}
	}
	if err := loadProcedures(t, writeDir(t, map[string]string{"sc.yaml": strings.Replace(scopeProc, `'{"a": a,`, `'{"a": params.p,`, 1), "modules/sm.yaml": scopeModule})); err == nil {
		t.Errorf("params in a procedure: loaded")
	}
}

const writtenProc = `name: wj
listen:
  subject: aegis.wj
steps:
  - do: store_put
    store: data
    mode: overwrite
    key: '"out"'
    value: '{"z": 1, "a": "<&>", "m": {"y": input.data.n, "b": [true, null]}, "e": input.id}'
  - do: publish_event
    subject: aegis.wj
    data: '{"state": "open", "episode": input.id, "n": input.data.n, "s": "\u00e9\n"}'
  - do: log
    message: written
    fields: '{"z": 1, "a": "<&>", "e": input.id}'
`

// TestCELWrittenJSON verifies that written values keep literal key order,
// encoding/json compactness and escaping, and CEL integers as integers.
// See openspec/specs/procedure-runtime/spec.md, PRC-8.
func TestCELWrittenJSON(t *testing.T) {
	env := newEnv(t)
	sc := procScope("episode", "key", "r")
	vars := Vars{"episode": String("7"), "key": String("link.h"), "r": String("N1")}
	for src, want := range map[string]string{
		// Active linking-procedure link literals.
		`{"state": "open", "episode": episode}`:                                        `{"state":"open","episode":"7"}`,
		`{"link": key, "episode": episode, "record": r, "alert": 0}`:                   `{"link":"link.h","episode":"7","record":"N1","alert":0}`,
		`{"link": key, "record": r, "alert": 3}`:                                       `{"link":"link.h","record":"N1","alert":3}`,
		`{"state": "closed", "ticket": "T1", "episode": episode}`:                      `{"state":"closed","ticket":"T1","episode":"7"}`,
		`{"issue": "T1", "resolved": true}`:                                            `{"issue":"T1","resolved":true}`,
		`{"z": "<a&b>", "a": 9223372036854775807, "n": null, "l": [{"y": 1, "b": 2}]}`: `{"z":"\u003ca\u0026b\u003e","a":9223372036854775807,"n":null,"l":[{"b":2,"y":1}]}`,
	} {
		p, err := env.Compile(src, sc)
		if err != nil {
			t.Fatal(err)
		}
		v, err := p.Eval(vars)
		if err != nil {
			t.Fatal(err)
		}
		b, err := v.JSON(p.LiteralKeys())
		if err != nil || string(b) != want {
			t.Errorf("%s = %s %v, want %s", src, b, err, want)
		}
	}
	r := newTestRig(t, map[string]string{"wj.yaml": writtenProc})
	if err := r.Run("wj", `{"n":5}`, 7); err != nil {
		t.Fatal(err)
	}
	if got := r.Value("out"); got != `{"z":1,"a":"\u003c\u0026\u003e","m":{"b":[true,null],"y":5},"e":"7"}` {
		t.Errorf("store value %s", got)
	}
	if ev := r.Events(); len(ev) != 1 || ev[0] != `{"state":"open","episode":"7","n":5,"s":"é\n"}` {
		t.Errorf("event %q", ev)
	}
	// A log line keeps the literal's order after the frame, and its fields are
	// written with encoding/json escaping required by the runtime contract.
	// See openspec/specs/procedure-runtime/spec.md, PRC-8.
	if l := strings.TrimSpace(r.Logs()); l != `{"level":"INFO","msg":"written","consumer":"wj","seq":7,"z":1,"a":"\u003c\u0026\u003e","e":"7"}` {
		t.Errorf("line %s", l)
	}
	// The active linking literal writes the exact expected bytes.
	ps, err := nowLinkingValues(t, "../../procedures/now")
	if err != nil {
		t.Fatal(err)
	}
	if len(ps) == 0 {
		t.Fatal("no if step in the NOW linking procedure")
	}
	for _, p := range ps {
		v, err := p.Eval(Vars{"episode": String("7")})
		if err != nil {
			t.Fatal(err)
		}
		if b, err := v.JSON(p.LiteralKeys()); err != nil || string(b) != `{"state":"open","episode":"7"}` {
			t.Errorf("linking link value %s %v", b, err)
		}
	}
}
