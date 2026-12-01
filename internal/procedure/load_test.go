package procedure

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const nowDir = "../../procedures/now"

// copyNow copies the active procedure files into a temporary directory and applies edit
// to the file rel (a path under the directory) when rel is not empty; a rel
// that names no active file is created with edit("").
func copyNow(t *testing.T, rel string, edit func(string) string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, ModulesDir), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, sub := range []string{"", ModulesDir} {
		files, err := filepath.Glob(filepath.Join(nowDir, sub, "*.yaml"))
		if err != nil || len(files) == 0 {
			t.Fatalf("no NOW files in %s: %v", filepath.Join(nowDir, sub), err)
		}
		for _, f := range files {
			b, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			r := filepath.Join(sub, filepath.Base(f))
			s := string(b)
			if r == rel {
				s = edit(s)
			}
			if err := os.WriteFile(filepath.Join(dir, r), []byte(s), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	if rel != "" {
		if _, err := os.Stat(filepath.Join(dir, rel)); err != nil {
			if err := os.WriteFile(filepath.Join(dir, rel), []byte(edit("")), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	return dir
}

// loadCase is one directory of active files with one change.
type loadCase struct {
	name, file string
	edit       func(string) string
}

// repl returns an edit that replaces the first old by new; the fixture text
// must be there.
func repl(t *testing.T, old, new string) func(string) string {
	return func(s string) string {
		if !strings.Contains(s, old) {
			t.Fatalf("fixture text %q not found", old)
		}
		return strings.Replace(s, old, new, 1)
	}
}

// file returns an edit that gives the whole file text.
func file(text string) func(string) string { return func(string) string { return text } }

// runRefused asserts for each case that the load fails with ErrInvalid, the
// error names the changed file followed by the case's expected reason
// (refusalReasons), and no set is returned.
func runRefused(t *testing.T, cases []loadCase) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := copyNow(t, c.file, c.edit)
			set, err := Load(dir)
			if err == nil || set != nil {
				t.Fatalf("loaded (set %v), want an error", set != nil)
			}
			if !errors.Is(err, ErrInvalid) {
				t.Errorf("error %q is not ErrInvalid", err)
			}
			if !strings.Contains(err.Error(), filepath.Join(dir, c.file)) {
				t.Errorf("error %q does not name %s", err, c.file)
			}
			reason, ok := refusalReasons[t.Name()]
			if !ok || reason == "" {
				t.Fatalf("no expected reason for %s (error %q)", t.Name(), err)
			}
			if !strings.Contains(err.Error(), filepath.Join(dir, c.file)+": "+reason) {
				t.Errorf("error %q, want the reason %q after the file name", err, reason)
			}
		})
	}
}

// runAccepted asserts that each case loads.
func runAccepted(t *testing.T, cases []loadCase) {
	t.Helper()
	for _, c := range cases {
		t.Run("accepted "+c.name, func(t *testing.T) {
			if _, err := Load(copyNow(t, c.file, c.edit)); err != nil {
				t.Fatalf("load: %v", err)
			}
		})
	}
}

// TestLoadNowFiles verifies that active files load into four procedures and
// two modules with every declared step; link writes follow the
// single-writer rule; a module file outside modules/ is not a module.
func TestLoadNowFiles(t *testing.T) {
	set, err := Load(nowDir)
	if err != nil {
		t.Fatal(err)
	}
	got := []string{}
	for _, p := range set.Procedures {
		got = append(got, p.Name+"="+p.Subject+p.HTTPPath)
	}
	if strings.Join(got, " ") != "closure=aegis.youtrack linking=aegis.alert ticket=aegis.link youtrack=/v1/youtrack" {
		t.Errorf("procedures %v", got)
	}
	if h := set.HTTPProcedures(); len(h) != 1 || h[0].Name != "youtrack" {
		t.Errorf("HTTP procedures %v", h)
	}
	if len(set.Modules) != 2 || set.Modules["records"] == nil || set.Modules["links"] == nil {
		t.Errorf("modules %v", set.Modules)
	}
	// Every step: type, name, arguments (names and CEL sources), when,
	// for_each and nesting, as the six files state them.
	want := nowGolden
	if d := dumpSet(set); d != want {
		gl, wl := strings.Split(d, "\n"), strings.Split(string(want), "\n")
		for i := 0; i < len(gl) || i < len(wl); i++ {
			var g, w string
			if i < len(gl) {
				g = gl[i]
			}
			if i < len(wl) {
				w = wl[i]
			}
			if g != w {
				t.Errorf("line %d:\n got  %s\n want %s", i+1, g, w)
				break
			}
		}
	}

	// Single writer per link transition: the store_put steps
	// whose value is a link value (a literal with "state").
	writes := map[string][]string{}
	var walk func(owner string, list []*Step)
	walk = func(owner string, list []*Step) {
		for _, s := range list {
			if s.Do == DoStorePut && strings.Contains(s.Value.Source(), `"state"`) {
				writes[owner] = append(writes[owner], s.Mode+" "+s.Value.Source())
			}
			walk(owner, s.Then)
			walk(owner, s.Else)
		}
	}
	for _, p := range set.Procedures {
		walk(p.Name, p.Steps)
	}
	for _, m := range set.Modules {
		for _, a := range m.Actions {
			walk("module "+m.Name, a.Steps)
		}
	}
	wantWrites := map[string][]string{
		"linking": { // absent / closed -> open
			`create {"state": "open", "episode": episode}`,
			`overwrite {"state": "open", "episode": episode}`,
		},
		"ticket":  {`overwrite {"state": "open", "ticket": new_ticket, "episode": link.episode}`}, // open -> open with ticket
		"closure": {`overwrite {"state": "closed", "ticket": tid, "episode": link.episode}`},      // open with ticket -> closed
	}
	if len(writes) != len(wantWrites) {
		t.Errorf("link writers %v", writes)
	}
	for p, w := range wantWrites {
		if strings.Join(writes[p], "|") != strings.Join(w, "|") {
			t.Errorf("link writes of %s = %v, want %v", p, writes[p], w)
		}
	}
	// linking writes the link only when it is absent (create) or closed (opens).
	lk := set.Procedure("linking")
	for _, s := range lk.Steps {
		if s.Do == DoIf && (s.That.Source() != "link == null" || s.Else[0].When.Source() != "opens") {
			t.Errorf("linking if %s / %s", s.That.Source(), s.Else[0].When.Source())
		}
	}
	// ticket writes the ticket only when the open link has none; closure only
	// for the open link of the issue.
	if s := stepWithMessage(set.Procedure("ticket").Steps, "ticket skipped"); s == nil || s.When.Source() != `link.state != "open"` {
		t.Errorf("ticket: no skip of a link that is not open")
	}
	if s := stepWithMessage(set.Procedure("closure").Steps, "closure skipped"); s == nil {
		t.Errorf("closure: no skip")
	}

	t.Run("module file outside modules", func(t *testing.T) {
		dir := copyNow(t, "zz.yaml", file("module: zz\nchecks:\n  c:\n    all:\n      - that: 'true'\n        error: '\"x\"'\n"))
		if set, err := Load(dir); err == nil || set != nil || !strings.Contains(err.Error(), filepath.Join(dir, "zz.yaml")) {
			t.Fatalf("a module file in the procedures directory loaded: %v", err)
		}
	})
	t.Run("only modules of modules/", func(t *testing.T) {
		dir := copyNow(t, "", nil)
		if err := os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("module: zz\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		set, err := Load(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(set.Modules) != 2 || len(set.Procedures) != 4 {
			t.Fatalf("modules %d procedures %d", len(set.Modules), len(set.Procedures))
		}
	})
}

func stepWithMessage(list []*Step, msg string) *Step {
	for _, s := range list {
		if s.Message == msg {
			return s
		}
	}
	return nil
}

// TestLoadProcedureErrors verifies every procedure-level validation error.
// See openspec/specs/procedure-runtime/spec.md, PRC-4.
func TestLoadProcedureErrors(t *testing.T) {
	log := "steps:\n  - do: log\n    message: m\n    fields: '{}'\n"
	runRefused(t, []loadCase{
		{"unknown top-level field", "youtrack.yaml", repl(t, "name: youtrack", "name: youtrack\nwhen: 'true'")},
		{"missing name", "youtrack.yaml", repl(t, "name: youtrack\n", "")},
		{"missing listen", "zz.yaml", file("name: zz\n" + log)},
		{"missing steps", "zz.yaml", file("name: zz\nlisten:\n  subject: aegis.zz\n")},
		{"duplicate procedure name", "zz.yaml", file("name: youtrack\nlisten:\n  subject: aegis.zz\n" + log)},
		{"duplicate HTTP path", "zz.yaml", file("name: zz\nlisten:\n  http: /v1/youtrack\n" + log)},
		{"name upper case", "youtrack.yaml", repl(t, "name: youtrack", "name: YouTrack")},
		{"name with a dot", "youtrack.yaml", repl(t, "name: youtrack", "name: you.track")},
		{"both subject and http", "youtrack.yaml", repl(t, "http: /v1/youtrack", "http: /v1/youtrack\n  subject: aegis.x")},
		{"neither subject nor http", "zz.yaml", file("name: zz\nlisten: {}\n" + log)},
		{"unknown field in listen", "zz.yaml", file("name: zz\nlisten:\n  subject: aegis.zz\n  queue: q\n" + log)},
		{"listen not a map", "zz.yaml", file("name: zz\nlisten: aegis.zz\n" + log)},
		{"subject outside aegis.", "closure.yaml", repl(t, "subject: aegis.youtrack", "subject: other.youtrack")},
		{"subject aegis. with nothing after it", "closure.yaml", repl(t, "subject: aegis.youtrack", "subject: aegis.")},
		{"path /v1/alertmanager", "youtrack.yaml", repl(t, "/v1/youtrack", "/v1/alertmanager")},
		{"path not under /v1/", "youtrack.yaml", repl(t, "/v1/youtrack", "/v2/youtrack")},
		{"path without /v1/ slash", "youtrack.yaml", repl(t, "/v1/youtrack", "/v1youtrack")},
		{"empty steps", "zz.yaml", file("name: zz\nlisten:\n  subject: aegis.zz\nsteps: []\n")},
		{"error_prefix upper case", "closure.yaml", repl(t, "error_prefix: closure", "error_prefix: Closure")},
		{"error_prefix with a space", "closure.yaml", repl(t, "error_prefix: closure", "error_prefix: 'clo sure'")},
		{"payload_error with an HTTP trigger", "youtrack.yaml", repl(t, "steps:", "payload_error: '\"x\"'\nsteps:")},
		{"use not a list", "closure.yaml", repl(t, "use: [links]", "use: links")},
		{"use empty", "closure.yaml", repl(t, "use: [links]", "use: []")},
		{"use names no module file", "closure.yaml", repl(t, "use: [links]", "use: [links, nope]")},
		{"use names a module twice", "closure.yaml", repl(t, "use: [links]", "use: [links, links]")},
		{"return step in a procedure", "youtrack.yaml", repl(t, "  - do: log", "  - do: return\n    value: '1'\n  - do: log")},
		{"return step in a procedure branch", "zz.yaml", file("name: zz\nlisten:\n  subject: aegis.zz\nsteps:\n  - do: if\n    that: 'true'\n    then:\n      - do: return\n        value: '1'\n")},
		{"empty require", "closure.yaml", repl(t, "require:\n  - that: 'type(input.data) == map'\n    error: '\"payload is not a JSON object\"'", "require: []")},
	})
	runAccepted(t, []loadCase{
		{"control", "", nil},
		{"procedure without use", "zz.yaml", file("name: zz\nlisten:\n  subject: aegis.zz\n" + log)},
		{"two procedures on one subject", "zz.yaml", file("name: zz\nlisten:\n  subject: aegis.youtrack\n" + log)},
	})
}

// stepFile is a procedure zz on aegis.zz using links with one step (a YAML
// flow mapping).
func stepFile(step string) func(string) string {
	return file("name: zz\nlisten:\n  subject: aegis.zz\nuse: [links]\nsteps:\n  - " + step + "\n")
}

// actionFile is a module zz with one action a holding one step.
func actionFile(step string) func(string) string {
	return file("module: zz\nactions:\n  a:\n    params: [p]\n    steps:\n      - " + step + "\n")
}

// TestLoadStepErrors verifies every step-level validation error.
// See openspec/specs/procedure-runtime/spec.md, PRC-4 and PRC-9.
func TestLoadStepErrors(t *testing.T) {
	// A valid step of each type with the arguments it must carry; the
	// return step stands in an action.
	type base struct {
		do     string
		args   [][2]string // key, YAML value
		inMod  bool
		reqArg []string // the arguments the step must carry
	}
	bases := []base{
		{"compute", [][2]string{{"name", "c"}, {"value", "'1'"}}, false, []string{"value"}},
		{"store_get", [][2]string{{"name", "g"}, {"store", "data"}, {"key", `'"k"'`}}, false, []string{"store", "key"}},
		{"store_put", [][2]string{{"store", "data"}, {"mode", "overwrite"}, {"key", `'"k"'`}, {"value", "'1'"}}, false, []string{"store", "mode", "key", "value"}},
		{"publish_event", [][2]string{{"subject", "aegis.x"}, {"data", "'{}'"}}, false, []string{"subject"}},
		{"create_ticket", [][2]string{{"name", "t"}, {"project", "OPS"}, {"summary", `'"s"'`}, {"description", `'"d"'`}}, false, []string{"project", "summary", "description"}},
		{"comment", [][2]string{{"issue", `'"i"'`}, {"text", `'"t"'`}}, false, []string{"issue", "text"}},
		{"get_ticket", [][2]string{{"name", "p"}, {"issue", `'"i"'`}}, false, []string{"issue"}},
		{"log", [][2]string{{"message", "m"}, {"fields", "'{}'"}}, false, []string{"message", "fields"}},
		{"stop", [][2]string{{"message", "m"}, {"fields", "'{}'"}}, false, []string{"message", "fields"}},
		{"return", [][2]string{{"value", "'1'"}}, true, []string{"value"}},
		{"assert", [][2]string{{"checks", `[{that: 'true', error: '"x"'}]`}}, false, []string{"checks"}},
		{"if", [][2]string{{"that", "'true'"}, {"then", "[{do: log, message: m, fields: '{}'}]"}}, false, []string{"that", "then"}},
		{"call", [][2]string{{"action", "links.decode"}, {"with", `{raw: 'b"x"'}`}}, false, []string{"action", "with"}},
	}
	render := func(b base, drop string, extra ...string) string {
		parts := []string{"do: " + b.do}
		for _, a := range b.args {
			if a[0] != drop {
				parts = append(parts, a[0]+": "+a[1])
			}
		}
		parts = append(parts, extra...)
		return "{" + strings.Join(parts, ", ") + "}"
	}
	where := func(b base, step string) (string, func(string) string) {
		if b.inMod {
			return "modules/zz.yaml", actionFile(step)
		}
		return "zz.yaml", stepFile(step)
	}
	var ok, bad []loadCase
	for _, b := range bases {
		f, e := where(b, render(b, ""))
		ok = append(ok, loadCase{b.do, f, e})
		for _, a := range b.reqArg {
			f, e := where(b, render(b, a))
			bad = append(bad, loadCase{b.do + " without " + a, f, e})
		}
	}
	runAccepted(t, ok)
	runAccepted(t, []loadCase{
		{"if with else", "zz.yaml", stepFile("{do: if, that: 'true', then: [{do: log, message: m, fields: '{}'}], else: [{do: log, message: n, fields: '{}'}]}")},
		{"for_each on compute", "zz.yaml", stepFile("{do: compute, name: c, for_each: '[1, 2]', value: 'item + index'}")},
		// An unquoted YAML null of a name argument is the name null, as
		// tools/celcheck reads it.
		{"log message null", "zz.yaml", stepFile("{do: log, message: null, fields: '{}'}")},
		{"stop message ~", "zz.yaml", stepFile("{do: stop, message: ~, fields: '{}'}")},
		{"create_ticket project null", "zz.yaml", stepFile(`{do: create_ticket, name: t, project: null, summary: '"s"', description: '"d"'}`)},
	})
	// The null is read as the name null, not as an empty or other value.
	for _, c := range []struct{ name, step, want string }{
		{"log message null", "{do: log, message: null, fields: '{}'}", "message"},
		{"stop message ~", "{do: stop, message: ~, fields: '{}'}", "message"},
		{"create_ticket project null", `{do: create_ticket, name: t, project: null, summary: '"s"', description: '"d"'}`, "project"},
		{"store_get absent null", `{do: store_get, name: g, store: data, key: '"k"', absent: null}`, "absent"},
	} {
		t.Run("null name value "+c.name, func(t *testing.T) {
			set, err := Load(copyNow(t, "zz.yaml", stepFile(c.step)))
			if err != nil {
				t.Fatal(err)
			}
			st := set.Procedure("zz").Steps[0]
			got := map[string]string{"message": st.Message, "project": st.Project, "absent": st.Absent}[c.want]
			if got != AbsentNull {
				t.Errorf("%s = %q, want %q", c.want, got, AbsentNull)
			}
		})
	}
	// with may be left out when the action has no parameters
	t.Run("accepted call without with of an action without params", func(t *testing.T) {
		dir := copyNow(t, "modules/zz.yaml", file("module: zz\nactions:\n  a:\n    steps:\n      - {do: return, value: '1'}\n"))
		if err := os.WriteFile(filepath.Join(dir, "zz.yaml"), []byte("name: zz\nlisten:\n  subject: aegis.zz\nuse: [zz]\nsteps:\n  - {do: call, action: zz.a}\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(dir); err != nil {
			t.Fatal(err)
		}
	})

	tk := func(old, new string) loadCase { return loadCase{"", "ticket.yaml", repl(t, old, new)} }
	named := func(name string, c loadCase) loadCase { c.name = name; return c }
	bad = append(bad,
		loadCase{"unknown step type", "youtrack.yaml", repl(t, "do: log", "do: print")},
		loadCase{"unknown argument", "youtrack.yaml", repl(t, "do: log", "do: log\n    level: info")},
		named("duplicate step name in a procedure", tk("  - name: ticket_id", "  - name: link_raw")),
		named("duplicate step name across if branches", tk("      - name: poll", "      - name: ep8\n        do: compute\n        value: '1'\n      - name: poll")),
		loadCase{"duplicate step name in an action", "modules/links.yaml", repl(t, "      - do: return\n        value: 'link'", "      - name: link\n        do: compute\n        value: '1'\n      - do: return\n        value: 'link'")},
		loadCase{"step name not an identifier", "youtrack.yaml", repl(t, "name: event", "name: Event")},
		loadCase{"step name with a dash", "youtrack.yaml", repl(t, "name: event", "name: ev-ent")},
		loadCase{"step name starting with a digit", "youtrack.yaml", repl(t, "name: event", "name: 1event")},
	)
	for _, n := range []string{"input", "params", "item", "index", "cause", "in", "null", "true", "package", "return", "while",
		"bool", "bytes", "double", "int", "list", "map", "null_type", "string", "type", "uint"} {
		bad = append(bad, loadCase{"step named " + n, "youtrack.yaml", repl(t, "name: event", "name: '"+n+"'")})
	}
	for _, b := range bases {
		switch b.do {
		case "assert", "if", "stop", "return":
			f, e := where(b, render(b, "", "name: n"))
			bad = append(bad, loadCase{"name on " + b.do, f, e})
		}
		switch b.do {
		case "assert", "if", "stop", "return", "call":
			f, e := where(b, render(b, "", "for_each: '[1]'"))
			bad = append(bad, loadCase{"for_each on " + b.do, f, e})
		}
	}
	bad = append(bad,
		loadCase{"when on if", "zz.yaml", stepFile("{do: if, when: 'true', that: 'true', then: [{do: log, message: m, fields: '{}'}]}")},
		loadCase{"if with empty then", "zz.yaml", stepFile("{do: if, that: 'true', then: []}")},
		loadCase{"step without do", "zz.yaml", stepFile("{name: x, value: '1'}")},
		loadCase{"step not a map", "zz.yaml", stepFile("x")},
		loadCase{"check list entry not a map", "zz.yaml", stepFile("{do: assert, checks: [x]}")},
		loadCase{"with not a map", "zz.yaml", stepFile("{do: call, action: links.decode, with: x}")},
		loadCase{"if with empty else", "zz.yaml", stepFile("{do: if, that: 'true', then: [{do: log, message: m, fields: '{}'}], else: []}")},
		loadCase{"assert with empty checks", "zz.yaml", stepFile("{do: assert, checks: []}")},
		loadCase{"publish_event with data and raw", "youtrack.yaml", repl(t, "raw: 'input.raw'", "raw: 'input.raw'\n    data: 'input.data'")},
		loadCase{"publish_event with neither data nor raw", "youtrack.yaml", repl(t, "    raw: 'input.raw'\n", "")},
		loadCase{"publish_event subject outside aegis.", "youtrack.yaml", repl(t, "subject: aegis.youtrack", "subject: other.youtrack")},
		loadCase{"publish_event subject aegis. with nothing after it", "youtrack.yaml", repl(t, "subject: aegis.youtrack", "subject: aegis.")},
		loadCase{"two publish_event steps", "youtrack.yaml", repl(t, "  - do: log", "  - do: publish_event\n    subject: aegis.x\n    raw: 'input.raw'\n  - do: log")},
		named("two publish_event steps, one per branch", tk("      - do: log\n        message: ticket created", "      - do: publish_event\n        subject: aegis.x\n        raw: 'input.raw'\n      - do: log\n        message: ticket created")),
		loadCase{"store other than records and data", "closure.yaml", repl(t, "store: data", "store: aegis")},
		loadCase{"mode other than the three", "closure.yaml", repl(t, "mode: overwrite", "mode: replace")},
		loadCase{"absent other than null and error", "modules/records.yaml", repl(t, "absent: error", "absent: skip")},
		loadCase{"error on log", "youtrack.yaml", repl(t, "message: youtrack webhook published", "message: youtrack webhook published\n    error: '\"x\"'")},
		loadCase{"error on create_ticket", "zz.yaml", stepFile(`{do: create_ticket, name: t, project: OPS, summary: '"s"', description: '"d"', error: '"x"'}`)},
		loadCase{"error on comment", "zz.yaml", stepFile(`{do: comment, issue: '"i"', text: '"t"', error: '"x"'}`)},
		loadCase{"error on get_ticket", "zz.yaml", stepFile(`{do: get_ticket, name: p, issue: '"i"', error: '"x"'}`)},
		loadCase{"in_progress on compute", "zz.yaml", stepFile(`{do: compute, name: c, value: '1', in_progress: '"x"'}`)},
		loadCase{"in_progress on stop", "zz.yaml", stepFile(`{do: stop, message: m, fields: '{}', in_progress: '"x"'}`)},
		loadCase{"in_progress_resolve on store_get", "zz.yaml", stepFile(`{do: store_get, name: g, store: data, key: '"k"', in_progress_resolve: '"x"'}`)},
		loadCase{"in_progress_resolve on comment", "zz.yaml", stepFile(`{do: comment, issue: '"i"', text: '"t"', in_progress_resolve: '"x"'}`)},
		loadCase{"error on call", "zz.yaml", stepFile(`{do: call, action: links.decode, with: {raw: 'b"x"'}, error: '"x"'}`)},
	)
	runRefused(t, bad)
}

// TestLoadModuleErrors verifies every module-level validation error.
// See openspec/specs/procedure-runtime/spec.md, PRC-3 and PRC-4.
func TestLoadModuleErrors(t *testing.T) {
	chk := "    all:\n      - that: 'true'\n        error: '\"x\"'\n"
	lk := func(old, new string) func(string) string { return repl(t, old, new) }
	runRefused(t, []loadCase{
		{"module without checks and actions", "modules/zz.yaml", file("module: zz\n")},
		{"checks not a map of names", "modules/zz.yaml", file("module: zz\nchecks: [x]\n")},
		{"actions not a map of names", "modules/zz.yaml", file("module: zz\nactions: x\n")},
		{"check not a map", "modules/zz.yaml", file("module: zz\nchecks:\n  a: x\n")},
		{"action not a map", "modules/zz.yaml", file("module: zz\nactions:\n  a: [x]\n")},
		{"params not a list", "modules/links.yaml", lk("params: [raw]", "params: raw")},
		{"module name form", "modules/links.yaml", lk("module: links", "module: Links")},
		{"check name form", "modules/links.yaml", lk("  open_ticket:", "  open-ticket:")},
		{"action name form", "modules/links.yaml", lk("  decode:", "  Decode:")},
		{"parameter name form", "modules/links.yaml", lk("params: [raw]", "params: [Raw]")},
		{"parameter true", "modules/links.yaml", lk("params: [raw]", "params: ['true']")},
		{"parameter false", "modules/links.yaml", lk("params: [raw]", "params: ['false']")},
		{"parameter null", "modules/links.yaml", lk("params: [raw]", "params: ['null']")},
		{"parameter in", "modules/links.yaml", lk("params: [raw]", "params: [in]")},
		{"check parameter in", "modules/links.yaml", lk("    params: [link]\n    all:\n      - that: 'has(params.link.episode)", "    params: [in]\n    all:\n      - that: 'has(params.link.episode)")},
		{"parameter named twice", "modules/links.yaml", lk("params: [raw]", "params: [raw, raw]")},
		{"duplicate module name", "modules/zz.yaml", file("module: links\nchecks:\n  c:\n" + chk)},
		{"stop in an action", "modules/links.yaml", lk("      - do: return\n        value: 'link'", "      - do: stop\n        message: m\n        fields: '{}'\n      - do: return\n        value: 'link'")},
		{"call in an action", "modules/links.yaml", lk("      - do: return\n        value: 'link'", "      - do: call\n        action: links.decode\n        with: {raw: 'params.raw'}\n      - do: return\n        value: 'link'")},
		{"publish_event in an action", "modules/links.yaml", lk("      - do: return\n        value: 'link'", "      - do: publish_event\n        subject: aegis.x\n        data: '{}'\n      - do: return\n        value: 'link'")},
		{"named check entry in an action", "modules/links.yaml", lk("          - that: 'link == null || type(link) == map'", "          - check: links.open_episode\n            with: {link: 'link'}\n          - that: 'link == null || type(link) == map'")},
		{"named check entry in a check's all", "modules/links.yaml", lk("      - that: '!has(params.link.ticket) || type(params.link.ticket) == string'\n        error: '\"open link has a ticket that is not a string\"'", "      - check: links.open_episode\n        with: {link: 'params.link'}")},
		{"unknown field in a module", "modules/links.yaml", lk("module: links", "module: links\nversion: '1'")},
		{"missing module field", "modules/zz.yaml", file("checks:\n  c:\n" + chk)},
		{"unknown field in a named check", "modules/links.yaml", lk("    params: [link]\n    all:\n      - that: 'has(params.link.episode)", "    params: [link]\n    when: 'true'\n    all:\n      - that: 'has(params.link.episode)")},
		{"missing all in a named check", "modules/zz.yaml", file("module: zz\nchecks:\n  c:\n    params: [a]\n")},
		{"unknown field in an action", "modules/links.yaml", lk("    params: [raw]", "    params: [raw]\n    result: 'x'")},
		{"missing steps in an action", "modules/zz.yaml", file("module: zz\nactions:\n  a:\n    params: [a]\n")},
		{"unknown field in a check entry", "modules/links.yaml", lk("        error: '\"open link has no string episode\"'", "        error: '\"open link has no string episode\"'\n        level: warn")},
		{"missing error in a check entry", "modules/links.yaml", lk("\n        error: '\"open link has no string episode\"'", "")},
		{"missing that in a check entry", "modules/links.yaml", lk("      - that: 'has(params.link.episode) && type(params.link.episode) == string'\n        error:", "      - error:")},
		{"unknown field in a procedure check entry", "closure.yaml", lk("    error: '\"payload is not a JSON object\"'\nsteps:", "    error: '\"payload is not a JSON object\"'\n    level: warn\nsteps:")},
		{"unknown field in a named entry", "closure.yaml", lk("      - check: links.open_ticket\n        with: {link: 'link'}", "      - check: links.open_ticket\n        with: {link: 'link'}\n        that: 'true'")},
		{"call of a module not in use", "linking.yaml", lk("use: [records, links]", "use: [records]")},
		{"named entry of a module not in use", "closure.yaml", lk("use: [links]", "use: [records]")},
		{"call of an action the module lacks", "linking.yaml", lk("action: links.decode", "action: links.decode2")},
		{"call of a check as an action", "linking.yaml", lk("action: links.decode", "action: links.open_episode")},
		{"named entry of a check the module lacks", "closure.yaml", lk("check: links.open_ticket", "check: links.open_tickets")},
		{"named entry of an action as a check", "closure.yaml", lk("check: links.open_ticket", "check: links.decode")},
		{"call with misses a parameter", "linking.yaml", lk("with: {raw: 'link_raw'}", "with: {}")},
		{"call without with", "linking.yaml", lk("    with: {raw: 'link_raw'}\n", "")},
		{"call with adds a parameter", "linking.yaml", lk("with: {raw: 'link_raw'}", "with: {raw: 'link_raw', x: '1'}")},
		{"named entry with misses a parameter", "closure.yaml", lk("check: links.open_ticket\n        with: {link: 'link'}", "check: links.open_ticket\n        with: {}")},
		{"named entry with adds a parameter", "closure.yaml", lk("check: links.open_ticket\n        with: {link: 'link'}", "check: links.open_ticket\n        with: {link: 'link', x: '1'}")},
		{"empty all", "modules/links.yaml", lk("    all:\n      - that: 'has(params.link.episode) && type(params.link.episode) == string'\n        error: '\"open link has no string episode\"'", "    all: []")},
		{"action with empty steps", "modules/zz.yaml", file("module: zz\nactions:\n  a:\n    steps: []\n")},
	})
	runAccepted(t, []loadCase{
		{"module with checks only", "modules/zz.yaml", file("module: zz\nchecks:\n  c:\n" + chk)},
		{"module with actions only", "modules/zz.yaml", file("module: zz\nactions:\n  a:\n    steps:\n      - {do: return, value: '1'}\n")},
		{"action without return", "modules/zz.yaml", actionFile("{do: compute, name: c, value: 'params.p'}")},
	})
}

// TestLoadCELErrors verifies that every CEL expression is compiled against the
// closed runtime environment.
// See openspec/specs/procedure-runtime/spec.md, PRC-7.
func TestLoadCELErrors(t *testing.T) {
	yt := func(expr string) func(string) string { return repl(t, "raw: 'input.raw'", "raw: '"+expr+"'") }
	lk := func(expr string) func(string) string {
		return repl(t, "value: 'json_decode(params.raw)'", "value: '"+expr+"'")
	}
	ck := func(that string) func(string) string {
		return repl(t, "      - that: '!has(params.link.ticket) || type(params.link.ticket) == string'", "      - that: '"+that+"'")
	}
	runRefused(t, []loadCase{
		{"undeclared name", "youtrack.yaml", yt("string(nope)")},
		{"a later step's name", "closure.yaml", repl(t, "key: '\"ticket.\" + input.data.issue'", "key: '\"ticket.\" + string(tid)'")},
		{"a step's own name", "closure.yaml", repl(t, "value: 'json_decode(index_raw)'", "value: 'ticket_index'")},
		{"item outside for_each", "youtrack.yaml", yt("string(item)")},
		{"index outside for_each", "youtrack.yaml", yt("string(index)")},
		{"item in the for_each list itself", "zz.yaml", stepFile("{do: compute, name: c, for_each: '[item]', value: '1'}")},
		{"item in a later step", "zz.yaml", file("name: zz\nlisten:\n  subject: aegis.zz\nsteps:\n  - {do: compute, name: c, for_each: '[1]', value: 'item'}\n  - {do: compute, name: d, value: 'item'}\n")},
		{"cause outside error texts", "youtrack.yaml", yt("cause")},
		{"cause in when", "closure.yaml", repl(t, "when: 'index_raw == null'", "when: 'cause == \"\"'")},
		{"cause in the error of a check entry", "closure.yaml", repl(t, "error: '\"payload issue is not a string\"'", "error: 'cause'")},
		{"cause in the error of a named check", "modules/links.yaml", repl(t, "error: '\"open link has no string episode\"'", "error: 'cause'")},
		{"input in payload_error", "closure.yaml", repl(t, "payload_error: '\"payload is not a JSON object\"'", "payload_error: 'input.raw'")},
		{"step name in payload_error", "linking.yaml", repl(t, "payload_error: '\"payload: \" + cause'", "payload_error: 'key'")},
		{"input in an action", "modules/links.yaml", lk("json_decode(bytes(input.raw))")},
		{"input in a named check", "modules/links.yaml", ck("has(input.data)")},
		{"caller's name in an action", "modules/links.yaml", lk("json_decode(link_raw)")},
		{"input field by select", "youtrack.yaml", yt("input.subject")},
		{"input field by has", "youtrack.yaml", yt("string(has(input.headers))")},
		{"input index", "youtrack.yaml", yt(`input["raw"]`)},
		{"input index of an allowed field", "youtrack.yaml", yt(`input["data"]`)},
		{"input as a value", "closure.yaml", repl(t, "value: 'json_decode(index_raw)'", "value: 'input'")},
		{"input inside a list literal", "youtrack.yaml", yt("[input][0].raw")},
		{"input inside a map literal", "youtrack.yaml", yt(`{"a": input}.a.raw`)},
		{"input inside a conditional", "youtrack.yaml", yt("(true ? input : input).raw")},
		{"params undeclared by select", "modules/links.yaml", lk("json_decode(params.rwa)")},
		{"params index", "modules/links.yaml", lk(`json_decode(params["raw"])`)},
		{"params as a value", "modules/links.yaml", lk("params")},
		{"params in a procedure", "youtrack.yaml", yt("params.raw")},
		{"function int", "youtrack.yaml", yt(`string(int("1"))`)},
		{"function double", "youtrack.yaml", yt("string(double(1))")},
		{"function matches", "youtrack.yaml", yt(`string(input.raw.matches("a"))`)},
		{"function timestamp", "youtrack.yaml", yt(`string(timestamp("2026-01-01T00:00:00Z"))`)},
		{"function duration", "youtrack.yaml", yt(`string(duration("1s"))`)},
		{"strings extension other than substring", "youtrack.yaml", yt(`input.raw.lowerAscii()`)},
		{"operator *", "youtrack.yaml", yt("string(2 * 3)")},
		{"operator <=", "youtrack.yaml", yt("string(2 <= 3)")},
		{"operator in", "youtrack.yaml", yt(`string("a" in ["a"])`)},
		{"macro exists", "youtrack.yaml", yt("string([1].exists(x, x == 1))")},
		{"macro all", "youtrack.yaml", yt("string([1].all(x, x == 1))")},
		{"macro map", "youtrack.yaml", yt("string([1].map(x, x))")},
		{"macro filter", "youtrack.yaml", yt("string([1].filter(x, x == 1))")},
		{"type name uint", "youtrack.yaml", yt("string(type(1) == uint)")},
		{"type name double", "youtrack.yaml", yt("string(type(1) == double)")},
		{"type name list", "youtrack.yaml", yt("string(type(1) == list)")},
		{"type name bytes", "youtrack.yaml", yt("string(type(1) == bytes)")},
		{"syntax error", "youtrack.yaml", yt("input.raw +")},
	})
	runAccepted(t, []loadCase{
		{"NOW files", "", nil},
		{"has(input.data)", "youtrack.yaml", yt("string(has(input.data))")},
		{"input fields in literals", "youtrack.yaml", yt(`string({"x": input.data, "y": [input.id]}.y[0])`)},
		{"item and index inside for_each", "zz.yaml", stepFile(`{do: compute, name: c, for_each: '["a"]', when: 'index >= 0', value: 'item + string(index)'}`)},
		{"cause in error texts", "zz.yaml", stepFile(`{do: store_get, name: g, store: data, key: '"k"', in_progress: 'cause', error: '"x" + cause'}`)},
		{"the four type names", "youtrack.yaml", yt(`string(type(1) == int && type("") == string && type(true) == bool && type({}) == map)`)},
		{"functions of the list", "youtrack.yaml", yt(`sha256("a") + json_kind(input.data) + json_member_text(input.raw, "a") + string(size(bytes("a"))) + "ab".substring(1) + string(json_decode(b"1"))`)},
		{"operators of the list", "youtrack.yaml", yt(`string(1 == 1 && 1 != 2 || 1 < 2 && 2 >= 1 && !false ? [1][0] + 1 : 0)`)},
	})
}
