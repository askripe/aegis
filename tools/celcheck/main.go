// Command celcheck validates procedure and module YAML against the current
// closed schema and CEL surface without executing procedures.
// See openspec/specs/procedure-runtime/spec.md, PRC-4 and PRC-7.
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/ast"
	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
	"github.com/google/cel-go/ext"
	"gopkg.in/yaml.v3"
)

// nameArgs lists the closed step set and, per type, arguments that are names
// rather than expressions.
var nameArgs = map[string]map[string]bool{
	"assert":        {},
	"compute":       {},
	"store_get":     {"store": true, "absent": true},
	"store_put":     {"store": true, "mode": true},
	"publish_event": {"subject": true},
	"create_ticket": {"project": true},
	"comment":       {},
	"get_ticket":    {},
	"log":           {"message": true},
	"if":            {},
	"stop":          {"message": true},
	"call":          {"action": true},
	"return":        {},
}

// celArgs lists CEL-expression arguments per step type. Structural arguments
// are not listed here: `checks` of `assert` (a check
// list), `then` and `else` of `if` (step lists), `with` of `call` (a map of CEL expressions).
var celArgs = map[string]string{
	"assert":        "",
	"compute":       "value error",
	"store_get":     "key in_progress error",
	"store_put":     "key value in_progress error",
	"publish_event": "data raw in_progress error",
	"create_ticket": "summary description in_progress_resolve in_progress",
	"comment":       "issue text in_progress",
	"get_ticket":    "issue in_progress",
	"log":           "fields",
	"if":            "that",
	"stop":          "fields",
	"call":          "",
	"return":        "value",
}

// requiredArgs lists required arguments per step type. Every argument is
// required except error-text arguments, `absent`,
// `else` and the `with` of a call without parameters). Not listed here, because their own
// checks refuse the missing argument: `checks` of `assert`, `that` and `then` of `if`, `action`
// of `call`; `data` or `raw` of `publish_event` is the loader's check (exactly one of them).
var requiredArgs = map[string]string{
	"compute":       "value",
	"store_get":     "store key",
	"store_put":     "store mode key value",
	"publish_event": "subject",
	"create_ticket": "project summary description",
	"comment":       "issue text",
	"get_ticket":    "issue",
	"log":           "message fields",
	"stop":          "message fields",
	"return":        "value",
}

// noName contains step types without an output name; noLoop contains those
// that cannot use `for_each`.
var noName = map[string]bool{"assert": true, "if": true, "stop": true, "return": true}
var noLoop = map[string]bool{"assert": true, "if": true, "stop": true, "return": true, "call": true}

// causeArgs are CEL error-text arguments that add the failure text as `cause`.
var causeArgs = map[string]bool{"error": true, "in_progress": true, "in_progress_resolve": true}

// topLevel and moduleTop are the closed top-level YAML fields.
var topLevel = map[string]bool{"name": true, "listen": true, "use": true, "error_prefix": true, "payload_error": true, "require": true, "steps": true}
var moduleTop = map[string]bool{"module": true, "checks": true, "actions": true}

// functions is the closed CEL surface keyed by cel-go function name.
// See openspec/specs/procedure-runtime/spec.md, PRC-7.
var functions = map[string]bool{
	"_==_": true, "_!=_": true, "_<_": true, "_>=_": true, "_+_": true,
	"!_": true, "_&&_": true, "_||_": true, "_?_:_": true, "_[_]": true,
	"size": true, "type": true, "string": true,
	"bytes": true, "substring": true, "sha256": true,
	"json_decode": true, "json_kind": true, "json_member_text": true,
}

// inputFields are the only fields exposed by `input`.
var inputFields = map[string]bool{"id": true, "data": true, "raw": true}

// typeNames are the only type identifiers accepted by comparison with `type`.
var typeNames = map[string]bool{"map": true, "string": true, "bool": true, "int": true}

// reservedStepNames contains environment names, CEL reserved words, and type identifiers
// (the environment cannot declare a variable of such a name: cel-go answers «overlapping
// identifier»).
var reservedStepNames = map[string]bool{
	"input": true, "params": true, "item": true, "index": true, "cause": true,
	"true": true, "false": true, "null": true, "in": true, "as": true, "break": true, "const": true,
	"continue": true, "else": true, "for": true, "function": true, "if": true, "import": true,
	"let": true, "loop": true, "package": true, "namespace": true, "return": true, "var": true,
	"void": true, "while": true,
	"bool": true, "bytes": true, "double": true, "int": true, "list": true, "map": true,
	"null_type": true, "string": true, "type": true, "uint": true,
}

// reservedParamNames contains identifiers cel-go cannot select as `params.<name>`.
var reservedParamNames = map[string]bool{"true": true, "false": true, "null": true, "in": true}

var identRe = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)
var moduleRe = regexp.MustCompile(`^[a-z0-9_-]+$`)

// funcOpts declares the permitted macro and functions with compile-only stubs.
func funcOpts() []cel.EnvOption {
	return []cel.EnvOption{
		// Only `has` is enabled; the other standard macros are outside the current surface.
		cel.ClearMacros(),
		cel.Macros(cel.HasMacro),
		ext.Strings(),
		cel.Function("sha256", cel.Overload("sha256_string", []*cel.Type{cel.StringType}, cel.StringType,
			cel.UnaryBinding(func(v ref.Val) ref.Val { return types.String("") }))),
		cel.Function("json_decode", cel.Overload("json_decode_bytes", []*cel.Type{cel.BytesType}, cel.DynType,
			cel.UnaryBinding(func(v ref.Val) ref.Val { return types.NullValue }))),
		cel.Function("json_kind", cel.Overload("json_kind_dyn", []*cel.Type{cel.DynType}, cel.StringType,
			cel.UnaryBinding(func(v ref.Val) ref.Val { return types.String("") }))),
		cel.Function("json_member_text", cel.Overload("json_member_text_string_string",
			[]*cel.Type{cel.StringType, cel.StringType}, cel.StringType,
			cel.BinaryBinding(func(a, b ref.Val) ref.Val { return types.String("") }))),
	}
}

// compile checks one expression; vars are the variable names in scope, so that every other
// identifier the checker resolves must be one of typeNames. root is the root name of the scope
// (`input` in a procedure, `params` in a module, empty for `payload_error`) and fields the only
// fields of it an expression may select: the three input fields or the declared
// parameters of the action or named check for `params`.
func compile(opts []cel.EnvOption, vars map[string]bool, root string, fields map[string]bool, src string) error {
	env, err := cel.NewEnv(opts...)
	if err != nil {
		return err
	}
	a, iss := env.Compile(src)
	if iss != nil && iss.Err() != nil {
		return iss.Err()
	}
	byOverload := map[string]string{}
	for name, fn := range env.Functions() {
		for _, o := range fn.OverloadDecls() {
			byOverload[o.ID()] = name
		}
	}
	bad := []string{}
	// `input` is used only as `input.id`, `input.data` or `input.raw`, and `params` only as
	// `params.<a declared parameter>`: every occurrence of the root identifier that is not the
	// direct operand of such a select is refused, so neither the index form nor passing the root
	// on as a value (a step output, a list or map literal, a conditional, a `with` argument)
	// reaches another field.
	allowed := map[int64]bool{}
	idents := []ast.Expr{}
	ast.PreOrderVisit(ast.NavigateAST(a.NativeRep()), ast.NewExprVisitor(func(e ast.Expr) {
		switch e.Kind() {
		case ast.SelectKind:
			s := e.AsSelect()
			if root != "" && s.Operand().Kind() == ast.IdentKind && s.Operand().AsIdent() == root {
				if !fields[s.FieldName()] {
					bad = append(bad, root+"."+s.FieldName())
				}
				allowed[s.Operand().ID()] = true
			}
		case ast.CallKind:
			c := e.AsCall()
			if root != "" && c.FunctionName() == "_[_]" && len(c.Args()) == 2 &&
				c.Args()[0].Kind() == ast.IdentKind && c.Args()[0].AsIdent() == root {
				bad = append(bad, root+"[...]")
				allowed[c.Args()[0].ID()] = true
			}
		case ast.IdentKind:
			if root != "" && e.AsIdent() == root {
				idents = append(idents, e)
			}
		}
	}))
	for _, e := range idents {
		if !allowed[e.ID()] {
			bad = append(bad, root+" as a value")
		}
	}
	if len(bad) > 0 {
		sort.Strings(bad)
		return fmt.Errorf("field of %s not in section 4: %v", root, bad)
	}
	used := []string{}
	for _, r := range a.NativeRep().ReferenceMap() {
		if r.Name != "" && len(r.OverloadIDs) == 0 && !vars[r.Name] && !typeNames[r.Name] {
			used = append(used, "type name "+r.Name)
		}
		for _, id := range r.OverloadIDs {
			name, ok := byOverload[id]
			if !ok {
				name = id
			}
			if !functions[name] {
				used = append(used, name)
			}
		}
	}
	if len(used) > 0 {
		sort.Strings(used)
		return fmt.Errorf("function or type name not in section 4: %v", used)
	}
	return nil
}

// module is what a procedure may reference of a loaded module file: the parameter names of
// each named check and of each action.
type module struct {
	checks  map[string][]string
	actions map[string][]string
}

// checker checks one file; failed and exprs count over all files of the run.
type checker struct {
	file    string
	modules map[string]*module
	failed  *int
	exprs   int
}

func (c *checker) fail(a ...any) {
	fmt.Println(append([]any{"FAIL", c.file}, a...)...)
	*c.failed++
}

// scope is the CEL scope of one step list: the declared variables, the step names already
// used, and what the list belongs to.
type scope struct {
	opts     []cel.EnvOption
	vars     map[string]bool
	names    map[string]bool
	root     string          // `input` in a procedure, `params` in a module
	fields   map[string]bool // the fields of root an expression may select
	inAction bool
	own      string          // the module of an action or a named check
	use      map[string]bool // the modules a procedure lists in `use`
	publish  int
}

func newScope(root string, fields map[string]bool) *scope {
	return &scope{
		opts:   append(funcOpts(), cel.Variable(root, cel.DynType)),
		vars:   map[string]bool{root: true},
		names:  map[string]bool{},
		root:   root,
		fields: fields,
	}
}

// declared is the set of the declared parameter names of an action or of a named check.
func declared(names []string) map[string]bool {
	out := map[string]bool{}
	for _, n := range names {
		out[n] = true
	}
	return out
}

func (c *checker) cel(s *scope, where, src string, extra ...string) {
	c.exprs++
	opts, vars := s.opts, s.vars
	if len(extra) > 0 {
		opts = append([]cel.EnvOption{}, s.opts...)
		vars = map[string]bool{}
		for v := range s.vars {
			vars[v] = true
		}
		for _, v := range extra {
			if v == "index" {
				opts = append(opts, cel.Variable(v, cel.IntType))
			} else if v == "cause" {
				opts = append(opts, cel.Variable(v, cel.StringType))
			} else {
				opts = append(opts, cel.Variable(v, cel.DynType))
			}
			vars[v] = true
		}
	}
	if err := compile(opts, vars, s.root, s.fields, src); err != nil {
		c.fail(where+":", err)
	}
}

// text returns a YAML scalar as its source text; a list or a map is not a scalar.
func text(v any) (string, bool) {
	switch v.(type) {
	case nil, []any, map[string]any:
		return "", false
	}
	return fmt.Sprint(v), true
}

func keys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// params reads a `params` list; the second result is the reason it is refused, or empty.
func params(v any) ([]string, string) {
	if v == nil {
		return []string{}, ""
	}
	l, ok := v.([]any)
	if !ok {
		return nil, "name or params is not a list of distinct identifiers"
	}
	out := []string{}
	seen := map[string]bool{}
	for _, p := range l {
		s, ok := text(p)
		if !ok || !identRe.MatchString(s) || seen[s] {
			return nil, "name or params is not a list of distinct identifiers"
		}
		if reservedParamNames[s] {
			return nil, "reserved parameter name " + s
		}
		seen[s] = true
		out = append(out, s)
	}
	return out, ""
}

// with checks the arguments of a call or of a named check against the declared parameters:
// exactly the parameters, each a CEL expression of the caller's scope.
func (c *checker) with(s *scope, where string, v any, want []string, extra ...string) {
	m, ok := v.(map[string]any)
	if v != nil && !ok {
		c.fail(where, "with is not a map")
		return
	}
	for _, p := range want {
		if _, ok := m[p]; !ok {
			c.fail(where, "with has no parameter", p)
		}
	}
	for _, k := range keys(m) {
		found := false
		for _, p := range want {
			found = found || p == k
		}
		if !found {
			c.fail(where, "with names an unknown parameter", k)
			continue
		}
		src, ok := text(m[k])
		if !ok {
			c.fail(where, "with."+k, "is not a CEL expression")
			continue
		}
		c.cel(s, where+" with."+k, src, extra...)
	}
}

// ref resolves `<module>.<name>` of a call or of a named check.
func (c *checker) ref(s *scope, where, kind, r string) ([]string, bool) {
	i := strings.LastIndex(r, ".")
	if i <= 0 {
		c.fail(where, kind, "is not <module>.<name>:", r)
		return nil, false
	}
	mod, name := r[:i], r[i+1:]
	if s.own != "" && mod != s.own {
		c.fail(where, kind, "of another module inside a module:", r)
		return nil, false
	}
	if s.own == "" && !s.use[mod] {
		c.fail(where, kind, "of a module not listed in use:", r)
		return nil, false
	}
	m := c.modules[mod]
	if m == nil {
		c.fail(where, "unknown module", mod)
		return nil, false
	}
	table := m.actions
	if kind == "check" {
		table = m.checks
	}
	p, ok := table[name]
	if !ok {
		c.fail(where, "unknown", kind, r)
		return nil, false
	}
	return p, true
}

// checks checks a check list: `require` of a procedure, `checks` of an `assert` step, `all` of
// a named check; inside a module every entry is inline.
func (c *checker) checks(s *scope, where string, v any, inlineOnly bool, extra ...string) {
	l, ok := v.([]any)
	if !ok || len(l) == 0 {
		c.fail(where, "is not a non-empty check list")
		return
	}
	for i, e := range l {
		at := fmt.Sprintf("%s[%d]", where, i+1)
		m, ok := e.(map[string]any)
		if !ok {
			c.fail(at, "is not a map")
			continue
		}
		_, named := m["check"]
		allowed := map[string]bool{"that": true, "error": true}
		if named {
			allowed = map[string]bool{"check": true, "with": true}
		}
		for _, k := range keys(m) {
			if !allowed[k] {
				c.fail(at, "unknown key", k)
			}
		}
		if named {
			// A named check is required only by a procedure: inside a module the entries are inline.
			if inlineOnly || s.own != "" {
				c.fail(at, "a named check entry inside a module")
				continue
			}
			r, _ := text(m["check"])
			if want, ok := c.ref(s, at, "check", r); ok {
				c.with(s, at, m["with"], want, extra...)
			}
			continue
		}
		for _, k := range []string{"that", "error"} {
			src, ok := text(m[k])
			if !ok {
				c.fail(at, "has no", k)
				continue
			}
			c.cel(s, at+" "+k, src, extra...)
		}
	}
}

// steps checks a step list and the lists nested in its `if` steps; names are declared in file
// order and stay in scope after the block that declared them.
func (c *checker) steps(s *scope, where string, v any) {
	l, ok := v.([]any)
	if !ok || len(l) == 0 {
		c.fail(where, "is not a non-empty step list")
		return
	}
	for i, e := range l {
		at := fmt.Sprintf("%s %d", where, i+1)
		st, ok := e.(map[string]any)
		if !ok {
			c.fail(at, "is not a map")
			continue
		}
		do, _ := text(st["do"])
		names, ok := nameArgs[do]
		if !ok {
			c.fail(at, "unknown step type", do)
			continue
		}
		if s.inAction && (do == "stop" || do == "call" || do == "publish_event") {
			c.fail(at, do, "inside an action")
		}
		if !s.inAction && do == "return" {
			c.fail(at, "return outside an action")
		}
		exprs := map[string]bool{}
		for _, a := range strings.Fields(celArgs[do]) {
			exprs[a] = true
		}
		name, _ := text(st["name"])
		loop := []string{}
		if fe, ok := st["for_each"]; ok {
			if noLoop[do] {
				c.fail(at, "for_each on", do)
			}
			src, _ := text(fe)
			c.cel(s, at+" for_each", src)
			loop = []string{"item", "index"}
		}
		for _, k := range keys(st) {
			val := st[k]
			switch {
			case k == "do" || k == "for_each":
			case k == "name":
				if noName[do] {
					c.fail(at, "name on", do)
				}
			case k == "when":
				if do == "if" {
					c.fail(at, "when on if")
				}
				src, _ := text(val)
				c.cel(s, at+" when", src, loop...)
			case names[k]:
				// An unquoted YAML `null` (the name `null` of `store_get.absent`) is a name too.
				if _, ok := text(val); !ok && val != nil {
					c.fail(at, k, "is not a name")
				}
			case exprs[k]:
				src, ok := text(val)
				if !ok {
					c.fail(at, k, "is not a CEL expression")
					continue
				}
				if causeArgs[k] {
					c.cel(s, at+" "+k, src, append(append([]string{}, loop...), "cause")...)
				} else {
					c.cel(s, at+" "+k, src, loop...)
				}
			case do == "assert" && k == "checks":
			case do == "if" && (k == "then" || k == "else"):
			case do == "call" && k == "with":
			default:
				c.fail(at, "unknown argument", k)
			}
		}
		for _, k := range strings.Fields(requiredArgs[do]) {
			if _, ok := st[k]; !ok {
				c.fail(at, do, "without", k)
			}
		}
		switch do {
		case "assert":
			c.checks(s, at+" checks", st["checks"], false)
		case "call":
			r, _ := text(st["action"])
			if want, ok := c.ref(s, at, "action", r); ok {
				c.with(s, at, st["with"], want)
			}
		case "publish_event":
			s.publish++
			if s.publish > 1 {
				c.fail(at, "more than one publish_event step")
			}
		case "if":
			if _, ok := st["that"]; !ok {
				c.fail(at, "if without that")
			}
			if _, ok := st["then"]; !ok {
				c.fail(at, "if without then")
			}
			c.steps(s, at+" then", st["then"])
			if el, ok := st["else"]; ok {
				c.steps(s, at+" else", el)
			}
		}
		if name != "" {
			switch {
			case !identRe.MatchString(name):
				c.fail(at, "step name is not an identifier:", name)
			case reservedStepNames[name]:
				c.fail(at, "reserved step name", name)
			case s.names[name]:
				c.fail(at, "duplicate step name", name)
			default:
				s.names[name] = true
				s.opts = append(s.opts, cel.Variable(name, cel.DynType))
				s.vars[name] = true
			}
		}
	}
}

func load(f string) (map[string]any, error) {
	raw, err := os.ReadFile(f)
	if err != nil {
		return nil, err
	}
	var top map[string]any
	if err := yaml.Unmarshal(raw, &top); err != nil {
		return nil, err
	}
	return top, nil
}

func main() {
	failed := 0
	dir := os.Args[1]
	modules := map[string]*module{}
	tops := map[string]map[string]any{}
	mfiles, _ := filepath.Glob(filepath.Join(dir, "modules", "*.yaml"))
	sort.Strings(mfiles)
	// First pass over the module files: the names and parameters a procedure may reference.
	for _, f := range mfiles {
		c := &checker{file: f, failed: &failed}
		top, err := load(f)
		if err != nil {
			c.fail(err)
			continue
		}
		name, _ := text(top["module"])
		if !moduleRe.MatchString(name) || modules[name] != nil {
			c.fail("module name missing, outside [a-z0-9_-]+ or duplicate:", name)
			continue
		}
		m := &module{checks: map[string][]string{}, actions: map[string][]string{}}
		for kind, table := range map[string]map[string][]string{"checks": m.checks, "actions": m.actions} {
			defs, _ := top[kind].(map[string]any)
			for _, n := range keys(defs) {
				def, _ := defs[n].(map[string]any)
				p, why := params(def["params"])
				if why == "" && !identRe.MatchString(n) {
					why = "name or params is not a list of distinct identifiers"
				}
				if why != "" {
					c.fail(kind, n, why)
					continue
				}
				table[n] = p
			}
		}
		modules[name] = m
		tops[f] = top
	}
	// Second pass: every expression of the module files.
	for _, f := range mfiles {
		top := tops[f]
		if top == nil {
			continue
		}
		c := &checker{file: f, modules: modules, failed: &failed}
		for _, k := range keys(top) {
			if !moduleTop[k] {
				c.fail("top-level field not in section 3:", k)
			}
		}
		name, _ := text(top["module"])
		checks, _ := top["checks"].(map[string]any)
		actions, _ := top["actions"].(map[string]any)
		if len(checks)+len(actions) == 0 {
			c.fail("module without checks and actions")
		}
		for _, n := range keys(checks) {
			def, _ := checks[n].(map[string]any)
			for _, k := range keys(def) {
				if k != "params" && k != "all" {
					c.fail("check", n, "unknown key", k)
				}
			}
			s := newScope("params", declared(modules[name].checks[n]))
			s.own = name
			c.checks(s, "check "+n+" all", def["all"], true)
		}
		for _, n := range keys(actions) {
			def, _ := actions[n].(map[string]any)
			for _, k := range keys(def) {
				if k != "params" && k != "steps" {
					c.fail("action", n, "unknown key", k)
				}
			}
			s := newScope("params", declared(modules[name].actions[n]))
			s.own, s.inAction = name, true
			c.steps(s, "action "+n+" step", def["steps"])
		}
		fmt.Println("CHECKED", filepath.Join("modules", filepath.Base(f)), "expressions", c.exprs)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.yaml"))
	sort.Strings(files)
	for _, f := range files {
		c := &checker{file: f, modules: modules, failed: &failed}
		top, err := load(f)
		if err != nil {
			c.fail(err)
			continue
		}
		for _, k := range keys(top) {
			if !topLevel[k] {
				c.fail("top-level field not in section 3:", k)
			}
		}
		s := newScope("input", inputFields)
		s.use = map[string]bool{}
		if u, ok := top["use"]; ok {
			l, _ := u.([]any)
			if len(l) == 0 {
				c.fail("use is not a non-empty list of module names")
			}
			for _, e := range l {
				n, _ := text(e)
				if modules[n] == nil || s.use[n] {
					c.fail("use names an unknown module or names it twice:", n)
					continue
				}
				s.use[n] = true
			}
		}
		if pe, ok := top["payload_error"]; ok {
			// `payload_error` is a field of a bus-triggered procedure only and has only `cause` in
			// lexical scope.
			if lis, _ := top["listen"].(map[string]any); lis != nil {
				if _, http := lis["http"]; http {
					c.fail("payload_error in an HTTP-triggered procedure")
				}
			}
			src, _ := text(pe)
			c.exprs++
			causeOnly := append(funcOpts(), cel.Variable("cause", cel.StringType))
			if err := compile(causeOnly, map[string]bool{"cause": true}, "", nil, src); err != nil {
				c.fail("payload_error:", err)
			}
		}
		if r, ok := top["require"]; ok {
			c.checks(s, "require", r, false)
		}
		c.steps(s, "step", top["steps"])
		fmt.Println("CHECKED", filepath.Base(f), "expressions", c.exprs)
	}
	checkProcesses(dir, &failed)
	if failed > 0 {
		fmt.Println("FAILED", failed)
		os.Exit(1)
	}
}
