package procedure

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/askripe/aegis/internal/celenv"
	"gopkg.in/yaml.v3"
)

// ErrInvalid is wrapped by every load error, so that a caller can tell a load
// error by errors.Is. The text of a load error names the file (or the
// directory) it is about.
var ErrInvalid = errors.New("procedure: load failed")

// ModulesDir is the subdirectory of the procedures directory that holds the
// module files.
// See openspec/specs/procedure-runtime/spec.md, PRC-3.
const ModulesDir = "modules"

// AlertmanagerPath is the HTTP path served by the hard-coded Alertmanager
// handler, which no procedure may take.
// See openspec/specs/procedure-runtime/spec.md, PRC-4.
const AlertmanagerPath = "/v1/alertmanager"

// nameArgs, per step type, are the arguments that are names; celArgs the
// arguments that are CEL expressions; requiredArgs those a step must carry
// according to the closed step schema.
// See openspec/specs/procedure-runtime/spec.md, PRC-4 and PRC-9.
var nameArgs = map[string]map[string]bool{
	DoAssert:       {},
	DoCompute:      {},
	DoStoreGet:     {"store": true, "absent": true},
	DoStorePut:     {"store": true, "mode": true},
	DoPublishEvent: {"subject": true},
	DoEmit:         {"subject": true},
	DoCreateTicket: {"project": true},
	DoComment:      {},
	DoGetTicket:    {},
	DoLog:          {"message": true},
	DoIf:           {},
	DoStop:         {"message": true},
	DoCall:         {"action": true},
	DoReturn:       {},
}

var celArgs = map[string][]string{
	DoAssert:       nil,
	DoCompute:      {"value", "error"},
	DoStoreGet:     {"key", "in_progress", "error"},
	DoStorePut:     {"key", "value", "in_progress", "error"},
	DoPublishEvent: {"data", "raw", "in_progress", "error"},
	DoEmit:         {"key", "msg_id", "data", "in_progress", "error"},
	DoCreateTicket: {"summary", "description", "in_progress_resolve", "in_progress"},
	DoComment:      {"issue", "text", "in_progress"},
	DoGetTicket:    {"issue", "in_progress"},
	DoLog:          {"fields"},
	DoIf:           {"that"},
	DoStop:         {"fields"},
	DoCall:         nil,
	DoReturn:       {"value"},
}

// requiredArgs: every argument but the error texts, absent, else and a with
// of a call without parameters; checks of assert, that and then of if and
// action of call included here, where tools/celcheck refuses them by their
// own checks.
var requiredArgs = map[string][]string{
	DoAssert:       {"checks"},
	DoCompute:      {"value"},
	DoStoreGet:     {"store", "key"},
	DoStorePut:     {"store", "mode", "key", "value"},
	DoPublishEvent: {"subject"},
	DoEmit:         {"key", "subject", "msg_id", "data"},
	DoCreateTicket: {"project", "summary", "description"},
	DoComment:      {"issue", "text"},
	DoGetTicket:    {"issue"},
	DoLog:          {"message", "fields"},
	DoIf:           {"that", "then"},
	DoStop:         {"message", "fields"},
	DoCall:         {"action"},
	DoReturn:       {"value"},
}

var noName = map[string]bool{DoAssert: true, DoIf: true, DoStop: true, DoReturn: true}
var noLoop = map[string]bool{DoAssert: true, DoIf: true, DoStop: true, DoReturn: true, DoCall: true, DoEmit: true}
var causeArgs = map[string]bool{"error": true, "in_progress": true, "in_progress_resolve": true}

var topLevel = map[string]bool{"name": true, "listen": true, "use": true, "error_prefix": true, "payload_error": true, "require": true, "steps": true}
var moduleTop = map[string]bool{"module": true, "checks": true, "actions": true}

// reservedStepNames contains environment names, CEL reserved words, and CEL
// type identifiers that cannot be step outputs.
// See openspec/specs/procedure-runtime/spec.md, PRC-4 and PRC-5.
var reservedStepNames = map[string]bool{
	"input": true, "params": true, "item": true, "index": true, "cause": true,
	"true": true, "false": true, "null": true, "in": true, "as": true, "break": true, "const": true,
	"continue": true, "else": true, "for": true, "function": true, "if": true, "import": true,
	"let": true, "loop": true, "package": true, "namespace": true, "return": true, "var": true,
	"void": true, "while": true,
	"bool": true, "bytes": true, "double": true, "int": true, "list": true, "map": true,
	"null_type": true, "string": true, "type": true, "uint": true,
}

var reservedParamNames = map[string]bool{"true": true, "false": true, "null": true, "in": true}

var identRe = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)
var nameRe = regexp.MustCompile(`^[a-z0-9_-]+$`)

// Load reads dir and dir/modules, validates every file and compiles every
// expression. It preserves the v1 migration behavior, including HTTP handlers.
func Load(dir string) (*Set, error) {
	return load(dir, false, nil)
}

// LoadHost loads the v2 host's ordered procedures. HTTP-only files are parsed
// far enough to identify their trigger, then skipped with the required warning;
// they are never compiled into runnable procedures. Invalid bus files remain
// fatal before any external connection.
func LoadHost(dir string, logger *slog.Logger) (*Set, error) {
	if logger == nil {
		logger = slog.Default()
	}
	return load(dir, true, logger)
}

func load(dir string, retireHTTP bool, logger *slog.Logger) (*Set, error) {
	env, err := celenv.New()
	if err != nil {
		return nil, fmt.Errorf("%w: CEL environment: %v", ErrInvalid, err)
	}
	files, err := yamlFiles(dir, false)
	if err != nil {
		return nil, err
	}
	mfiles, err := yamlFiles(filepath.Join(dir, ModulesDir), true)
	if err != nil {
		return nil, err
	}
	l := &loader{env: env, modules: map[string]*Module{}}
	set := &Set{Dir: dir, Modules: l.modules}

	// First pass over the module files: names and parameters, so that the
	// entries of a module and of the procedures can reference them.
	tops := map[string]map[string]any{}
	for _, f := range mfiles {
		top, err := readYAML(f)
		if err != nil {
			return nil, err
		}
		m, err := l.declareModule(f, top)
		if err != nil {
			return nil, err
		}
		l.modules[m.Name] = m
		tops[f] = top
	}
	// Second pass: the bodies of the named checks and actions.
	for _, f := range mfiles {
		if err := l.moduleBody(f, tops[f]); err != nil {
			return nil, err
		}
	}
	names := map[string]string{}
	paths := map[string]string{}
	for _, f := range files {
		top, err := readYAML(f)
		if err != nil {
			return nil, err
		}
		if retireHTTP && httpOnly(top) {
			logger.Warn("procedure retired", "file", f)
			continue
		}
		p, err := l.procedure(f, top)
		if err != nil {
			return nil, err
		}
		if other, ok := names[p.Name]; ok {
			return nil, fileErr(f, "duplicate procedure name %s (also in %s)", p.Name, other)
		}
		names[p.Name] = f
		if p.HTTPPath != "" {
			if other, ok := paths[p.HTTPPath]; ok {
				return nil, fileErr(f, "duplicate HTTP path %s (also in %s)", p.HTTPPath, other)
			}
			paths[p.HTTPPath] = f
		}
		set.Procedures = append(set.Procedures, p)
	}
	return set, nil
}

// yamlFiles lists the entries named *.yaml of dir, sorted; a directory entry
// of that name is listed too, so that its read fails and names it. A missing
// modules directory holds no module.
func yamlFiles(dir string, optional bool) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if optional && errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("%w: procedures directory %s: %v", ErrInvalid, dir, err)
	}
	out := []string{}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".yaml") {
			out = append(out, filepath.Join(dir, e.Name()))
		}
	}
	sort.Strings(out)
	return out, nil
}

func readYAML(f string) (map[string]any, error) {
	raw, err := os.ReadFile(f)
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrInvalid, f, err)
	}
	// yaml.Unmarshal reads only the first document, matching tools/celcheck; a
	// later YAML document is therefore ignored consistently by both validators.
	var doc any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fileErr(f, "%v", err)
	}
	top, ok := doc.(map[string]any)
	if !ok {
		return nil, fileErr(f, "not a YAML mapping")
	}
	return top, nil
}

func httpOnly(top map[string]any) bool {
	listen, ok := top["listen"].(map[string]any)
	if !ok {
		return false
	}
	_, http := listen["http"]
	_, subject := listen["subject"]
	return http && !subject
}

func fileErr(f, format string, a ...any) error {
	return fmt.Errorf("%w: %s: %s", ErrInvalid, f, fmt.Sprintf(format, a...))
}

// text returns a YAML scalar as fmt.Sprint of its decoded value, matching
// tools/celcheck. A quoted expression retains its source text; lists, maps,
// and null are not scalars.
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

type loader struct {
	env     *celenv.Env
	modules map[string]*Module
}

// scope tracks lexical names in one step list. Names are declared in file order
// and remain visible after a branch that declares them.
// See openspec/specs/procedure-runtime/spec.md, PRC-5.
type scope struct {
	file         string
	root         string
	fields       []string
	names        []string
	seen         map[string]bool
	inAction     bool
	own          string          // the module of an action or a named check
	use          map[string]bool // the modules of use (a procedure)
	publish      []string        // subjects of publish_event and emit steps
	publishEvent bool            // whether the one publish_event was declared
}

func (s *scope) fail(format string, a ...any) error { return fileErr(s.file, format, a...) }

func (l *loader) compile(s *scope, where, src string, loop, cause bool) (*celenv.Program, error) {
	p, err := l.env.Compile(src, celenv.Scope{
		Root: s.root, Fields: s.fields, Names: append([]string(nil), s.names...), Loop: loop, Cause: cause,
	})
	if err != nil {
		return nil, s.fail("%s: %v", where, err)
	}
	return p, nil
}

func (l *loader) expr(s *scope, where string, v any, loop, cause bool) (*celenv.Program, error) {
	src, ok := text(v)
	if !ok {
		return nil, s.fail("%s is not a CEL expression", where)
	}
	return l.compile(s, where, src, loop, cause)
}

// params reads a params list of a named check or an action.
func params(v any) ([]string, string) {
	if v == nil {
		return []string{}, ""
	}
	list, ok := v.([]any)
	if !ok {
		return nil, "params is not a list of identifiers"
	}
	out := []string{}
	seen := map[string]bool{}
	for _, p := range list {
		s, ok := text(p)
		if !ok || !identRe.MatchString(s) {
			return nil, "params is not a list of identifiers"
		}
		if reservedParamNames[s] {
			return nil, "reserved parameter name " + s
		}
		if seen[s] {
			return nil, "parameter " + s + " named twice"
		}
		seen[s] = true
		out = append(out, s)
	}
	return out, ""
}

func (l *loader) declareModule(f string, top map[string]any) (*Module, error) {
	for _, k := range keys(top) {
		if !moduleTop[k] {
			return nil, fileErr(f, "unknown top-level field %s of a module", k)
		}
	}
	name, ok := text(top["module"])
	if !ok {
		return nil, fileErr(f, "module without the field module")
	}
	if !nameRe.MatchString(name) {
		return nil, fileErr(f, "module name %q is not of the form [a-z0-9_-]+", name)
	}
	if other := l.modules[name]; other != nil {
		return nil, fileErr(f, "duplicate module name %s (also in %s)", name, other.File)
	}
	m := &Module{File: f, Name: name, Checks: map[string]*NamedCheck{}, Actions: map[string]*Action{}}
	for _, kind := range []string{"checks", "actions"} {
		v, present := top[kind]
		if !present {
			continue
		}
		defs, ok := v.(map[string]any)
		if !ok {
			return nil, fileErr(f, "%s is not a map of names", kind)
		}
		for _, n := range keys(defs) {
			if !identRe.MatchString(n) {
				return nil, fileErr(f, "%s name %q is not an identifier", strings.TrimSuffix(kind, "s"), n)
			}
			def, ok := defs[n].(map[string]any)
			if !ok {
				return nil, fileErr(f, "%s %s is not a map", strings.TrimSuffix(kind, "s"), n)
			}
			p, why := params(def["params"])
			if why != "" {
				return nil, fileErr(f, "%s %s: %s", strings.TrimSuffix(kind, "s"), n, why)
			}
			if kind == "checks" {
				m.Checks[n] = &NamedCheck{Module: name, Name: n, Params: p}
			} else {
				m.Actions[n] = &Action{Module: name, Name: n, Params: p}
			}
		}
	}
	if len(m.Checks)+len(m.Actions) == 0 {
		return nil, fileErr(f, "module without checks and actions")
	}
	return m, nil
}

func (l *loader) moduleBody(f string, top map[string]any) error {
	name, _ := text(top["module"])
	m := l.modules[name]
	checks, _ := top["checks"].(map[string]any)
	for _, n := range keys(checks) {
		def := checks[n].(map[string]any)
		for _, k := range keys(def) {
			if k != "params" && k != "all" {
				return fileErr(f, "check %s: unknown field %s", n, k)
			}
		}
		nc := m.Checks[n]
		s := &scope{file: f, root: celenv.RootParams, fields: nc.Params, seen: map[string]bool{}, own: name}
		if _, ok := def["all"]; !ok {
			return fileErr(f, "check %s without all", n)
		}
		all, err := l.checks(s, "check "+n+" all", def["all"], true)
		if err != nil {
			return err
		}
		nc.All = all
	}
	actions, _ := top["actions"].(map[string]any)
	for _, n := range keys(actions) {
		def := actions[n].(map[string]any)
		for _, k := range keys(def) {
			if k != "params" && k != "steps" {
				return fileErr(f, "action %s: unknown field %s", n, k)
			}
		}
		a := m.Actions[n]
		s := &scope{file: f, root: celenv.RootParams, fields: a.Params, seen: map[string]bool{}, own: name, inAction: true}
		if _, ok := def["steps"]; !ok {
			return fileErr(f, "action %s without steps", n)
		}
		steps, err := l.steps(s, "action "+n+" step", def["steps"])
		if err != nil {
			return err
		}
		a.Steps = steps
	}
	return nil
}

func (l *loader) procedure(f string, top map[string]any) (*Procedure, error) {
	for _, k := range keys(top) {
		if !topLevel[k] {
			return nil, fileErr(f, "unknown top-level field %s of a procedure", k)
		}
	}
	for _, k := range []string{"name", "listen", "steps"} {
		if _, ok := top[k]; !ok {
			return nil, fileErr(f, "procedure without the field %s", k)
		}
	}
	p := &Procedure{File: f}
	name, ok := text(top["name"])
	if !ok || !nameRe.MatchString(name) {
		return nil, fileErr(f, "procedure name %q is not of the form [a-z0-9_-]+", name)
	}
	if strings.HasPrefix(name, "proc-") || strings.HasPrefix(name, "eff-") {
		return nil, fileErr(f, "procedure name %q uses a reserved consumer prefix", name)
	}
	p.Name = name
	lis, ok := top["listen"].(map[string]any)
	if !ok {
		return nil, fileErr(f, "listen is not a map")
	}
	for _, k := range keys(lis) {
		if k != "subject" && k != "http" {
			return nil, fileErr(f, "listen: unknown field %s", k)
		}
	}
	_, hasSubject := lis["subject"]
	_, hasHTTP := lis["http"]
	switch {
	case hasSubject == hasHTTP:
		return nil, fileErr(f, "listen needs exactly one of subject and http")
	case hasSubject:
		s, ok := text(lis["subject"])
		if !ok || !validListenSubject(s) {
			return nil, fileErr(f, "listen.subject %q is not a subject under aegis.", s)
		}
		p.Subject = s
	default:
		h, ok := text(lis["http"])
		if !ok || !strings.HasPrefix(h, "/v1/") {
			return nil, fileErr(f, "listen.http %q does not start with /v1/", h)
		}
		if h == AlertmanagerPath {
			return nil, fileErr(f, "listen.http %s is served by the Alertmanager handler", h)
		}
		p.HTTPPath = h
	}
	s := &scope{file: f, root: celenv.RootInput, fields: celenv.InputFields, seen: map[string]bool{}, use: map[string]bool{}}
	if u, ok := top["use"]; ok {
		list, ok := u.([]any)
		if !ok || len(list) == 0 {
			return nil, fileErr(f, "use is not a non-empty list of module names")
		}
		for _, e := range list {
			n, _ := text(e)
			if l.modules[n] == nil {
				return nil, fileErr(f, "use names %q, which no module file carries", n)
			}
			if s.use[n] {
				return nil, fileErr(f, "use names the module %s twice", n)
			}
			s.use[n] = true
			p.Use = append(p.Use, n)
		}
	}
	if v, ok := top["error_prefix"]; ok {
		ep, ok := text(v)
		if !ok || !nameRe.MatchString(ep) {
			return nil, fileErr(f, "error_prefix %q is not of the form [a-z0-9_-]+", ep)
		}
		p.ErrorPrefix = ep
	}
	if v, ok := top["payload_error"]; ok {
		if p.HTTPPath != "" {
			return nil, fileErr(f, "payload_error in an HTTP-triggered procedure")
		}
		src, ok := text(v)
		if !ok {
			return nil, fileErr(f, "payload_error is not a CEL expression")
		}
		prg, err := l.env.Compile(src, celenv.Scope{Cause: true})
		if err != nil {
			return nil, fileErr(f, "payload_error: %v", err)
		}
		p.PayloadError = prg
	}
	if v, ok := top["require"]; ok {
		req, err := l.checks(s, "require", v, false)
		if err != nil {
			return nil, err
		}
		p.Require = req
	}
	steps, err := l.steps(s, "step", top["steps"])
	if err != nil {
		return nil, err
	}
	p.Steps = steps
	p.Publishes = s.publish
	return p, nil
}

// validSubject accepts only a non-empty subject below aegis.
// See openspec/specs/procedure-runtime/spec.md, PRC-4.
func validSubject(s string) bool {
	return strings.HasPrefix(s, "aegis.") && len(s) > len("aegis.")
}

func validListenSubject(s string) bool {
	if !validSubject(s) {
		return false
	}
	for _, prefix := range []string{"aegis.cmd.", "aegis.res.", "aegis.timer.", "aegis.sig.", "aegis.dlq."} {
		if strings.HasPrefix(s, prefix) {
			return false
		}
	}
	return true
}

// ref resolves <module>.<name> of a call or a named check entry.
func (l *loader) ref(s *scope, where, kind, r string) (*Module, string, error) {
	i := strings.LastIndex(r, ".")
	if i <= 0 {
		return nil, "", s.fail("%s: %s %q is not <module>.<name>", where, kind, r)
	}
	mod, name := r[:i], r[i+1:]
	if !s.use[mod] {
		return nil, "", s.fail("%s: %s %s of a module not listed in use", where, kind, r)
	}
	m := l.modules[mod]
	if m == nil {
		return nil, "", s.fail("%s: unknown module %s", where, mod)
	}
	return m, name, nil
}

// with binds the arguments of a call or a named check entry: exactly the
// declared parameters, each an expression of the caller's scope.
func (l *loader) with(s *scope, where string, v any, want []string) ([]*Arg, error) {
	m, ok := v.(map[string]any)
	if v != nil && !ok {
		return nil, s.fail("%s: with is not a map", where)
	}
	for _, k := range keys(m) {
		found := false
		for _, p := range want {
			found = found || p == k
		}
		if !found {
			return nil, s.fail("%s: with names an unknown parameter %s", where, k)
		}
	}
	out := []*Arg{}
	for _, p := range want {
		e, ok := m[p]
		if !ok {
			return nil, s.fail("%s: with has no parameter %s", where, p)
		}
		prg, err := l.expr(s, where+" with."+p, e, false, false)
		if err != nil {
			return nil, err
		}
		out = append(out, &Arg{Name: p, Expr: prg})
	}
	return out, nil
}

// checks reads a check list; inside a module (inlineOnly or an action) every
// entry is inline.
func (l *loader) checks(s *scope, where string, v any, inlineOnly bool) ([]*Check, error) {
	list, ok := v.([]any)
	if !ok || len(list) == 0 {
		return nil, s.fail("%s is not a non-empty check list", where)
	}
	out := []*Check{}
	for i, e := range list {
		at := fmt.Sprintf("%s entry %d", where, i+1)
		m, ok := e.(map[string]any)
		if !ok {
			return nil, s.fail("%s is not a map", at)
		}
		_, named := m["check"]
		allowed := map[string]bool{"that": true, "error": true}
		if named {
			allowed = map[string]bool{"check": true, "with": true}
		}
		for _, k := range keys(m) {
			if !allowed[k] {
				return nil, s.fail("%s: unknown field %s", at, k)
			}
		}
		if named {
			if inlineOnly || s.own != "" {
				return nil, s.fail("%s: a named check entry inside a module", at)
			}
			r, _ := text(m["check"])
			mod, name, err := l.ref(s, at, "check", r)
			if err != nil {
				return nil, err
			}
			nc := mod.Checks[name]
			if nc == nil {
				return nil, s.fail("%s: unknown check %s", at, r)
			}
			args, err := l.with(s, at, m["with"], nc.Params)
			if err != nil {
				return nil, err
			}
			out = append(out, &Check{Named: nc, With: args})
			continue
		}
		c := &Check{}
		for _, k := range []string{"that", "error"} {
			if _, ok := m[k]; !ok {
				return nil, s.fail("%s without %s", at, k)
			}
			prg, err := l.expr(s, at+" "+k, m[k], false, false)
			if err != nil {
				return nil, err
			}
			if k == "that" {
				c.That = prg
			} else {
				c.Error = prg
			}
		}
		out = append(out, c)
	}
	return out, nil
}

// steps reads a step list and the lists of its if steps.
func (l *loader) steps(s *scope, where string, v any) ([]*Step, error) {
	list, ok := v.([]any)
	if !ok || len(list) == 0 {
		return nil, s.fail("%s list is not a non-empty step list", where)
	}
	out := []*Step{}
	for i, e := range list {
		at := fmt.Sprintf("%s %d", where, i+1)
		raw, ok := e.(map[string]any)
		if !ok {
			return nil, s.fail("%s is not a map", at)
		}
		st, err := l.step(s, at, raw)
		if err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, nil
}

func (l *loader) step(s *scope, at string, raw map[string]any) (*Step, error) {
	do, _ := text(raw["do"])
	names, ok := nameArgs[do]
	if !ok {
		if _, has := raw["do"]; !has {
			return nil, s.fail("%s: step without do", at)
		}
		return nil, s.fail("%s: unknown step type %q", at, do)
	}
	at = at + " (" + do + ")"
	st := &Step{Do: do}
	if s.inAction && (do == DoStop || do == DoCall || do == DoPublishEvent || do == DoEmit) {
		return nil, s.fail("%s: %s inside an action", at, do)
	}
	if !s.inAction && do == DoReturn {
		return nil, s.fail("%s: return outside an action", at)
	}
	exprs := map[string]bool{}
	for _, a := range celArgs[do] {
		exprs[a] = true
	}
	for _, k := range keys(raw) {
		switch {
		case k == "do" || k == "name" || k == "when" || k == "for_each" || names[k] || exprs[k]:
		case do == DoAssert && k == "checks":
		case do == DoIf && (k == "then" || k == "else"):
		case do == DoCall && k == "with":
		case do == DoEmit && (k == "guard" || k == "bound"):
		default:
			return nil, s.fail("%s: unknown argument %s", at, k)
		}
	}
	for _, k := range requiredArgs[do] {
		if _, ok := raw[k]; !ok {
			return nil, s.fail("%s: %s without %s", at, do, k)
		}
	}
	if _, ok := raw["name"]; ok {
		if noName[do] {
			return nil, s.fail("%s: name on %s", at, do)
		}
	}
	if _, ok := raw["when"]; ok && do == DoIf {
		return nil, s.fail("%s: when on if", at)
	}
	loop := false
	if fe, ok := raw["for_each"]; ok {
		if noLoop[do] {
			return nil, s.fail("%s: for_each on %s", at, do)
		}
		prg, err := l.expr(s, at+" for_each", fe, false, false)
		if err != nil {
			return nil, err
		}
		st.ForEach = prg
		loop = true
	}
	if w, ok := raw["when"]; ok {
		prg, err := l.expr(s, at+" when", w, loop, false)
		if err != nil {
			return nil, err
		}
		st.When = prg
	}
	// Names.
	for _, k := range keys(raw) {
		if !names[k] {
			continue
		}
		val, ok := text(raw[k])
		if !ok {
			if raw[k] == nil {
				// An unquoted YAML null is the name "null", matching tools/celcheck.
				val = AbsentNull
			} else {
				return nil, s.fail("%s: %s is not a name", at, k)
			}
		}
		switch k {
		case "store":
			if val != StoreRecords && val != StoreData {
				return nil, s.fail("%s: store %q is neither records nor data", at, val)
			}
			st.Store = val
		case "mode":
			if val != ModeOverwrite && val != ModeCreate && val != ModeCreateOrKeep {
				return nil, s.fail("%s: mode %q is not overwrite, create or create_or_keep", at, val)
			}
			st.Mode = val
		case "absent":
			if val != AbsentNull && val != AbsentError {
				return nil, s.fail("%s: absent %q is neither null nor error", at, val)
			}
			st.Absent = val
		case "subject":
			if !validSubject(val) {
				return nil, s.fail("%s: subject %q is not a subject under aegis.", at, val)
			}
			st.Subject = val
		case "project":
			st.Project = val
		case "message":
			st.Message = val
		case "action":
			mod, name, err := l.ref(s, at, "action", val)
			if err != nil {
				return nil, err
			}
			a := mod.Actions[name]
			if a == nil {
				return nil, s.fail("%s: unknown action %s", at, val)
			}
			st.Action = a
		}
	}
	if do == DoStoreGet && st.Absent == "" {
		st.Absent = AbsentNull
	}
	// Expressions.
	for _, k := range celArgs[do] {
		v, ok := raw[k]
		if !ok {
			continue
		}
		prg, err := l.expr(s, at+" "+k, v, loop, causeArgs[k])
		if err != nil {
			return nil, err
		}
		switch k {
		case "key":
			st.Key = prg
		case "value":
			st.Value = prg
		case "data":
			st.Data = prg
		case "msg_id":
			st.MsgID = prg
		case "raw":
			st.Raw = prg
		case "summary":
			st.Summary = prg
		case "description":
			st.Description = prg
		case "issue":
			st.Issue = prg
		case "text":
			st.Text = prg
		case "fields":
			st.Fields = prg
		case "that":
			st.That = prg
		case "error":
			st.Error = prg
		case "in_progress":
			st.InProgress = prg
		case "in_progress_resolve":
			st.InProgressResolve = prg
		}
	}
	// Structures.
	switch do {
	case DoAssert:
		c, err := l.checks(s, at+" checks", raw["checks"], false)
		if err != nil {
			return nil, err
		}
		st.Checks = c
	case DoCall:
		w, err := l.with(s, at, raw["with"], st.Action.Params)
		if err != nil {
			return nil, err
		}
		st.With = w
	case DoPublishEvent:
		if (st.Data == nil) == (st.Raw == nil) {
			return nil, s.fail("%s: publish_event needs exactly one of data and raw", at)
		}
		if s.publishEvent {
			return nil, s.fail("%s: more than one publish_event step in the procedure", at)
		}
		s.publishEvent = true
		s.publish = append(s.publish, st.Subject)
	case DoEmit:
		guard, bound, err := l.emitStructures(s, at, raw, loop)
		if err != nil {
			return nil, err
		}
		st.Guard, st.Bound = guard, bound
		s.publish = append(s.publish, st.Subject)
	case DoIf:
		then, err := l.steps(s, at+" then", raw["then"])
		if err != nil {
			return nil, err
		}
		st.Then = then
		if el, ok := raw["else"]; ok {
			els, err := l.steps(s, at+" else", el)
			if err != nil {
				return nil, err
			}
			st.Else = els
		}
	}
	if n, ok := raw["name"]; ok {
		name, ok := text(n)
		switch {
		case !ok || !identRe.MatchString(name):
			return nil, s.fail("%s: step name %q is not an identifier", at, name)
		case reservedStepNames[name]:
			return nil, s.fail("%s: reserved step name %s", at, name)
		case s.seen[name]:
			return nil, s.fail("%s: duplicate step name %s", at, name)
		}
		s.seen[name] = true
		s.names = append(s.names, name)
		st.Name = name
	}
	return st, nil
}

func (l *loader) emitStructures(s *scope, at string, raw map[string]any, loop bool) (*EmitGuard, *EmitBound, error) {
	var guard *EmitGuard
	if value, present := raw["guard"]; present {
		m, ok := value.(map[string]any)
		if !ok {
			return nil, nil, s.fail("%s: guard is not a map", at)
		}
		for _, key := range keys(m) {
			if key != "key" && key != "member" && key != "equals" {
				return nil, nil, s.fail("%s: unknown guard field %s", at, key)
			}
		}
		guard = &EmitGuard{}
		for _, key := range []string{"key", "member", "equals"} {
			if _, present := m[key]; !present {
				return nil, nil, s.fail("%s: guard without %s", at, key)
			}
			program, err := l.expr(s, at+" guard."+key, m[key], loop, false)
			if err != nil {
				return nil, nil, err
			}
			switch key {
			case "key":
				guard.Key = program
			case "member":
				guard.Member = program
			case "equals":
				guard.Equals = program
			}
		}
	}
	var bound *EmitBound
	if value, present := raw["bound"]; present {
		m, ok := value.(map[string]any)
		if !ok {
			return nil, nil, s.fail("%s: bound is not a map", at)
		}
		for _, key := range keys(m) {
			if key != "member" && key != "value_max_bytes" && key != "total_max_bytes" {
				return nil, nil, s.fail("%s: unknown bound field %s", at, key)
			}
		}
		bound = &EmitBound{}
		member, ok := text(m["member"])
		if !ok || member == "" {
			return nil, nil, s.fail("%s: bound.member is not a non-empty literal", at)
		}
		bound.Member = member
		for _, key := range []string{"value_max_bytes", "total_max_bytes"} {
			n, ok := literalPositiveInt(m[key])
			if !ok {
				return nil, nil, s.fail("%s: bound.%s is not a positive integer literal", at, key)
			}
			if key == "value_max_bytes" {
				bound.ValueMaxBytes = n
			} else {
				bound.TotalMaxBytes = n
			}
		}
	}
	return guard, bound, nil
}

func literalPositiveInt(value any) (int64, bool) {
	var n int64
	switch v := value.(type) {
	case int:
		n = int64(v)
	case int64:
		n = v
	case uint64:
		if v > uint64(^uint64(0)>>1) {
			return 0, false
		}
		n = int64(v)
	default:
		return 0, false
	}
	return n, n > 0
}
