// Package celenv implements the closed CEL environment of procedures: the
// names in scope (input.id, input.data, input.raw, earlier step names, params,
// item, index, cause), the closed list of functions,
// operators, the macro has and the type names, the custom pure functions
// sha256, json_decode, json_kind and json_member_text, the number rule of
// input.data and the written JSON (encoding/json form, the keys of a map
// literal that forms the whole argument in the literal's order).
//
// It is the only production package that imports cel-go. The loader compiles
// through Compile; runner evaluates through Program.Eval and handles Value.
// See openspec/specs/procedure-runtime/design.md, "Implementation map".
// See openspec/specs/procedure-runtime/spec.md, PRC-5 through PRC-8.
package celenv

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/ast"
	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
	"github.com/google/cel-go/ext"
)

// These are the two lexical root names.
// See openspec/specs/procedure-runtime/spec.md, PRC-5.
const (
	RootInput  = "input"  // a procedure
	RootParams = "params" // an action or a named check
)

// InputFields are the only fields an expression may select from input.
// See openspec/specs/procedure-runtime/spec.md, PRC-6.
var InputFields = []string{"id", "data", "raw"}

// functions is the closed CEL surface keyed by cel-go function name.
// See openspec/specs/procedure-runtime/spec.md, PRC-7.
var functions = map[string]bool{
	"_==_": true, "_!=_": true, "_<_": true, "_>=_": true, "_+_": true,
	"!_": true, "_&&_": true, "_||_": true, "_?_:_": true, "_[_]": true,
	"size": true, "type": true, "string": true,
	"bytes": true, "substring": true, "sha256": true,
	"json_decode": true, "json_kind": true, "json_member_text": true,
}

// typeNames are the only permitted CEL type identifiers.
var typeNames = map[string]bool{"map": true, "string": true, "bool": true, "int": true}

// Scope is what is in scope of one expression.
type Scope struct {
	// Root is RootInput in a procedure, RootParams in an action or a named
	// check, empty for payload_error (only cause).
	Root string
	// Fields are the fields of Root an expression may select: InputFields for
	// input, the declared parameters for params.
	Fields []string
	// Names are the names of the earlier steps in scope.
	Names []string
	// Loop puts item (dyn) and index (int) in scope (inside a for_each step).
	Loop bool
	// Cause puts cause (string) in scope (an error-text argument, payload_error).
	Cause bool
}

// Env is the compiled base environment; it is safe for concurrent use.
type Env struct{ base *cel.Env }

// New builds the base environment: the standard operators and functions, the
// macro has only (cel.ClearMacros then cel.Macros(cel.HasMacro)), the strings
// extension (of which only substring passes Compile) and the four custom
// functions — the environment of tools/celcheck with real bindings.
func New() (*Env, error) {
	e, err := cel.NewEnv(
		cel.ClearMacros(),
		cel.Macros(cel.HasMacro),
		ext.Strings(),
		cel.Function("sha256", cel.Overload("sha256_string", []*cel.Type{cel.StringType}, cel.StringType,
			cel.UnaryBinding(sha256Fn))),
		cel.Function("json_decode", cel.Overload("json_decode_bytes", []*cel.Type{cel.BytesType}, cel.DynType,
			cel.UnaryBinding(jsonDecodeFn))),
		cel.Function("json_kind", cel.Overload("json_kind_dyn", []*cel.Type{cel.DynType}, cel.StringType,
			cel.UnaryBinding(jsonKindFn))),
		cel.Function("json_member_text", cel.Overload("json_member_text_string_string",
			[]*cel.Type{cel.StringType, cel.StringType}, cel.StringType,
			cel.BinaryBinding(jsonMemberTextFn))),
	)
	if err != nil {
		return nil, err
	}
	return &Env{base: e}, nil
}

// Program is one compiled expression.
type Program struct {
	src  string
	prg  cel.Program
	vars []string // every variable declared for it, set to null when Eval lacks it
	keys []string // the keys of a map literal that is the whole expression, in literal order; nil otherwise
}

// Source is the CEL text the program was compiled from.
func (p *Program) Source() string { return p.src }

// LiteralKeys returns the keys of the map literal that forms the whole
// expression, in the literal's order, or nil when the expression is not such
// a literal with constant string keys.
// See openspec/specs/procedure-runtime/spec.md, PRC-8.
func (p *Program) LiteralKeys() []string { return p.keys }

// Compile compiles src in scope sc and applies the refusals of tools/celcheck:
// a use of the root other than a select of one of its fields, an undeclared
// name, a function, operator or macro outside the closed list, a type name
// other than the four.
// See openspec/specs/procedure-runtime/spec.md, PRC-4, PRC-5, and PRC-7.
func (e *Env) Compile(src string, sc Scope) (*Program, error) {
	opts := []cel.EnvOption{}
	vars := []string{}
	declared := map[string]bool{}
	add := func(name string, t *cel.Type) {
		if declared[name] {
			return
		}
		declared[name] = true
		vars = append(vars, name)
		opts = append(opts, cel.Variable(name, t))
	}
	if sc.Root != "" {
		add(sc.Root, cel.DynType)
	}
	for _, n := range sc.Names {
		add(n, cel.DynType)
	}
	if sc.Loop {
		add("item", cel.DynType)
		add("index", cel.IntType)
	}
	if sc.Cause {
		add("cause", cel.StringType)
	}
	env, err := e.base.Extend(opts...)
	if err != nil {
		return nil, err
	}
	a, iss := env.Compile(src)
	if iss != nil && iss.Err() != nil {
		return nil, iss.Err()
	}
	if err := refuse(env, a, sc, declared); err != nil {
		return nil, err
	}
	prg, err := env.Program(a)
	if err != nil {
		return nil, err
	}
	return &Program{src: src, prg: prg, vars: vars, keys: literalKeys(a)}, nil
}

// refuse is the check of tools/celcheck's compile on a checked AST.
func refuse(env *cel.Env, a *cel.Ast, sc Scope, declared map[string]bool) error {
	fields := map[string]bool{}
	for _, f := range sc.Fields {
		fields[f] = true
	}
	root := sc.Root
	bad := []string{}
	allowed := map[int64]bool{}
	idents := []ast.Expr{}
	ast.PreOrderVisit(ast.NavigateAST(a.NativeRep()), ast.NewExprVisitor(func(x ast.Expr) {
		switch x.Kind() {
		case ast.SelectKind:
			s := x.AsSelect()
			if root != "" && s.Operand().Kind() == ast.IdentKind && s.Operand().AsIdent() == root {
				if !fields[s.FieldName()] {
					bad = append(bad, root+"."+s.FieldName())
				}
				allowed[s.Operand().ID()] = true
			}
		case ast.CallKind:
			c := x.AsCall()
			if root != "" && c.FunctionName() == "_[_]" && len(c.Args()) == 2 &&
				c.Args()[0].Kind() == ast.IdentKind && c.Args()[0].AsIdent() == root {
				bad = append(bad, root+"[...]")
				allowed[c.Args()[0].ID()] = true
			}
		case ast.IdentKind:
			if root != "" && x.AsIdent() == root {
				idents = append(idents, x)
			}
		}
	}))
	for _, x := range idents {
		if !allowed[x.ID()] {
			bad = append(bad, root+" as a value")
		}
	}
	if len(bad) > 0 {
		sort.Strings(bad)
		return fmt.Errorf("field of %s not in section 4: %v", root, bad)
	}
	// An overload can belong to two function names (`@in`, `_in_`
	// and `in` for the in operator); the names are visited in sorted order and the
	// first one is kept, so the refusal text does not depend on map order.
	fns := env.Functions()
	names := make([]string, 0, len(fns))
	for name := range fns {
		names = append(names, name)
	}
	sort.Strings(names)
	byOverload := map[string]string{}
	for _, name := range names {
		for _, o := range fns[name].OverloadDecls() {
			if _, ok := byOverload[o.ID()]; !ok {
				byOverload[o.ID()] = name
			}
		}
	}
	used := []string{}
	for _, r := range a.NativeRep().ReferenceMap() {
		if r.Name != "" && len(r.OverloadIDs) == 0 && !declared[r.Name] && !typeNames[r.Name] {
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
		used = slices.Compact(used)
		return fmt.Errorf("function or type name not in section 4: %v", used)
	}
	return nil
}

// literalKeys returns the constant string keys of a map literal that is the
// whole expression, in source order.
func literalKeys(a *cel.Ast) []string {
	e := a.NativeRep().Expr()
	if e.Kind() != ast.MapKind {
		return nil
	}
	keys := []string{}
	for _, en := range e.AsMap().Entries() {
		if en.Kind() != ast.MapEntryKind {
			return nil
		}
		k := en.AsMapEntry().Key()
		if k.Kind() != ast.LiteralKind {
			return nil
		}
		s, ok := k.AsLiteral().(types.String)
		if !ok {
			return nil
		}
		keys = append(keys, string(s))
	}
	return keys
}

// Vars are the values of the names in scope of one evaluation. A declared
// name missing from Vars evaluates to null (the output of a skipped step, a
// name of a branch that did not run).
// See openspec/specs/procedure-runtime/spec.md, PRC-5.
type Vars map[string]Value

// Eval evaluates the program. A CEL error (also an error of a custom
// function) is returned as an error whose text is cel-go's text of it.
func (p *Program) Eval(vars Vars) (Value, error) {
	act := make(map[string]any, len(p.vars))
	for _, n := range p.vars {
		v, ok := vars[n]
		if !ok || v.v == nil {
			act[n] = types.NullValue
			continue
		}
		act[n] = v.v
	}
	out, _, err := p.prg.Eval(act)
	if err != nil {
		return Value{}, err
	}
	if types.IsError(out) {
		return Value{}, errors.New(out.(*types.Err).String())
	}
	return Value{v: out}, nil
}

func sha256Fn(v ref.Val) ref.Val {
	s, ok := v.(types.String)
	if !ok {
		return types.MaybeNoSuchOverloadErr(v)
	}
	sum := sha256.Sum256([]byte(s))
	return types.String(hex.EncodeToString(sum[:]))
}

func jsonDecodeFn(v ref.Val) ref.Val {
	b, ok := v.(types.Bytes)
	if !ok {
		return types.MaybeNoSuchOverloadErr(v)
	}
	out, err := DecodeJSON(b)
	if err != nil {
		return types.NewErr("%s", err.Error())
	}
	return out.v
}

func jsonKindFn(v ref.Val) ref.Val {
	k, err := kind(v)
	if err != nil {
		return types.NewErr("%s", err.Error())
	}
	return types.String(k)
}

func jsonMemberTextFn(a, b ref.Val) ref.Val {
	doc, ok1 := a.(types.String)
	name, ok2 := b.(types.String)
	if !ok1 || !ok2 {
		return types.MaybeNoSuchOverloadErr(a)
	}
	t, err := MemberText(string(doc), string(name))
	if err != nil {
		return types.NewErr("%s", err.Error())
	}
	return types.String(t)
}

// kind is json_kind: the JSON kind of a decoded value with the names
// encoding/json writes into «cannot unmarshal» errors.
func kind(v ref.Val) (string, error) {
	switch v.Type() {
	case types.NullType:
		return "null", nil
	case types.BoolType:
		return "bool", nil
	case types.StringType:
		return "string", nil
	case types.IntType, types.UintType, types.DoubleType:
		return "number", nil
	case types.MapType:
		return "object", nil
	case types.ListType:
		return "array", nil
	}
	return "", fmt.Errorf("json_kind: a %s value has no JSON kind", strings.ToLower(v.Type().TypeName()))
}
