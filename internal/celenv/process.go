package celenv

import (
	"fmt"
	"slices"
	"sort"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/ast"
	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
	"github.com/google/cel-go/ext"
)

// TransitionCostLimit is the maximum CEL cost of one process transition.
const TransitionCostLimit uint64 = 1_000_000

// TransitionVariables are the only roots available to every process
// transition. Params and NotAfter are added only for callable process modules.
var TransitionVariables = []string{
	"state", "data", "event", "slot", "result", "slots", "start_at",
	"settings", "settings_revision",
}

// RootNotAfter is the callable invocation's persisted deadline. It is null
// when no callable invocation supplied one.
const RootNotAfter = "not_after"

var transitionFunctions = func() map[string]bool {
	out := map[string]bool{}
	for name, ok := range functions {
		out[name] = ok
	}
	for _, name := range []string{
		"_-_", "-_", "_>_", "_<=_", "_*_", "_/_", "_%_", "@in", "_in_", "in",
		"int", "double", "timestamp", "duration",
		"join", "split", "trim", "lowerAscii", "startsWith", "endsWith", "slice",
		"flatten", "transformList", "transformMap", "transformMapEntry", "cel.@mapInsert",
		"md_text", "md_prepared", "url_query", "epoch_ms", "ts_ms", "ts_valid", "json_encode", "hex16",
		"aegis_marker", "aegis_marker_line", "aegis_marker_parse",
		"aegis_issue_token_parse", "agg_compose_comment", "agg_compose_prepared", "eval_when", "@not_strictly_false", "__not_strictly_false__",
	} {
		out[name] = true
	}
	return out
}()

var transitionTypeNames = map[string]bool{
	"map": true, "string": true, "bool": true, "int": true,
	"list": true, "double": true, "timestamp": true, "duration": true,
}

// TransitionEnv is the pure, closed process-transition environment. It has no
// clock, random source, regular-expression evaluator, I/O binding, or mutable
// process state. Programs are safe for concurrent evaluation with distinct Vars.
type TransitionEnv struct {
	base       *cel.Env
	predicates *predicateEnv
}

// NewTransition builds the process CEL environment of PRC-23 and PRC-24.
func NewTransition() (*TransitionEnv, error) {
	e, err := cel.NewEnv(
		cel.ClearMacros(),
		cel.Macros(cel.HasMacro, cel.MapMacro, cel.FilterMacro, cel.ExistsMacro, cel.AllMacro),
		cel.Constant("timestamp", types.NewTypeTypeWithParam(cel.TimestampType), cel.TimestampType),
		cel.Constant("duration", types.NewTypeTypeWithParam(cel.DurationType), cel.DurationType),
		ext.Strings(),
		ext.Lists(),
		ext.TwoVarComprehensions(),
		cel.Function("sha256", cel.Overload("sha256_string", []*cel.Type{cel.StringType}, cel.StringType,
			cel.UnaryBinding(sha256Fn))),
		cel.Function("json_decode", cel.Overload("json_decode_bytes", []*cel.Type{cel.BytesType}, cel.DynType,
			cel.UnaryBinding(jsonDecodeFn))),
		cel.Function("json_kind", cel.Overload("json_kind_dyn", []*cel.Type{cel.DynType}, cel.StringType,
			cel.UnaryBinding(jsonKindFn))),
		cel.Function("json_member_text", cel.Overload("json_member_text_string_string",
			[]*cel.Type{cel.StringType, cel.StringType}, cel.StringType,
			cel.BinaryBinding(jsonMemberTextFn))),
		cel.Function("md_text", cel.Overload("md_text_string_int", []*cel.Type{cel.StringType, cel.IntType}, cel.StringType,
			cel.BinaryBinding(mdTextCEL))),
		cel.Function("md_prepared", cel.Overload("md_prepared_string_int", []*cel.Type{cel.StringType, cel.IntType}, cel.StringType,
			cel.BinaryBinding(mdPreparedCEL))),
		cel.Function("url_query", cel.Overload("url_query_string", []*cel.Type{cel.StringType}, cel.StringType,
			cel.UnaryBinding(urlQueryCEL))),
		cel.Function("epoch_ms", cel.Overload("epoch_ms_timestamp", []*cel.Type{cel.TimestampType}, cel.IntType,
			cel.UnaryBinding(epochMSCEL))),
		cel.Function("ts_ms", cel.Overload("ts_ms_int", []*cel.Type{cel.IntType}, cel.TimestampType,
			cel.UnaryBinding(tsMSCEL))),
		cel.Function("ts_valid", cel.Overload("ts_valid_string", []*cel.Type{cel.StringType}, cel.BoolType,
			cel.UnaryBinding(tsValidCEL))),
		cel.Function("json_encode", cel.Overload("json_encode_dyn", []*cel.Type{cel.DynType}, cel.StringType,
			cel.UnaryBinding(jsonEncodeCEL))),
		cel.Function("hex16", cel.Overload("hex16_string", []*cel.Type{cel.StringType}, cel.StringType,
			cel.UnaryBinding(hex16CEL))),
		cel.Function("aegis_marker", cel.Overload("aegis_marker_string_list", []*cel.Type{cel.StringType, cel.ListType(cel.DynType)}, cel.StringType,
			cel.BinaryBinding(aegisMarkerCEL))),
		cel.Function("aegis_marker_line", cel.Overload("aegis_marker_line_string_string", []*cel.Type{cel.StringType, cel.StringType}, cel.StringType,
			cel.BinaryBinding(aegisMarkerLineCEL))),
		cel.Function("aegis_marker_parse", cel.Overload("aegis_marker_parse_string", []*cel.Type{cel.StringType}, cel.DynType,
			cel.UnaryBinding(aegisMarkerParseCEL))),
		cel.Function("aegis_issue_token_parse", cel.Overload("aegis_issue_token_parse_string", []*cel.Type{cel.StringType}, cel.DynType,
			cel.UnaryBinding(aegisIssueTokenParseCEL))),
		cel.Function("agg_compose_comment", cel.Overload("agg_compose_comment_list_dyn", []*cel.Type{cel.ListType(cel.DynType), cel.DynType}, cel.DynType,
			cel.BinaryBinding(aggComposeCommentCEL))),
		cel.Function("agg_compose_prepared", cel.Overload("agg_compose_prepared_list_dyn", []*cel.Type{cel.ListType(cel.DynType), cel.DynType}, cel.DynType,
			cel.BinaryBinding(aggComposePreparedCEL))),
	)
	if err != nil {
		return nil, err
	}
	predicates, err := newPredicateEnv(e)
	if err != nil {
		return nil, err
	}
	// eval_when evaluates a settings predicate (TKM-19, fork D-21, superseded
	// by D-37 with the same choice) over the
	// record data and a pure timestamp; it is the only way a transition can
	// run an expression that comes from settings rather than the definition.
	e, err = e.Extend(cel.Function("eval_when", cel.Overload("eval_when_string_dyn_timestamp",
		[]*cel.Type{cel.StringType, cel.DynType, cel.TimestampType}, cel.BoolType,
		cel.FunctionBinding(predicates.eval))))
	if err != nil {
		return nil, err
	}
	return &TransitionEnv{base: e, predicates: predicates}, nil
}

// RootImports is the root of the variables modules a process type imports
// (owner answer E-35/E-36, P-47): imports.<module>.<name>. Only a type that
// declares import sees it.
const RootImports = "imports"

// CompileImports compiles one process transition. When callable is true,
// params and the nullable not_after timestamp are added to the otherwise fixed
// root set; when imports is true, the imports root is added. Every program has
// the mandatory cost bound installed before evaluation.
func (e *TransitionEnv) CompileImports(src string, callable, imports bool) (*Program, error) {
	names := append([]string(nil), TransitionVariables...)
	if callable {
		names = append(names, RootParams, RootNotAfter)
	}
	if imports {
		names = append(names, RootImports)
	}
	return e.compileRoots(src, names)
}

// RegistrationVariables are the roots of an EFC-15 registration entries
// expression: the type's validated settings and, for a type that declares
// import, the imports root (owner answer E-50 to F-1009, amendment P-69).
var RegistrationVariables = []string{"settings"}

// CompileRegistration compiles the entries expression of one EFC-15
// registration over the roots settings and, when imports is true, imports,
// with the function surface and cost bound of a process transition.
func (e *TransitionEnv) CompileRegistration(src string, imports bool) (*Program, error) {
	names := append([]string(nil), RegistrationVariables...)
	if imports {
		names = append(names, RootImports)
	}
	return e.compileRoots(src, names)
}

func (e *TransitionEnv) compileRoots(src string, names []string) (*Program, error) {
	opts := make([]cel.EnvOption, 0, len(names))
	declared := make(map[string]bool, len(names))
	for _, name := range names {
		declared[name] = true
		opts = append(opts, cel.Variable(name, cel.DynType))
	}
	env, err := e.base.Extend(opts...)
	if err != nil {
		return nil, err
	}
	a, iss := env.Compile(src)
	if iss != nil && iss.Err() != nil {
		return nil, iss.Err()
	}
	if err := refuseTransition(env, a, declared); err != nil {
		return nil, err
	}
	prg, err := env.Program(a, cel.CostLimit(TransitionCostLimit))
	if err != nil {
		return nil, err
	}
	return &Program{src: src, prg: prg, vars: names, keys: literalKeys(a)}, nil
}

func refuseTransition(env *cel.Env, a *cel.Ast, declared map[string]bool) error {
	locals := map[string]bool{"@result": true}
	ast.PreOrderVisit(ast.NavigateAST(a.NativeRep()), ast.NewExprVisitor(func(x ast.Expr) {
		if x.Kind() == ast.ComprehensionKind {
			comprehension := x.AsComprehension()
			locals[comprehension.IterVar()] = true
			if comprehension.HasIterVar2() {
				locals[comprehension.IterVar2()] = true
			}
		}
	}))
	fns := env.Functions()
	names := make([]string, 0, len(fns))
	for name := range fns {
		names = append(names, name)
	}
	sort.Strings(names)
	byOverload := map[string]string{}
	for _, name := range names {
		for _, overload := range fns[name].OverloadDecls() {
			if _, present := byOverload[overload.ID()]; !present {
				byOverload[overload.ID()] = name
			}
		}
	}
	used := []string{}
	for _, r := range a.NativeRep().ReferenceMap() {
		if r.Name != "" && len(r.OverloadIDs) == 0 && !declared[r.Name] && !locals[r.Name] && !transitionTypeNames[r.Name] {
			used = append(used, "type name "+r.Name)
		}
		for _, id := range r.OverloadIDs {
			name := byOverload[id]
			if name == "" {
				name = id
			}
			if !transitionFunctions[name] {
				used = append(used, name)
			}
		}
	}
	if len(used) != 0 {
		sort.Strings(used)
		used = slices.Compact(used)
		return fmt.Errorf("function or type name not in the process CEL surface: %v", used)
	}
	return nil
}

func unaryString(v ref.Val, fn func(string) (string, error)) ref.Val {
	s, ok := v.(types.String)
	if !ok {
		return types.MaybeNoSuchOverloadErr(v)
	}
	out, err := fn(string(s))
	if err != nil {
		return types.NewErr("%s", err.Error())
	}
	return types.String(out)
}

func mdTextCEL(a, b ref.Val) ref.Val {
	s, ok1 := a.(types.String)
	n, ok2 := b.(types.Int)
	if !ok1 || !ok2 {
		return types.MaybeNoSuchOverloadErr(a)
	}
	out, err := MDText(string(s), int64(n))
	if err != nil {
		return types.NewErr("%s", err.Error())
	}
	return types.String(out)
}

func mdPreparedCEL(a, b ref.Val) ref.Val {
	s, ok1 := a.(types.String)
	n, ok2 := b.(types.Int)
	if !ok1 || !ok2 {
		return types.MaybeNoSuchOverloadErr(a)
	}
	out, err := MDPrepared(string(s), int64(n))
	if err != nil {
		return types.NewErr("%s", err.Error())
	}
	return types.String(out)
}

func urlQueryCEL(v ref.Val) ref.Val {
	return unaryString(v, func(s string) (string, error) { return URLQuery(s), nil })
}

func epochMSCEL(v ref.Val) ref.Val {
	t, ok := v.(types.Timestamp)
	if !ok {
		return types.MaybeNoSuchOverloadErr(v)
	}
	return types.Int(EpochMS(t.Time))
}

func tsMSCEL(v ref.Val) ref.Val {
	n, ok := v.(types.Int)
	if !ok {
		return types.MaybeNoSuchOverloadErr(v)
	}
	return types.Timestamp{Time: TSMS(int64(n))}
}

func jsonEncodeCEL(v ref.Val) ref.Val {
	out, err := JSONEncode(Value{v: v})
	if err != nil {
		return types.NewErr("%s", err.Error())
	}
	return types.String(out)
}

func tsValidCEL(v ref.Val) ref.Val {
	s, ok := v.(types.String)
	if !ok {
		return types.MaybeNoSuchOverloadErr(v)
	}
	return types.Bool(TSValid(string(s)))
}

func hex16CEL(v ref.Val) ref.Val {
	return unaryString(v, func(s string) (string, error) { return Hex16(s), nil })
}

func aegisMarkerCEL(a, b ref.Val) ref.Val {
	kind, ok := a.(types.String)
	if !ok {
		return types.MaybeNoSuchOverloadErr(a)
	}
	parts, ok := Value{v: b}.AsList()
	if !ok {
		return types.MaybeNoSuchOverloadErr(b)
	}
	out, err := AegisMarker(string(kind), parts)
	if err != nil {
		return types.NewErr("%s", err.Error())
	}
	return types.String(out)
}

func aegisMarkerLineCEL(a, b ref.Val) ref.Val {
	kind, ok1 := a.(types.String)
	value, ok2 := b.(types.String)
	if !ok1 || !ok2 {
		return types.MaybeNoSuchOverloadErr(a)
	}
	out, err := AegisMarkerLine(string(kind), string(value))
	if err != nil {
		return types.NewErr("%s", err.Error())
	}
	return types.String(out)
}

func aegisMarkerParseCEL(v ref.Val) ref.Val {
	line, ok := v.(types.String)
	if !ok {
		return types.MaybeNoSuchOverloadErr(v)
	}
	marker, ok := AegisMarkerParse(string(line))
	if !ok {
		return types.NullValue
	}
	out, err := FromNative(map[string]any{"kind": marker.Kind, "value": marker.Value})
	if err != nil {
		return types.NewErr("%s", err.Error())
	}
	return out.v
}

func aegisIssueTokenParseCEL(v ref.Val) ref.Val {
	value, ok := v.(types.String)
	if !ok {
		return types.MaybeNoSuchOverloadErr(v)
	}
	token, ok := AegisIssueTokenParse(string(value))
	if !ok {
		return types.NullValue
	}
	out, err := FromNative(map[string]any{"link_hash": token.LinkHash, "episode": token.Episode})
	if err != nil {
		return types.NewErr("%s", err.Error())
	}
	return out.v
}

func aggComposeCommentCEL(a, b ref.Val) ref.Val {
	items, ok := Value{v: a}.AsList()
	if !ok {
		return types.MaybeNoSuchOverloadErr(a)
	}
	out, err := AggComposeComment(items, Value{v: b})
	if err != nil {
		return types.NewErr("%s", err.Error())
	}
	return out.v
}

func aggComposePreparedCEL(a, b ref.Val) ref.Val {
	items, ok := Value{v: a}.AsList()
	if !ok {
		return types.MaybeNoSuchOverloadErr(a)
	}
	out, err := AggComposePrepared(items, Value{v: b})
	if err != nil {
		return types.NewErr("%s", err.Error())
	}
	return out.v
}
