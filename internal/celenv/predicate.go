package celenv

import (
	"fmt"
	"sync"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
)

// PredicateCostLimit bounds one settings predicate evaluation.
const PredicateCostLimit uint64 = 100_000

// predicateEnv compiles settings predicates with the process function set
// (PRC-23, PRC-24) and the roots data and now. It does not contain eval_when,
// so a predicate cannot evaluate another predicate.
type predicateEnv struct {
	env   *cel.Env
	mu    sync.Mutex
	cache map[string]cel.Program
}

func newPredicateEnv(base *cel.Env) (*predicateEnv, error) {
	env, err := base.Extend(cel.Variable("data", cel.DynType), cel.Variable("now", cel.TimestampType))
	if err != nil {
		return nil, err
	}
	return &predicateEnv{env: env, cache: map[string]cel.Program{}}, nil
}

func (p *predicateEnv) compile(src string) (cel.Program, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if program, ok := p.cache[src]; ok {
		return program, nil
	}
	checked, iss := p.env.Compile(src)
	if iss != nil && iss.Err() != nil {
		return nil, iss.Err()
	}
	declared := map[string]bool{"data": true, "now": true}
	if err := refuseTransition(p.env, checked, declared); err != nil {
		return nil, err
	}
	if !checked.OutputType().IsExactType(types.BoolType) && !checked.OutputType().IsExactType(types.DynType) {
		return nil, fmt.Errorf("predicate must yield a bool, got %s", checked.OutputType())
	}
	program, err := p.env.Program(checked, cel.CostLimit(PredicateCostLimit))
	if err != nil {
		return nil, err
	}
	p.cache[src] = program
	return program, nil
}

func (p *predicateEnv) eval(args ...ref.Val) ref.Val {
	src, ok := args[0].(types.String)
	if !ok {
		return types.NewErr("eval_when: expression must be a string")
	}
	program, err := p.compile(string(src))
	if err != nil {
		return types.NewErr("eval_when: %v", err)
	}
	out, _, err := program.Eval(map[string]any{"data": args[1], "now": args[2]})
	if err != nil {
		return types.NewErr("eval_when: %v", err)
	}
	result, ok := out.(types.Bool)
	if !ok {
		return types.NewErr("eval_when: predicate yielded %s, not a bool", out.Type())
	}
	return result
}

// CompilePredicate checks that src is a valid settings predicate over data and
// now. Hosts call it when settings load, so eval_when never meets an invalid
// expression at run time.
func CompilePredicate(src string) error {
	env, err := NewTransition()
	if err != nil {
		return err
	}
	_, err = env.predicates.compile(src)
	return err
}
