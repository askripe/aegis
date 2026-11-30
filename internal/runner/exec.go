package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/celenv"
	"github.com/askripe/aegis/internal/procedure"
	"github.com/askripe/aegis/internal/store"
)

// ctl is how a step list ended.
type ctl int

const (
	ctlNext   ctl = iota // the list ran to its end
	ctlStop              // a stop step ended the run as a success
	ctlReturn            // a return step ended the action
)

// run is one run of a procedure on one input.
type run struct {
	r        *Runner
	p        *procedure.Procedure
	msg      bus.Message // nil for an HTTP run, which has no progress point
	frame    []any       // consumer and sequence fields of a bus-run log record
	inputID  string
	emitted  []string
	emitSeen map[string]bool
}

// exec runs the require list, then the steps, with vars holding input.
func (rn *run) exec(ctx context.Context, vars celenv.Vars) error {
	for _, c := range rn.p.Require {
		if err := rn.check(c, vars); err != nil {
			return rn.own(err)
		}
	}
	_, _, err := rn.steps(ctx, rn.p.Steps, vars)
	if err != nil {
		return rn.own(err)
	}
	rn.flushEmitted(ctx)
	// Apply error_prefix to every core-generated error from the run.
	return nil
}

// prefixed puts error_prefix before a procedure-authored error text.
// See openspec/specs/procedure-runtime/spec.md, PRC-20.
func (rn *run) prefixed(s string) string {
	if rn.p.ErrorPrefix == "" {
		return s
	}
	return rn.p.ErrorPrefix + ": " + s
}

// word words the failure cause with the error-text argument prog of a step
// (`error`, `in_progress`, `in_progress_resolve`; cause in scope). Without the
// argument, or when its own evaluation fails or gives no string, the run's
// error is the cause after error_prefix. Without error_prefix, the original
// cause text is preserved.
// See openspec/specs/procedure-runtime/spec.md, PRC-20.
func (rn *run) word(prog *celenv.Program, vars celenv.Vars, cause error) error {
	if s, ok := rn.text(prog, vars, cause); ok {
		return &Error{Text: rn.prefixed(s), Cause: cause}
	}
	return rn.own(cause)
}

// wordPayload words a payload parse failure with payload_error. Without it,
// or when its evaluation fails or gives no string, the run's error is the
// core-generated parse error after error_prefix. Without error_prefix, the
// original parse error is preserved.
// See openspec/specs/procedure-runtime/spec.md, PRC-20.
func (rn *run) wordPayload(prog *celenv.Program, cause error) error {
	if s, ok := rn.text(prog, celenv.Vars{}, cause); ok {
		return &Error{Text: rn.prefixed(s), Cause: cause}
	}
	return rn.own(cause)
}

// text evaluates the error-text argument prog with cause in scope; false when
// prog is absent, fails or gives no string.
func (rn *run) text(prog *celenv.Program, vars celenv.Vars, cause error) (string, bool) {
	if prog == nil {
		return "", false
	}
	v := make(celenv.Vars, len(vars)+1)
	for k, e := range vars {
		v[k] = e
	}
	v["cause"] = celenv.String(cause.Error())
	out, err := prog.Eval(v)
	if err != nil {
		return "", false
	}
	return out.AsString()
}

// own applies error_prefix to a core-generated cause while keeping that cause
// reachable through errors.Is. Procedure-authored and client texts are not
// prefixed again; without error_prefix the original cause is returned.
// See openspec/specs/procedure-runtime/spec.md, PRC-20.
func (rn *run) own(cause error) error { return ownText(rn.p, cause) }

// ownText is own for the procedure p.
func ownText(p *procedure.Procedure, cause error) error {
	if p.ErrorPrefix == "" || cause == nil {
		return cause
	}
	switch cause.(type) {
	case *Error, *ownError, *clientError:
		return cause // already worded: a procedure text, a prefixed text or a client text
	}
	return &ownError{prefix: p.ErrorPrefix, err: cause}
}

// ownError is a core text written after error_prefix by own.
type ownError struct {
	prefix string
	err    error
}

func (e *ownError) Error() string { return e.prefix + ": " + e.err.Error() }

// Unwrap returns the core's text without the prefix.
func (e *ownError) Unwrap() error { return e.err }

// clientError preserves a YouTrack client's own text without error_prefix.
type clientError struct{ err error }

func (e *clientError) Error() string { return e.err.Error() }

// Unwrap returns the client's error.
func (e *clientError) Unwrap() error { return e.err }

// client marks an error of a YouTrack client call; nil stays nil.
func client(err error) error {
	if err == nil {
		return nil
	}
	return &clientError{err: err}
}

// inProgress sends an acknowledgement-progress signal before an external call
// in a bus run. On failure the call is skipped and prog words the error.
// See openspec/specs/procedure-runtime/spec.md, PRC-16.
func (rn *run) inProgress(ctx context.Context, prog *celenv.Program, vars celenv.Vars) error {
	if rn.msg == nil {
		return nil
	}
	if err := rn.msg.InProgress(ctx); err != nil {
		return rn.word(prog, vars, err)
	}
	return nil
}

func (rn *run) evalBool(p *celenv.Program, vars celenv.Vars) (bool, error) {
	v, err := p.Eval(vars)
	if err != nil {
		return false, err
	}
	b, ok := v.AsBool()
	if !ok {
		return false, rn.own(fmt.Errorf("expression %q gives %s, not bool", p.Source(), v.TypeName()))
	}
	return b, nil
}

func (rn *run) evalString(p *celenv.Program, vars celenv.Vars) (string, error) {
	v, err := p.Eval(vars)
	if err != nil {
		return "", err
	}
	s, ok := v.AsString()
	if !ok {
		return "", rn.own(fmt.Errorf("expression %q gives %s, not string", p.Source(), v.TypeName()))
	}
	return s, nil
}

// check evaluates one inline or named check entry.
// See openspec/specs/procedure-runtime/spec.md, PRC-11.
func (rn *run) check(c *procedure.Check, vars celenv.Vars) error {
	if c.Named != nil {
		params := make(map[string]celenv.Value, len(c.With))
		for _, a := range c.With {
			v, err := a.Expr.Eval(vars)
			if err != nil {
				return err
			}
			params[a.Name] = v
		}
		pv := celenv.Vars{celenv.RootParams: celenv.Map(params)}
		for _, e := range c.Named.All {
			if err := rn.check(e, pv); err != nil {
				return err
			}
		}
		return nil
	}
	ok, err := rn.evalBool(c.That, vars)
	if err != nil {
		return err
	}
	if ok {
		return nil
	}
	s, err := rn.evalString(c.Error, vars)
	if err != nil { // A failed check-expression evaluation uses a core-generated text.
		return rn.own(fmt.Errorf("check %q failed", c.That.Source()))
	}
	return &Error{Text: rn.prefixed(s)}
}

// steps runs a step list in order with vars (one scope per procedure run or
// action call). ctlStop and ctlReturn end the list early; val is the value
// of the return step.
func (rn *run) steps(ctx context.Context, list []*procedure.Step, vars celenv.Vars) (ctl, celenv.Value, error) {
	for _, s := range list {
		c, v, err := rn.step(ctx, s, vars)
		if err != nil || c != ctlNext {
			return c, v, err
		}
	}
	return ctlNext, celenv.Null(), nil
}

// step runs one step: when, for_each, the effect and the output.
func (rn *run) step(ctx context.Context, s *procedure.Step, vars celenv.Vars) (ctl, celenv.Value, error) {
	if s.ForEach == nil {
		if s.When != nil {
			ok, err := rn.evalBool(s.When, vars)
			if err != nil {
				return ctlNext, celenv.Value{}, err
			}
			if !ok {
				if s.Name != "" {
					vars[s.Name] = celenv.Null()
				}
				return ctlNext, celenv.Null(), nil
			}
		}
		c, out, err := rn.effect(ctx, s, vars, "")
		if err != nil {
			return ctlNext, celenv.Value{}, err
		}
		if c == ctlNext && s.Name != "" {
			vars[s.Name] = out
		}
		return c, out, nil
	}
	lv, err := s.ForEach.Eval(vars)
	if err != nil {
		return ctlNext, celenv.Value{}, err
	}
	items, ok := lv.AsList()
	if !ok {
		return ctlNext, celenv.Value{}, rn.own(fmt.Errorf("for_each %q gives %s, not list", s.ForEach.Source(), lv.TypeName()))
	}
	defer func() {
		delete(vars, "item")
		delete(vars, "index")
	}()
	outs := make([]celenv.Value, 0, len(items))
	for i, it := range items {
		vars["item"] = it
		vars["index"] = celenv.Int(int64(i))
		if s.When != nil {
			ok, err := rn.evalBool(s.When, vars)
			if err != nil {
				return ctlNext, celenv.Value{}, err
			}
			if !ok {
				outs = append(outs, celenv.Null())
				continue
			}
		}
		_, out, err := rn.effect(ctx, s, vars, ":"+strconv.Itoa(i))
		if err != nil {
			return ctlNext, celenv.Value{}, err
		}
		outs = append(outs, out)
	}
	out := celenv.List(outs)
	if s.Name != "" {
		vars[s.Name] = out
	}
	return ctlNext, out, nil
}

func (rn *run) storeOf(name string) store.Store {
	if name == procedure.StoreRecords {
		return rn.r.d.Records
	}
	return rn.r.d.Data
}

func (rn *run) youtrack() (YouTrack, error) {
	if rn.r.d.YouTrack == nil {
		return nil, rn.own(errors.New("runner: no YouTrack client"))
	}
	return rn.r.d.YouTrack, nil
}

// line writes the INFO record of a log or stop step: frame fields first, then
// procedure fields in literal order.
// See openspec/specs/procedure-runtime/spec.md, PRC-20.
func (rn *run) line(s *procedure.Step, vars celenv.Vars) error {
	v, err := s.Fields.Eval(vars)
	if err != nil {
		return err
	}
	fs, err := v.Fields(s.Fields.LiteralKeys())
	if err != nil {
		// A non-map fields value is a core-generated error.
		return rn.own(err)
	}
	for _, f := range fs {
		// Procedure log fields are restricted to string keys and scalar values.
		if t := nonScalar(f.Value); t != "" {
			return rn.own(fmt.Errorf("field %q of type %s is not a scalar", f.Key, t))
		}
	}
	args := make([]any, 0, len(rn.frame)+2*len(fs))
	args = append(args, rn.frame...)
	for _, f := range fs {
		v := f.Value
		if str, ok := v.(string); ok {
			v = jsonString(str)
		}
		args = append(args, f.Key, v)
	}
	rn.r.lg.Log(context.Background(), slog.LevelInfo, s.Message, args...)
	return nil
}

// nonScalar names the CEL type of a log field value that is not a scalar
// (null, bool, int, uint, double, string), or gives "" for a scalar.
func nonScalar(v any) string {
	switch v.(type) {
	case nil, bool, int64, uint64, float64, string:
		return ""
	case []any:
		return "list"
	case map[string]any:
		return "map"
	case []byte:
		return "bytes"
	}
	return fmt.Sprintf("%T", v)
}

// jsonString makes slog use encoding/json string escaping for procedure fields,
// including HTML-sensitive runes, so their representation follows CEL JSON output.
// See openspec/specs/procedure-runtime/spec.md, PRC-8 and PRC-20.
type jsonString string

func (s jsonString) MarshalJSON() ([]byte, error) { return json.Marshal(string(s)) }

func (s jsonString) String() string { return string(s) }

// effect runs the effect of one step (one element of a for_each step) and
// returns its output. idSuffix is ":<index>" inside a for_each step.
func (rn *run) effect(ctx context.Context, s *procedure.Step, vars celenv.Vars, idSuffix string) (ctl, celenv.Value, error) {
	null := celenv.Null()
	switch s.Do {
	case procedure.DoAssert:
		for _, c := range s.Checks {
			if err := rn.check(c, vars); err != nil {
				return ctlNext, null, err
			}
		}
		return ctlNext, null, nil

	case procedure.DoCompute:
		v, err := s.Value.Eval(vars)
		if err != nil {
			return ctlNext, null, rn.word(s.Error, vars, err)
		}
		return ctlNext, v, nil

	case procedure.DoStoreGet:
		key, err := rn.evalString(s.Key, vars)
		if err != nil {
			return ctlNext, null, err
		}
		if err := rn.inProgress(ctx, s.InProgress, vars); err != nil {
			return ctlNext, null, err
		}
		cctx, cancel := context.WithTimeout(ctx, StoreTimeout)
		e, err := rn.storeOf(s.Store).Get(cctx, key)
		cancel()
		if err != nil {
			if errors.Is(err, store.ErrNotFound) && s.Absent != procedure.AbsentError {
				return ctlNext, null, nil
			}
			return ctlNext, null, rn.word(s.Error, vars, err)
		}
		return ctlNext, celenv.Bytes(e.Value), nil

	case procedure.DoStorePut:
		key, err := rn.evalString(s.Key, vars)
		if err != nil {
			return ctlNext, null, err
		}
		v, err := s.Value.Eval(vars)
		if err != nil {
			return ctlNext, null, err
		}
		b, err := v.JSON(s.Value.LiteralKeys())
		if err != nil {
			return ctlNext, null, rn.own(fmt.Errorf("encode %s: %w", key, err))
		}
		if err := rn.inProgress(ctx, s.InProgress, vars); err != nil {
			return ctlNext, null, err
		}
		st := rn.storeOf(s.Store)
		cctx, cancel := context.WithTimeout(ctx, StoreTimeout)
		switch s.Mode {
		case procedure.ModeOverwrite:
			_, err = st.Put(cctx, key, b)
		case procedure.ModeCreate:
			_, err = st.Create(cctx, key, b)
		default: // create_or_keep
			_, err = st.Create(cctx, key, b)
			if errors.Is(err, store.ErrExists) {
				err = nil
			}
		}
		cancel()
		if err != nil {
			return ctlNext, null, rn.word(s.Error, vars, err)
		}
		return ctlNext, null, nil

	case procedure.DoPublishEvent:
		var b []byte
		if s.Raw != nil {
			raw, err := rn.evalString(s.Raw, vars)
			if err != nil {
				return ctlNext, null, err
			}
			b = []byte(raw)
		} else {
			v, err := s.Data.Eval(vars)
			if err != nil {
				return ctlNext, null, err
			}
			b, err = v.JSON(s.Data.LiteralKeys())
			if err != nil {
				return ctlNext, null, rn.own(fmt.Errorf("encode the event on %s: %w", s.Subject, err))
			}
		}
		if err := rn.inProgress(ctx, s.InProgress, vars); err != nil {
			return ctlNext, null, err
		}
		cctx, cancel := context.WithTimeout(ctx, StoreTimeout)
		seq, err := rn.r.d.Bus.Publish(cctx, s.Subject, rn.p.Name+":"+rn.inputID+idSuffix, b)
		cancel()
		if err != nil {
			return ctlNext, null, rn.word(s.Error, vars, err)
		}
		return ctlNext, celenv.Int(int64(seq)), nil

	case procedure.DoEmit:
		key, err := rn.emit(ctx, s, vars)
		if err != nil {
			return ctlNext, null, err
		}
		return ctlNext, celenv.String(key), nil

	case procedure.DoCreateTicket:
		summary, err := rn.evalString(s.Summary, vars)
		if err != nil {
			return ctlNext, null, err
		}
		description, err := rn.evalString(s.Description, vars)
		if err != nil {
			return ctlNext, null, err
		}
		yt, err := rn.youtrack()
		if err != nil {
			return ctlNext, null, err
		}
		pid, ok := rn.r.cachedProject(s.Project)
		if !ok {
			if err := rn.inProgress(ctx, s.InProgressResolve, vars); err != nil {
				return ctlNext, null, err
			}
			cctx, cancel := context.WithTimeout(ctx, YouTrackTimeout)
			pid, err = yt.Resolve(cctx, s.Project)
			cancel()
			if err != nil {
				return ctlNext, null, client(err)
			}
			rn.r.cacheProject(s.Project, pid)
		}
		if err := rn.inProgress(ctx, s.InProgress, vars); err != nil {
			return ctlNext, null, err
		}
		cctx, cancel := context.WithTimeout(ctx, YouTrackTimeout)
		id, err := yt.Create(cctx, pid, summary, description)
		cancel()
		if err != nil {
			return ctlNext, null, client(err)
		}
		return ctlNext, celenv.String(id), nil

	case procedure.DoComment:
		issue, err := rn.evalString(s.Issue, vars)
		if err != nil {
			return ctlNext, null, err
		}
		text, err := rn.evalString(s.Text, vars)
		if err != nil {
			return ctlNext, null, err
		}
		yt, err := rn.youtrack()
		if err != nil {
			return ctlNext, null, err
		}
		if err := rn.inProgress(ctx, s.InProgress, vars); err != nil {
			return ctlNext, null, err
		}
		cctx, cancel := context.WithTimeout(ctx, YouTrackTimeout)
		err = yt.Comment(cctx, issue, text)
		cancel()
		if err != nil {
			return ctlNext, null, client(err)
		}
		return ctlNext, null, nil

	case procedure.DoGetTicket:
		issue, err := rn.evalString(s.Issue, vars)
		if err != nil {
			return ctlNext, null, err
		}
		yt, err := rn.youtrack()
		if err != nil {
			return ctlNext, null, err
		}
		if err := rn.inProgress(ctx, s.InProgress, vars); err != nil {
			return ctlNext, null, err
		}
		cctx, cancel := context.WithTimeout(ctx, YouTrackTimeout)
		resolved, err := yt.Poll(cctx, issue)
		cancel()
		if err != nil {
			return ctlNext, null, client(err)
		}
		return ctlNext, celenv.Map(map[string]celenv.Value{"resolved": celenv.Bool(resolved)}), nil

	case procedure.DoLog:
		return ctlNext, null, rn.line(s, vars)

	case procedure.DoStop:
		if err := rn.line(s, vars); err != nil {
			return ctlNext, null, err
		}
		return ctlStop, null, nil

	case procedure.DoIf:
		ok, err := rn.evalBool(s.That, vars)
		if err != nil {
			return ctlNext, null, err
		}
		list := s.Else
		if ok {
			list = s.Then
		}
		return rn.steps(ctx, list, vars)

	case procedure.DoCall:
		params := make(map[string]celenv.Value, len(s.With))
		for _, a := range s.With {
			v, err := a.Expr.Eval(vars)
			if err != nil {
				return ctlNext, null, err
			}
			params[a.Name] = v
		}
		av := celenv.Vars{celenv.RootParams: celenv.Map(params)}
		c, v, err := rn.steps(ctx, s.Action.Steps, av)
		if err != nil {
			return ctlNext, null, err
		}
		if c == ctlReturn {
			return ctlNext, v, nil
		}
		return ctlNext, null, nil

	case procedure.DoReturn:
		v, err := s.Value.Eval(vars)
		if err != nil {
			return ctlNext, null, err
		}
		return ctlReturn, v, nil
	}
	return ctlNext, null, rn.own(fmt.Errorf("runner: unknown step type %q", s.Do))
}
