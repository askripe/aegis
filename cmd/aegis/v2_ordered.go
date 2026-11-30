package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/procedure"
)

type orderedInvocation struct {
	procedure string
	sequence  uint64
}

type orderedInvocationKey struct{}

func withOrderedInvocation(ctx context.Context, p *procedure.Procedure, message bus.Message) context.Context {
	return context.WithValue(ctx, orderedInvocationKey{}, orderedInvocation{procedure: p.Name, sequence: message.Seq()})
}

type orderedYouTrackAdapter struct {
	conn       *natsx.Conn
	callerType string
	callMu     sync.Mutex
	now        func() time.Time
}

func newOrderedYouTrackAdapter(conn *natsx.Conn, instance string) *orderedYouTrackAdapter {
	digest := sha256.Sum256([]byte(instance))
	return &orderedYouTrackAdapter{
		conn: conn, callerType: "ordered" + hex.EncodeToString(digest[:])[:12], now: time.Now,
	}
}

func (a *orderedYouTrackAdapter) Resolve(_ context.Context, shortName string) (string, error) {
	// v2 create_issue resolves the short project name inside the YouTrack
	// effector. Keeping it as the runner's opaque project id preserves its cache
	// without making a second, host-side YouTrack call.
	if shortName == "" {
		return "", errors.New("ordered YouTrack project is empty")
	}
	return shortName, nil
}

func (a *orderedYouTrackAdapter) Create(ctx context.Context, projectID, summary, description string) (string, error) {
	args := map[string]any{"project": projectID, "summary": summary, "description": description}
	args["marker"] = "aegis2i" + orderedDigest("marker", ctx, "create_issue", args) + "e0"
	result, err := a.call(ctx, "create_issue", args)
	if err != nil {
		return "", err
	}
	issue, _ := result.Output["issue"].(string)
	if issue == "" {
		return "", errors.New("ordered YouTrack create returned no issue")
	}
	return issue, nil
}

func (a *orderedYouTrackAdapter) Comment(ctx context.Context, issue, text string) error {
	args := map[string]any{"issue": issue, "text": text}
	args["marker"] = "v1:ordered:" + orderedDigest("comment", ctx, "comment", args)
	_, err := a.call(ctx, "comment", args)
	return err
}

func (a *orderedYouTrackAdapter) Poll(ctx context.Context, issue string) (bool, error) {
	result, err := a.call(ctx, "get_issue", map[string]any{"issue": issue})
	if err != nil {
		return false, err
	}
	resolved, present := result.Output["resolved"]
	if !present || resolved == nil {
		return false, nil
	}
	switch value := resolved.(type) {
	case json.Number:
		milliseconds, err := value.Int64()
		return err == nil && milliseconds > 0, err
	case float64:
		return value > 0, nil
	case int64:
		return value > 0, nil
	default:
		return false, errors.New("ordered YouTrack poll returned an invalid resolution")
	}
}

func (a *orderedYouTrackAdapter) call(ctx context.Context, operation string, args map[string]any) (effector.Result, error) {
	a.callMu.Lock()
	defer a.callMu.Unlock()
	now := a.now().UTC()
	identity := orderedDigest("identity", ctx, operation, args)
	correlation := orderedDigest("correlation", ctx, operation, args)
	command := effector.Command{
		V: 1, Kind: "command", CmdID: identity[:40], EffectKey: correlation[:40], Corr: correlation[:40],
		Target: "youtrack", Op: operation,
		Caller:  effector.Caller{Type: a.callerType, PID: correlation[:32], Slot: operation, Gen: 1, Depth: 1},
		ReplyTo: "aegis.res." + a.callerType, Args: args, IssuedAt: now, NotAfter: now.Add(10 * time.Second),
		Retry: effector.Retry{MaxAttempts: 1, Backoff: 100 * time.Millisecond, BackoffMax: time.Second},
	}
	encoded, err := effector.EncodeCommand(command)
	if err != nil {
		return effector.Result{}, err
	}
	data, err := a.conn.RequestEffector(ctx, natsx.EffectorRequest{
		Subject: "aegis.cmd.youtrack." + operation, MsgID: "cmd:" + command.CmdID,
		ReplySubject: command.ReplyTo, Data: encoded, Timeout: 10 * time.Second, CmdID: command.CmdID,
	})
	if err != nil {
		return effector.Result{}, err
	}
	result, err := effector.DecodeResult(data)
	if err != nil {
		return effector.Result{}, err
	}
	if result.CmdID != command.CmdID || result.Target != command.Target || result.Op != command.Op {
		return effector.Result{}, errors.New("ordered effector result identity mismatch")
	}
	if result.Status != effector.StatusOK {
		code := "operation_failed"
		if result.Error != nil && result.Error.Code != "" {
			code = result.Error.Code
		}
		return effector.Result{}, fmt.Errorf("ordered effector youtrack.%s: %s", operation, code)
	}
	return result, nil
}

func orderedDigest(prefix string, ctx context.Context, operation string, args map[string]any) string {
	identity := prefix + "\n" + operation
	if invocation, ok := ctx.Value(orderedInvocationKey{}).(orderedInvocation); ok {
		identity += "\n" + invocation.procedure + "\n" + strconv.FormatUint(invocation.sequence, 10)
	}
	encoded, _ := json.Marshal(args)
	identity += "\n" + string(encoded)
	digest := sha256.Sum256([]byte(identity))
	return hex.EncodeToString(digest[:])
}

var _ interface {
	Resolve(context.Context, string) (string, error)
	Create(context.Context, string, string, string) (string, error)
	Comment(context.Context, string, string) error
	Poll(context.Context, string) (bool, error)
} = (*orderedYouTrackAdapter)(nil)
