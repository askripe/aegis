package natsx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/askripe/aegis/internal/bus"
)

// EffectorRequest is one acknowledged command publication and its correlated
// reply subscription. It is used by the legacy ordered-procedure adapter; v2
// process runtimes remain fully asynchronous.
type EffectorRequest struct {
	Subject      string
	MsgID        string
	ReplySubject string
	Data         []byte
	Timeout      time.Duration
	CmdID        string
}

// RequestEffector subscribes before publishing, then waits for one reply on the
// command's reply subject. The existing connection, stream, deduplication and
// trace propagation are reused; no second NATS stack is created.
func (c *Conn) RequestEffector(ctx context.Context, request EffectorRequest) ([]byte, error) {
	if request.Subject == "" || request.ReplySubject == "" || request.MsgID == "" {
		return nil, errors.New("natsx: effector request subject, id and reply subject are required")
	}
	if request.Timeout <= 0 {
		return nil, errors.New("natsx: effector request timeout must be positive")
	}
	subscription, err := c.nc.SubscribeSync(request.ReplySubject)
	if err != nil {
		return nil, fmt.Errorf("natsx: effector reply subscription: %w", err)
	}
	defer func() { _ = subscription.Unsubscribe() }()
	if request.CmdID == "" {
		if err := subscription.AutoUnsubscribe(1); err != nil {
			return nil, fmt.Errorf("natsx: effector reply subscription limit: %w", err)
		}
	}
	if err := c.nc.Flush(); err != nil {
		return nil, fmt.Errorf("natsx: effector reply subscription flush: %w", err)
	}
	publication := bus.Publication{
		Subject: request.Subject, MsgID: request.MsgID, Data: request.Data,
		Trace: bus.TraceFromContext(ctx),
	}
	if _, err := c.bus.PublishMessage(ctx, publication); err != nil {
		return nil, err
	}
	waitCtx, cancel := context.WithTimeout(ctx, request.Timeout)
	defer cancel()
	message, err := subscription.NextMsgWithContext(waitCtx)
	if err != nil {
		return nil, fmt.Errorf("natsx: effector reply on %s: %w", request.ReplySubject, err)
	}
	for request.CmdID != "" {
		var identity struct {
			CmdID string `json:"cmd_id"`
		}
		if json.Unmarshal(message.Data, &identity) == nil && identity.CmdID == request.CmdID {
			break
		}
		message, err = subscription.NextMsgWithContext(waitCtx)
		if err != nil {
			return nil, fmt.Errorf("natsx: effector reply on %s: %w", request.ReplySubject, err)
		}
	}
	if message == nil {
		return nil, errors.New("natsx: empty effector reply")
	}
	return append([]byte(nil), message.Data...), nil
}
