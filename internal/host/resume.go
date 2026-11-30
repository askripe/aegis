package host

import (
	"context"
	"fmt"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/store"
	"github.com/oklog/ulid/v2"
)

// ResumeResult identifies the operator request published after a successful
// halt reset. RequestID can be used to find the fixed reconciliation message.
type ResumeResult struct {
	RequestID string
	MessageID string
}

// ResumeModule composes the runtime-owned halt reset and reconciliation. The
// operator process has no long-lived watch set, so it supplies a fresh gate for
// effectrt to update before the command is published. The force values of the
// published request come from the commands settings (E-25 / F-166, P-32).
func ResumeModule(ctx context.Context, catalog store.Store, publisher bus.V2, processType, requestID string, force effectrt.ForceValues) (ResumeResult, error) {
	if catalog == nil || publisher == nil {
		return ResumeResult{}, fmt.Errorf("host: module resume: catalog and publisher are required")
	}
	if requestID == "" {
		requestID = ulid.Make().String()
	}
	adapter := effectrt.PublisherFunc(func(ctx context.Context, publication effectrt.Publication) error {
		_, err := publisher.PublishMessage(ctx, bus.Publication{
			Subject: publication.Subject, MsgID: publication.MsgID, Data: publication.Data, Headers: publication.Headers,
		})
		return err
	})
	if err := effectrt.ResumeModule(ctx, catalog, adapter, effectrt.NewHaltSet(), processType, requestID, force); err != nil {
		return ResumeResult{}, fmt.Errorf("host: module resume %s: %w", processType, err)
	}
	return ResumeResult{RequestID: requestID, MessageID: "rcnreq:op:" + requestID}, nil
}
