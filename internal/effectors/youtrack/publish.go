package youtrack

import (
	"context"
	"strings"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
)

// resultPublisher preserves the two dynamic, allowlisted error messages that
// YTE requires while the common processor sanitizes all other operation text.
// The common done record is updated by revision before the single publication.
type resultPublisher struct {
	effector *Effector
	base     effector.Publisher
}

func (p resultPublisher) Publish(ctx context.Context, subject, msgID string, data []byte) (uint64, error) {
	if strings.HasPrefix(subject, "aegis.res.") {
		if result, err := effector.DecodeResult(data); err == nil && result.Error != nil &&
			(result.Error.Code == primitive.CodeStateMismatch || result.Error.Code == primitive.CodeNotOwnComment) {
			if message, ok := p.effector.failureMessages.Load(result.CmdID); ok {
				result.Error.Message = message.(string)
				encoded, encodeErr := effector.EncodeResult(result)
				if encodeErr != nil {
					return 0, encodeErr
				}
				entry, getErr := p.effector.effects.Get(ctx, "done."+result.CmdID)
				if getErr == nil {
					if _, updateErr := p.effector.effects.Update(ctx, "done."+result.CmdID, encoded, entry.Revision); updateErr == nil {
						data = encoded
					}
				}
				sequence, publishErr := p.base.Publish(ctx, subject, msgID, data)
				if publishErr == nil {
					p.effector.failureMessages.Delete(result.CmdID)
				}
				return sequence, publishErr
			}
		}
	}
	return p.base.Publish(ctx, subject, msgID, data)
}

func (e *Effector) rememberFailure(cmdID string, failure *effector.Error) *effector.Error {
	if failure != nil && failure.Message != "" && failure.Message != failure.Code {
		e.failureMessages.Store(cmdID, failure.Message)
	}
	return failure
}
