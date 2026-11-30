package natsx

import (
	"context"
	"errors"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// ConfirmConsumerGone turns a pull answered "503 No Responders" into the
// consumer's terminal error when the consumer no longer exists (F-1129): a
// consumer deleted while no pull request was outstanding sends no "409
// Consumer Deleted", and every later pull is answered by no responder. Any
// other error, or a consumer that still exists, is returned unchanged. The
// read is bounded by the JetStream client's default API timeout, since a fetch
// loop context carries no deadline. The core-target loop, the effector
// consume loop and the host's process consumers share this rule (IF-22,
// F-1135, F-1136).
func ConfirmConsumerGone(ctx context.Context, consumer jetstream.Consumer, err error) error {
	if !errors.Is(err, nats.ErrNoResponders) {
		return err
	}
	if _, infoErr := consumer.Info(ctx); errors.Is(infoErr, jetstream.ErrConsumerNotFound) || errors.Is(infoErr, jetstream.ErrStreamNotFound) {
		return infoErr
	}
	return err
}

// ConsumerGone reports whether a pull error means that the consumer or its
// stream no longer exists, which ends a fetch loop with a terminal error
// (IF-22) instead of a retried transient failure.
func ConsumerGone(err error) bool {
	return errors.Is(err, jetstream.ErrConsumerDeleted) || errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrStreamNotFound)
}
