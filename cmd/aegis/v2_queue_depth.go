package main

import (
	"context"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/natsx"
)

// queueDepthMaxAge is the RLM-9 age bound of a queued_ahead observation: a
// consumer read older than this is read again, and the limiter drops a value
// older than this from a waiting signal.
const queueDepthMaxAge = 5 * time.Second

// consumerCounter reads consumer info of the role's own durables
// (natsx.Conn.ConsumerCounts, OBS-12).
type consumerCounter interface {
	ConsumerCounts(ctx context.Context, stream string, names []string) ([]natsx.ConsumerCount, error)
}

// queueDepthReader answers queued_ahead for the waiting signals of one
// effector target (RLM-9). The value is NumAckPending of the operation's own
// durable eff-<target>-<op> minus the waiting command itself when it is a
// delivery of that durable (never below 0): the commands of the same operation
// delivered and not yet finished besides the one that waits. A command of the
// recheck path (EFC-19) comes from eff-<target>-recheck and is not counted in
// the operation's durable, so nothing is subtracted for it. A read is reused
// for at most 5 s; a failed read or an absent durable gives null (owner's
// answer E-70 to F-1043, amendment P-143).
type queueDepthReader struct {
	counts consumerCounter
	stream string
	target string
	now    func() time.Time

	mu    sync.Mutex
	cache map[string]queueDepthRead
}

type queueDepthRead struct {
	pending int
	at      time.Time
}

func newQueueDepthReader(counts consumerCounter, stream, target string) *queueDepthReader {
	return &queueDepthReader{counts: counts, stream: stream, target: target, now: time.Now, cache: make(map[string]queueDepthRead)}
}

// Ahead returns queued_ahead of op and the time of the consumer read it comes
// from; ok is false when the depth is unknown. inConsumer tells whether the
// waiting command is a delivery of the operation's own durable (false on the
// recheck path).
func (r *queueDepthReader) Ahead(ctx context.Context, op string, inConsumer bool) (int, time.Time, bool) {
	if r == nil || r.counts == nil {
		return 0, time.Time{}, false
	}
	durable := effector.OperationConsumerSpec(r.target, op, effector.OperationManifest{}).Name
	now := r.now()
	r.mu.Lock()
	cached, found := r.cache[durable]
	r.mu.Unlock()
	if found && now.Sub(cached.at) >= 0 && now.Sub(cached.at) < queueDepthMaxAge {
		return aheadOf(cached.pending, inConsumer), cached.at, true
	}
	counts, err := r.counts.ConsumerCounts(ctx, r.stream, []string{durable})
	if err != nil {
		return 0, time.Time{}, false
	}
	for _, count := range counts {
		if count.Consumer != durable {
			continue
		}
		read := queueDepthRead{pending: int(count.AckPending), at: r.now()}
		r.mu.Lock()
		r.cache[durable] = read
		r.mu.Unlock()
		return aheadOf(read.pending, inConsumer), read.at, true
	}
	return 0, time.Time{}, false
}

// aheadOf is queued_ahead from the consumer's NumAckPending: the waiting
// command is subtracted only when it is itself counted there.
func aheadOf(pending int, inConsumer bool) int {
	if inConsumer {
		pending--
	}
	return max(pending, 0)
}
