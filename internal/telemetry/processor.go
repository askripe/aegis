package telemetry

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// asyncProcessor makes OnEnd nonblocking and bounded. Export runs on one worker
// with no retry loop; queue and export failures are counted as dropped spans.
type asyncProcessor struct {
	exporter   sdktrace.SpanExporter
	queue      chan sdktrace.ReadOnlySpan
	timeout    time.Duration
	kind       string
	drops      DropCounter
	workerDone chan struct{}
	flushSeq   atomic.Uint64

	mu     sync.RWMutex
	closed bool
	ended  atomic.Uint64
	done   atomic.Uint64
}

// batchPollInterval is how often a waiting batch rechecks its deadline and a
// pending ForceFlush; the OTel SDK batch delay itself is DefaultBatchDelay.
const batchPollInterval = 5 * time.Millisecond

func newAsyncProcessor(exporter sdktrace.SpanExporter, size int, timeout time.Duration, kind string, drops DropCounter) *asyncProcessor {
	p := &asyncProcessor{
		exporter: exporter, queue: make(chan sdktrace.ReadOnlySpan, size), timeout: timeout,
		kind: kind, drops: drops, workerDone: make(chan struct{}),
	}
	go p.run()
	return p
}

func (p *asyncProcessor) OnStart(context.Context, sdktrace.ReadWriteSpan) {}

func (p *asyncProcessor) OnEnd(span sdktrace.ReadOnlySpan) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.closed {
		return
	}
	select {
	case p.queue <- span:
		p.ended.Add(1)
	default:
		p.dropped(1)
		p.done.Add(1)
	}
}

func (p *asyncProcessor) run() {
	defer close(p.workerDone)
	for {
		// E-24 / F-15 (amendment P-20): a batch waits up to the 5 s OTel SDK
		// batch delay for more spans and never exceeds the 512-span batch
		// limit. ForceFlush keeps flushSeq moving until its spans are
		// exported; the worker drains the queue at once when it sees the
		// counter change, which closes the wake race without a channel.
		batch := []sdktrace.ReadOnlySpan{}
		batchFlushSeq := p.flushSeq.Load()
		deadline := time.NewTimer(DefaultBatchDelay)
		draining := false
	collect:
		for len(batch) < DefaultBatchSize {
			if draining {
				select {
				case next, ok := <-p.queue:
					if !ok {
						deadline.Stop()
						p.export(batch)
						return
					}
					batch = append(batch, next)
				default:
					break collect
				}
				continue
			}
			select {
			case span, ok := <-p.queue:
				if !ok {
					deadline.Stop()
					p.export(batch)
					return
				}
				batch = append(batch, span)
			case <-deadline.C:
				break collect
			case <-time.After(batchPollInterval):
				if p.flushSeq.Load() != batchFlushSeq {
					draining = true
				}
			}
		}
		deadline.Stop()
		if len(batch) != 0 {
			p.export(batch)
		}
	}
}

func (p *asyncProcessor) export(batch []sdktrace.ReadOnlySpan) {
	if len(batch) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), p.timeout)
	err := p.exporter.ExportSpans(ctx, batch)
	cancel()
	if err != nil {
		p.dropped(len(batch))
	}
	p.done.Add(uint64(len(batch)))
}

func (p *asyncProcessor) dropped(count int) {
	if p.drops != nil {
		p.drops.RecordDroppedSpans(p.kind, count)
	}
}

// Shutdown stops accepting spans, closes the queue and waits for the worker or
// ctx. The exporter is shut down only after its worker has exited.
func (p *asyncProcessor) Shutdown(ctx context.Context) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	close(p.queue)
	p.mu.Unlock()
	select {
	case <-p.workerDone:
		return p.exporter.Shutdown(ctx)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ForceFlush waits until every span ended before the call has either exported
// or been counted as dropped. It honors ctx without performing exporter retries.
func (p *asyncProcessor) ForceFlush(ctx context.Context) error {
	target := p.ended.Load()
	// A flush request ends the batch delay at once, like the OTel SDK's
	// BatchSpanProcessor: ForceFlush exports the queued spans without waiting
	// out the 5 s batch delay of E-24 / F-15. The counter moves on every tick
	// so a worker that captured it just before a bump still sees the change.
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	p.flushSeq.Add(1)
	for {
		if p.done.Load() >= target {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			p.flushSeq.Add(1)
		}
	}
}
