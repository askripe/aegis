package natsx

import (
	"context"
	"fmt"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/scheduler"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// JetStream returns the same JetStream manager used by the connection's stores
// and consumers. It never creates another NATS connection or manager.
func (c *Conn) JetStream() jetstream.JetStream { return c.js }

type bridgeBackend struct{ conn *Conn }

func (b bridgeBackend) LoadCommand(ctx context.Context, stream string, sequence uint64) (scheduler.LoadedCommand, error) {
	streamHandle, err := b.conn.js.Stream(ctx, stream)
	if err != nil {
		return scheduler.LoadedCommand{}, fmt.Errorf("natsx: open stream %s: %w", stream, err)
	}
	message, err := streamHandle.GetMsg(ctx, sequence)
	if err != nil {
		return scheduler.LoadedCommand{}, fmt.Errorf("natsx: load stream message %d: %w", sequence, err)
	}
	headers := make(map[string]string, len(message.Header))
	for key, values := range message.Header {
		if len(values) > 0 {
			headers[key] = values[0]
		}
	}
	return scheduler.LoadedCommand{
		Subject: message.Subject, Data: append([]byte(nil), message.Data...), Headers: headers,
		Trace: bus.TraceContext{Traceparent: message.Header.Get("traceparent"), Tracestate: message.Header.Get("tracestate")},
	}, nil
}

func (b bridgeBackend) AckWait(ctx context.Context, stream, consumerName string) (time.Duration, error) {
	consumer, err := b.conn.js.Consumer(ctx, stream, consumerName)
	if err != nil {
		return 0, fmt.Errorf("natsx: consumer %s: %w", consumerName, err)
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		return 0, fmt.Errorf("natsx: consumer %s info: %w", consumerName, err)
	}
	return info.Config.AckWait, nil
}

// BridgeBackend exposes direct stream loads and live consumer metadata used by
// the advisory bridge.
func (c *Conn) BridgeBackend() scheduler.BridgeBackend { return bridgeBackend{conn: c} }

type advisorySource struct{ conn *Conn }

func (s advisorySource) Subscribe(ctx context.Context, subject string, handler func(context.Context, []byte) error) error {
	errCh := make(chan error, 1)
	sub, err := s.conn.nc.Subscribe(subject, func(message *nats.Msg) {
		if err := handler(ctx, message.Data); err != nil {
			select {
			case errCh <- err:
			default:
			}
		}
	})
	if err != nil {
		return fmt.Errorf("natsx: advisory subscribe: %w", err)
	}
	select {
	case err := <-errCh:
		_ = sub.Drain()
		return err
	case <-ctx.Done():
		if err := sub.Drain(); err != nil {
			return fmt.Errorf("natsx: advisory drain: %w", err)
		}
		return nil
	}
}

// AdvisorySource exposes core NATS subscriptions for max-delivery advisories.
func (c *Conn) AdvisorySource() scheduler.AdvisorySource { return advisorySource{conn: c} }
