package effectrt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/nats-io/nats.go/jetstream"
)

// ProcessConsumerConfig derives the complete v2 durable configuration.
func ProcessConsumerConfig(def *Definition, maxInFlight int) jetstream.ConsumerConfig {
	if maxInFlight == 0 {
		maxInFlight = 32
	}
	filters := []string{}
	seen := map[string]bool{}
	add := func(subject string) {
		if subject != "" && !seen[subject] {
			seen[subject] = true
			filters = append(filters, subject)
		}
	}
	if def.Callable {
		add("aegis.cmd.proc." + def.Name)
	}
	for _, trigger := range append(append([]Trigger{}, def.Start...), def.Signals...) {
		add(trigger.Subject)
	}
	add("aegis.res." + def.Name)
	add("aegis.wait." + def.Name)
	add("aegis.timer." + def.Name)
	add("aegis.sig." + def.Name)
	slices.Sort(filters)
	return jetstream.ConsumerConfig{
		Durable: "proc-" + def.Name, FilterSubjects: filters,
		AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second,
		MaxDeliver: 20, MaxAckPending: maxInFlight, DeliverPolicy: jetstream.DeliverNewPolicy,
	}
}

// CheckNATSVersion enforces the process runtime's 2.10 floor before consumers.
func CheckNATSVersion(version string) error {
	parts := strings.Split(strings.TrimPrefix(version, "v"), ".")
	if len(parts) < 2 {
		return fmt.Errorf("effectrt: invalid NATS server version %q", version)
	}
	major, err1 := strconv.Atoi(parts[0])
	minor, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil || major < 2 || (major == 2 && minor < 10) {
		return fmt.Errorf("effectrt: NATS server version %s is older than required 2.10", version)
	}
	return nil
}

// ConsumerManager is the subset of JetStream used for idempotent shared
// consumer creation. It is satisfied by jetstream.JetStream and jetstream.Stream.
type ConsumerManager interface {
	CreateConsumer(context.Context, string, jetstream.ConsumerConfig) (jetstream.Consumer, error)
	Consumer(context.Context, string, string) (jetstream.Consumer, error)
	UpdateConsumer(context.Context, string, jetstream.ConsumerConfig) (jetstream.Consumer, error)
}

// EnsureProcessConsumer creates one durable shared by every host. A settings
// mismatch is changed only when this host owns the registered definition rev.
func EnsureProcessConsumer(ctx context.Context, manager ConsumerManager, stream string, def *Definition, maxInFlight int, registeredDefRev string, logger *slog.Logger) (jetstream.Consumer, error) {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	want := ProcessConsumerConfig(def, maxInFlight)
	consumer, err := manager.Consumer(ctx, stream, want.Durable)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		consumer, err = manager.CreateConsumer(ctx, stream, want)
		if errors.Is(err, jetstream.ErrConsumerExists) {
			consumer, err = manager.Consumer(ctx, stream, want.Durable)
		}
	}
	if err != nil {
		return nil, err
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		return nil, err
	}
	if consumerConfigEqual(info.Config, want) {
		return consumer, nil
	}
	logger.Warn("consumer settings differ", "type", def.Name, "consumer", want.Durable)
	if registeredDefRev != "" && registeredDefRev == def.DefinitionRev {
		want.DeliverPolicy, want.OptStartSeq = info.Config.DeliverPolicy, info.Config.OptStartSeq
		return manager.UpdateConsumer(ctx, stream, want)
	}
	// The existing shared durable remains authoritative during a mixed rollout.
	return consumer, nil
}

// consumerConfigEqual compares the settings a host owns. The deliver policy
// and start sequence are not among them: a host SHALL NOT change them on an
// existing process consumer (MIG-6 as amended by P-44, owner answer E-35,
// F-321), so a takeover consumer created at F + 1 by aegis migrate takeover
// is not "different".
func consumerConfigEqual(a, b jetstream.ConsumerConfig) bool {
	af := append([]string(nil), a.FilterSubjects...)
	bf := append([]string(nil), b.FilterSubjects...)
	slices.Sort(af)
	slices.Sort(bf)
	return a.Durable == b.Durable && slices.Equal(af, bf) && a.AckPolicy == b.AckPolicy &&
		a.AckWait == b.AckWait && a.MaxDeliver == b.MaxDeliver && a.MaxAckPending == b.MaxAckPending
}

// ProcessConsumerOptions labels the metrics of one process consumer (OBS-10,
// OBS-12): Name is its durable name (default proc-<type>) and MaxInFlight its
// configured max_in_flight, exported as aegis_in_flight_limit when positive.
type ProcessConsumerOptions struct {
	Name        string
	MaxInFlight int
	// CanFetch, when set, gates every fetch round (REG-5): while it returns
	// false the consumer fetches nothing and retries; a successful heartbeat
	// resumes delivery.
	CanFetch func() bool
	// Subject, when set, restores the subject a definition declares from the
	// wire subject of the delivery (HST-9: the shadow prefix exists only on
	// the wire). An error rejects the delivery as a handler failure.
	Subject func(string) (string, error)
	// Track, when set, is called when a fetched delivery starts and the
	// returned function when its settlement ends, so a host can wait for its
	// in-flight deliveries during the drain (HST-6).
	Track func() func()
}

// RunNamedProcessConsumer fetches only up to this instance's concurrency; the
// consumer-wide MaxAckPending remains the cross-host bound. The host's
// EffectConsumerDriver runs it with the durable name and max_in_flight of the
// derived consumer spec; without options its metrics use the canonical name
// proc-<type> and export no in-flight limit.
func RunNamedProcessConsumer(ctx context.Context, consumer jetstream.Consumer, engine *Engine, concurrency int, options ProcessConsumerOptions) error {
	if concurrency <= 0 {
		concurrency = 1
	}
	name := options.Name
	if name == "" {
		name = "proc-" + engine.def.Name
	}
	if options.MaxInFlight > 0 {
		engine.metrics.InFlightLimit(engine.def.Name, options.MaxInFlight)
	}
	for {
		if err := engine.halts.BeforeFetch(ctx, engine.def.Name); err != nil {
			return err
		}
		if options.CanFetch != nil && !options.CanFetch() {
			// REG-5: an instance that cannot heartbeat stops fetching new
			// deliveries until a heartbeat succeeds.
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case <-time.After(250 * time.Millisecond):
			}
			continue
		}
		batch, err := consumer.Fetch(concurrency, jetstream.FetchMaxWait(time.Second))
		if err != nil {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			return err
		}
		var wg sync.WaitGroup
		for msg := range batch.Messages() {
			wg.Add(1)
			untrack := func() {}
			if options.Track != nil {
				untrack = options.Track()
			}
			go func() {
				defer wg.Done()
				defer untrack()
				// HST-6 as amended by P-117: a stop ends the fetching (ctx);
				// the handler of a fetched delivery runs on the attached work
				// context, which the host cancels only when host.drain ends.
				workCtx, cancel := bus.HandlerContext(ctx)
				defer cancel()
				settleProcessMessage(workCtx, engine, name, msg, options.Subject)
			}()
		}
		wg.Wait()
		if err := batch.Error(); err != nil && !errors.Is(err, jetstream.ErrNoMessages) && ctx.Err() == nil {
			// IF-22 (F-1136): a deleted consumer or stream ends this loop
			// with a terminal error once the fetched deliveries settled, so
			// the host reports `host: consumer <name> ended` and stops. A
			// pull outstanding at the deletion ends with "409 Consumer
			// Deleted"; without one, every later pull is answered "503 No
			// Responders", so the consumer's absence is confirmed first
			// (F-1129).
			if err = natsx.ConfirmConsumerGone(ctx, consumer, err); natsx.ConsumerGone(err) {
				return err
			}
			engine.logger.Debug("process fetch ended", "type", engine.def.Name, "reason", err.Error())
			// P-151 (owner answer E-72 (a) to blocker F-1141, D-231): a
			// transient pull failure is retried after 100 ms, as the core
			// and effector loops do, so the loop does not spin while
			// JetStream does not answer.
			select {
			case <-ctx.Done():
				return context.Cause(ctx)
			case <-time.After(processPullRetry):
			}
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
	}
}

func settleProcessMessage(ctx context.Context, engine *Engine, consumer string, msg jetstream.Msg, subject func(string) (string, error)) {
	metadata, err := msg.Metadata()
	if err != nil {
		// P-153 (owner answer E-72 (a') to blocker F-1146, D-233): the
		// delivery is logged and its termination is tried instead of a Nak.
		// It has no JetStream acknowledgement subject, so the Term may not
		// reach the server; the delivery may then come back after AckWait,
		// up to MaxDeliver (20), and is logged on every delivery.
		if msg.Term() == nil {
			engine.metrics.Consumed(consumer, "term")
		}
		engine.logger.Error("consumer message without metadata", "consumer", consumer, "subject", msg.Subject())
		return
	}
	engine.metrics.QueueWait(consumer, metadata.NumDelivered, metadata.Timestamp, time.Now())
	engine.metrics.InFlight(engine.def.Name, int(engine.inFlight.Add(1)))
	defer func() { engine.metrics.InFlight(engine.def.Name, int(engine.inFlight.Add(-1))) }()
	settle := func(outcome string, err error) {
		if err != nil {
			return
		}
		engine.metrics.Consumed(consumer, outcome)
		if outcome == "ack" || outcome == "term" {
			engine.metrics.HookAge(engine.def.Name, msg.Headers().Get(hookAtHeader), time.Now())
		}
	}
	headers := map[string]string{}
	for key, values := range msg.Headers() {
		if len(values) != 0 {
			headers[key] = values[0]
		}
	}
	wireSubject := msg.Subject()
	deliverySubject := wireSubject
	if subject != nil {
		deliverySubject, err = subject(wireSubject)
		if err != nil {
			engine.logger.Error("process delivery subject rejected", "type", engine.def.Name, "subject", wireSubject, "reason", err.Error())
			settle("nak", msg.Nak())
			return
		}
	}
	delivery := Delivery{Type: engine.def.Name, Subject: deliverySubject, Data: msg.Data(),
		MsgID: msg.Headers().Get("Nats-Msg-Id"), Seq: metadata.Sequence.Stream,
		StreamTime: metadata.Timestamp, NumDelivered: int(metadata.NumDelivered), Headers: headers}
	heartbeatCtx, stopHeartbeat := context.WithCancel(ctx)
	defer stopHeartbeat()
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-heartbeatCtx.Done():
				return
			case <-ticker.C:
				settle("in_progress", msg.InProgress())
			}
		}
	}()
	err = engine.Handle(heartbeatCtx, delivery)
	if err == nil {
		ackErr := msg.Ack()
		if ackErr != nil {
			engine.logger.Error("process acknowledgement failed", "type", engine.def.Name, "reason", ackErr.Error())
		}
		settle("ack", ackErr)
		return
	}
	if ctx.Err() != nil {
		// HST-6 as amended by P-117: a handler still running when host.drain
		// ends is cancelled; its delivery is left for redelivery after AckWait
		// and is not logged as a handler failure (IF-24), as for a procedure
		// consumer.
		return
	}
	if metadata.NumDelivered >= 20 {
		var eventPayload any = json.RawMessage(msg.Data())
		if !json.Valid(msg.Data()) {
			eventPayload = string(msg.Data())
		}
		payload, _ := json.Marshal(map[string]any{"event": eventPayload, "subject": msg.Subject(), "reason": "exhausted"})
		if err := engine.publisher.Publish(ctx, Publication{Subject: "aegis.dlq.proc." + engine.def.Name,
			MsgID: fmt.Sprintf("dlq:seq:%d", metadata.Sequence.Stream), Data: payload}); err != nil {
			engine.logger.Error("process dead letter failed", "type", engine.def.Name, "reason", "publish_failed", "seq", metadata.Sequence.Stream)
			settle("nak", msg.Nak())
			return
		}
		settle("term", msg.Term())
		// IF-12: the same abandonment record as a procedure consumer.
		engine.logger.Error("message abandoned", "consumer", consumer, "seq", metadata.Sequence.Stream, "delivery", metadata.NumDelivered, "error", err.Error())
		return
	}
	var retry *CASRetryError
	if errors.As(err, &retry) {
		settle("nak", msg.NakWithDelay(retry.Delay))
		return
	}
	if errors.Is(err, ErrHalted) {
		settle("nak", msg.NakWithDelay(time.Second))
		return
	}
	// IF-11: any other failure before MaxDeliver is logged and the delivery is
	// left unsettled, so the server redelivers it after AckWait; it still counts
	// as a negative settlement, as for a procedure consumer.
	engine.logger.Warn("handler failed, message will be redelivered", "consumer", consumer, "seq", metadata.Sequence.Stream, "delivery", metadata.NumDelivered, "error", err.Error())
	settle("nak", nil)
}

// hookAtHeader carries the hook acceptance time in Unix milliseconds (OBS-9).
const hookAtHeader = "Aegis-Hook-At"

// hookSourceHeader carries the source of the accepted hook (OBS-9, D-24).
const hookSourceHeader = "Aegis-Hook-Source"

// processPullRetry is the pause after a transient pull failure of a process
// consumer (P-151, owner answer E-72 (a) to blocker F-1141, D-231).
const processPullRetry = 100 * time.Millisecond
