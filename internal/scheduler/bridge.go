package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/store"
)

// Advisory is the JetStream max-delivery advisory payload.
type Advisory struct {
	Stream     string `json:"stream"`
	Consumer   string `json:"consumer"`
	StreamSeq  uint64 `json:"stream_seq"`
	Deliveries int    `json:"deliveries"`
}

// AdvisorySubject is the core NATS subscription subject for one stream.
func AdvisorySubject(stream string) string {
	return "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES." + stream + ".*"
}

// LoadedCommand is an unchanged stream command and its persisted trace context.
type LoadedCommand struct {
	Subject string
	Data    []byte
	Headers map[string]string
	Trace   bus.TraceContext
}

// BridgeBackend provides direct stream loads and live consumer information.
// The NATS adapter owns the wire implementation; the bridge contains no nats.go
// dependency and never writes process state.
type BridgeBackend interface {
	LoadCommand(ctx context.Context, stream string, sequence uint64) (LoadedCommand, error)
	AckWait(ctx context.Context, stream, consumer string) (time.Duration, error)
}

// AdvisorySource subscribes to core NATS advisories (not JetStream domain events).
type AdvisorySource interface {
	Subscribe(ctx context.Context, subject string, handler func(context.Context, []byte) error) error
}

// BridgeConfig contains the host-owned exhausted-delivery bridge dependencies.
type BridgeConfig struct {
	Effects   store.Store
	Publisher Publisher
	Backend   BridgeBackend
	Source    AdvisorySource
	Stream    string
	Logger    *slog.Logger
	Now       func() time.Time
	Wait      func(context.Context, time.Duration) error // deterministic AckWait grace in tests
}

// Bridge hands sent writes back at most twice before creating an exhausted done
// record. Create-only done and bridge records resolve multi-host races.
type Bridge struct {
	effects   store.Store
	publisher Publisher
	backend   BridgeBackend
	source    AdvisorySource
	stream    string
	log       *slog.Logger
	now       func() time.Time
	wait      func(context.Context, time.Duration) error
}

// NewBridge constructs a bridge for a module host, never ingress or an effector.
func NewBridge(cfg BridgeConfig) (*Bridge, error) {
	if cfg.Effects == nil || cfg.Publisher == nil || cfg.Backend == nil {
		return nil, errors.New("scheduler: bridge effects, publisher, and backend are required")
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Wait == nil {
		cfg.Wait = waitContext
	}
	return &Bridge{effects: cfg.Effects, publisher: cfg.Publisher, backend: cfg.Backend, source: cfg.Source,
		stream: cfg.Stream, log: cfg.Logger, now: cfg.Now, wait: cfg.Wait}, nil
}

func waitContext(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return nil
	}
}

// Run subscribes this host to every max-delivery advisory for the configured stream.
func (b *Bridge) Run(ctx context.Context) error {
	if b.source == nil || b.stream == "" {
		return errors.New("scheduler: bridge source and stream are required")
	}
	return b.source.Subscribe(ctx, AdvisorySubject(b.stream), b.HandleData)
}

// HandleData decodes and handles one advisory payload.
func (b *Bridge) HandleData(ctx context.Context, data []byte) error {
	var advisory Advisory
	if err := json.Unmarshal(data, &advisory); err != nil {
		return fmt.Errorf("scheduler: decode max-delivery advisory: %w", err)
	}
	return b.Handle(ctx, advisory)
}

// Command contains the fields needed to construct the EFC-3 exhausted result.
// Data is the original unchanged command bytes, not a re-marshaled envelope.
type Command struct {
	V         int               `json:"v"`
	Kind      string            `json:"kind"`
	CmdID     string            `json:"cmd_id"`
	EffectKey string            `json:"effect_key"`
	Corr      string            `json:"corr"`
	Target    string            `json:"target"`
	Op        string            `json:"op"`
	Caller    json.RawMessage   `json:"caller"`
	ReplyTo   string            `json:"reply_to"`
	Subject   string            `json:"-"`
	Data      []byte            `json:"-"`
	Headers   map[string]string `json:"-"`
	Trace     bus.TraceContext  `json:"-"`
	msgID     string
}

// Result is the complete EFC-3 result envelope stored at done.<cmd_id>.
type Result struct {
	V          int             `json:"v"`
	Kind       string          `json:"kind"`
	CmdID      string          `json:"cmd_id"`
	EffectKey  string          `json:"effect_key"`
	Corr       string          `json:"corr"`
	Target     string          `json:"target"`
	Op         string          `json:"op"`
	Caller     json.RawMessage `json:"caller"`
	Status     string          `json:"status"`
	Output     any             `json:"output"`
	Error      *ResultError    `json:"error"`
	Attempts   int             `json:"attempts"`
	FinishedAt string          `json:"finished_at"`
}

// ResultError is the non-null terminal error of an exhausted result.
type ResultError struct {
	Class   string `json:"class"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Handle processes one advisory. Non-effector consumers are only logged.
func (b *Bridge) Handle(ctx context.Context, advisory Advisory) error {
	if !strings.HasPrefix(advisory.Consumer, "eff-") {
		b.log.Info("advisory ignored", "consumer", advisory.Consumer, "stream", advisory.Stream)
		return nil
	}
	if advisory.Stream == "" || advisory.StreamSeq == 0 {
		return errors.New("scheduler: advisory lacks stream or stream sequence")
	}
	loaded, err := b.backend.LoadCommand(ctx, advisory.Stream, advisory.StreamSeq)
	if err != nil {
		return fmt.Errorf("scheduler: load exhausted command at %s/%d: %w", advisory.Stream, advisory.StreamSeq, err)
	}
	command, err := decodeCommand(loaded)
	if err != nil {
		return err
	}
	ackWait, err := b.backend.AckWait(ctx, advisory.Stream, advisory.Consumer)
	if err != nil {
		return fmt.Errorf("scheduler: read consumer %s AckWait: %w", advisory.Consumer, err)
	}
	if ackWait <= 0 {
		return fmt.Errorf("scheduler: consumer %s has non-positive AckWait", advisory.Consumer)
	}
	if err := b.wait(ctx, ackWait); err != nil {
		return fmt.Errorf("scheduler: wait exhausted-delivery grace: %w", err)
	}
	done, err := b.effects.Get(ctx, "done."+command.CmdID)
	if err == nil {
		var result Result
		if decodeErr := json.Unmarshal(done.Value, &result); decodeErr != nil {
			return fmt.Errorf("scheduler: decode existing done.%s: %w", command.CmdID, decodeErr)
		}
		if result.Status != "exhausted" {
			return nil
		}
		return b.publishOutcome(ctx, command, done.Value, result)
	}
	if !errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("scheduler: re-read done.%s: %w", command.CmdID, err)
	}
	_, sentErr := b.effects.Get(ctx, "sent."+command.CmdID)
	sent := sentErr == nil
	if sentErr != nil && !errors.Is(sentErr, store.ErrNotFound) {
		return fmt.Errorf("scheduler: read sent.%s: %w", command.CmdID, sentErr)
	}
	if sent {
		handed, err := b.handBack(ctx, command)
		if err != nil {
			return err
		}
		if handed {
			return nil
		}
	}
	return b.finish(ctx, command, advisory.Deliveries, sent)
}

func decodeCommand(loaded LoadedCommand) (Command, error) {
	var command Command
	if err := json.Unmarshal(loaded.Data, &command); err != nil {
		return Command{}, fmt.Errorf("scheduler: decode exhausted command: %w", err)
	}
	if command.V != 1 || command.Kind != "command" || command.CmdID == "" || command.ReplyTo == "" || command.Target == "" || command.Op == "" || len(command.Caller) == 0 || loaded.Subject == "" {
		return Command{}, errors.New("scheduler: exhausted command lacks required identity, subject, or reply fields")
	}
	command.Data = bytes.Clone(loaded.Data)
	command.Subject = loaded.Subject
	for name, value := range loaded.Headers {
		if strings.EqualFold(name, "Nats-Msg-Id") {
			command.msgID = value
			break
		}
	}
	command.Headers = deferredHeaders(loaded.Headers)
	command.Trace = deferredTrace(loaded.Headers, loaded.Trace)
	return command, nil
}

// handBackStage tells what the bridge does with the exhausted message whose
// id is msgID: 0 finish the command as exhausted, 1 or 2 publish that
// hand-back generation, -1 the id belongs to neither this command nor its
// hand-backs.
func handBackStage(msgID, cmdID string) int {
	baseID := "cmd:" + cmdID
	switch msgID {
	case baseID:
		return 1
	case baseID + ":b1":
		return 2
	case baseID + ":b2":
		return 0
	}
	if groupWriteID(msgID) {
		// A write item of a group operation is first published under its own
		// id (EFR-28; EFC-1 as amended by P-49) and is handed back like a command.
		return 1
	}
	return -1
}

// groupWriteID reports whether id has the form grp:<op>:w<n> of a group
// operation's write item.
func groupWriteID(id string) bool {
	if !strings.HasPrefix(id, "grp:") {
		return false
	}
	cut := strings.LastIndex(id, ":w")
	if cut <= len("grp:") || cut+len(":w") == len(id) {
		return false
	}
	for _, digit := range id[cut+len(":w"):] {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	return true
}

// handBack returns true when this advisory is resolved by a hand-back, including
// when another host wins the create race. The exhausted message's own ID selects
// the next hand-back, so duplicate advisories cannot advance the command.
func (b *Bridge) handBack(ctx context.Context, command Command) (bool, error) {
	n := handBackStage(command.msgID, command.CmdID)
	switch n {
	case 0:
		return false, nil
	case -1:
		return false, fmt.Errorf("scheduler: exhausted command %s has invalid Nats-Msg-Id %q", command.CmdID, command.msgID)
	}

	key := fmt.Sprintf("bridge.%s.%d", command.CmdID, n)
	_, err := b.effects.Get(ctx, key)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, store.ErrNotFound) {
		return false, fmt.Errorf("scheduler: read %s: %w", key, err)
	}
	msgID := fmt.Sprintf("cmd:%s:b%d", command.CmdID, n)
	_, err = b.publisher.PublishMessage(ctx, bus.Publication{Subject: command.Subject,
		MsgID: msgID, Data: command.Data, Headers: deferredHeaders(command.Headers), Trace: command.Trace})
	if err != nil {
		return false, fmt.Errorf("scheduler: hand back command %s: %w", command.CmdID, err)
	}
	// The create-only marker records an acknowledged hand-back. If the host
	// crashes before this create, the next advisory safely repeats the same ID.
	marker, _ := json.Marshal(map[string]any{"v": 1, "cmd_id": command.CmdID, "n": n})
	if _, err := b.effects.Create(ctx, key, marker); err != nil {
		if errors.Is(err, store.ErrExists) {
			return true, nil
		}
		return false, fmt.Errorf("scheduler: create %s: %w", key, err)
	}
	b.log.Info("command handed back", "cmd_id", command.CmdID, "msg_id", msgID)
	return true, nil
}

func (b *Bridge) finish(ctx context.Context, command Command, attempts int, sent bool) error {
	code := "no_outcome"
	if sent {
		code = "write_sent"
	}
	caller := command.Caller
	if len(caller) == 0 {
		caller = json.RawMessage("null")
	}
	result := Result{V: 1, Kind: "result", CmdID: command.CmdID, EffectKey: command.EffectKey, Corr: command.Corr,
		Target: command.Target, Op: command.Op, Caller: caller, Status: "exhausted", Output: nil,
		Error:    &ResultError{Class: "exhausted", Code: code, Message: "maximum deliveries exhausted without an outcome"},
		Attempts: attempts, FinishedAt: b.now().UTC().Format("2006-01-02T15:04:05.000Z")}
	value, err := json.Marshal(result)
	if err != nil {
		return err
	}
	if _, err := b.effects.Create(ctx, "done."+command.CmdID, value); err != nil {
		if !errors.Is(err, store.ErrExists) {
			return fmt.Errorf("scheduler: create done.%s: %w", command.CmdID, err)
		}
		stored, getErr := b.effects.Get(ctx, "done."+command.CmdID)
		if getErr != nil {
			return fmt.Errorf("scheduler: read authoritative done.%s: %w", command.CmdID, getErr)
		}
		value = stored.Value
	}
	var authoritative Result
	if err := json.Unmarshal(value, &authoritative); err != nil {
		return fmt.Errorf("scheduler: decode authoritative done.%s: %w", command.CmdID, err)
	}
	return b.publishOutcome(ctx, command, value, authoritative)
}

func (b *Bridge) publishOutcome(ctx context.Context, command Command, value []byte, result Result) error {
	if result.CmdID != command.CmdID || result.Status == "exhausted" && result.Error == nil {
		return fmt.Errorf("scheduler: done.%s is not a complete authoritative result", command.CmdID)
	}
	if _, err := b.publisher.PublishMessage(ctx, bus.Publication{Subject: command.ReplyTo, MsgID: "res:" + command.CmdID,
		Data: value, Headers: deferredHeaders(command.Headers), Trace: command.Trace}); err != nil {
		return fmt.Errorf("scheduler: publish exhausted result %s: %w", command.CmdID, err)
	}
	if result.Status != "exhausted" {
		return nil
	}
	deadLetter, err := json.Marshal(struct {
		Command json.RawMessage `json:"command"`
		Result  json.RawMessage `json:"result"`
	}{Command: command.Data, Result: value})
	if err != nil {
		return err
	}
	if _, err := b.publisher.PublishMessage(ctx, bus.Publication{Subject: "aegis.dlq." + command.Target + "." + command.Op,
		MsgID: "dlq:" + command.CmdID, Data: deadLetter, Headers: deferredHeaders(command.Headers), Trace: command.Trace}); err != nil {
		return fmt.Errorf("scheduler: publish exhausted dead letter %s: %w", command.CmdID, err)
	}
	b.log.Info("command exhausted", "cmd_id", command.CmdID, "code", result.Error.Code)
	return nil
}
