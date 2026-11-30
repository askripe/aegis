// Package ingest implements the deterministic Alertmanager fan-out stage. It
// uses only the record store and NATS bus interfaces and makes no upstream call.
package ingest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/host"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/telemetry"
	"github.com/oklog/ulid/v2"
)

const (
	AlertPath = "/v1/alertmanager"
	// DefaultNakDelay is the stage's delayed retry interval for transient store
	// or publication failures.
	DefaultNakDelay = time.Second
)

// Options controls stage subjects and shared-consumer concurrency.
type Options struct {
	SubjectPrefix string
	ConsumerName  string
	Concurrency   int
	NakDelay      time.Duration
	Telemetry     *telemetry.Telemetry
}

// Stage turns each stored Alertmanager hook sequence into one immutable record
// and a serial, deterministic sequence of alert events.
type Stage struct {
	records   store.Store
	publisher bus.V2
	log       *slog.Logger
	opts      Options
}

// New constructs a stage over the host's records bucket and v2 bus.
func New(records store.Store, publisher bus.V2, options Options, logger *slog.Logger) (*Stage, error) {
	if records == nil {
		return nil, fmt.Errorf("ingest: nil record store")
	}
	if publisher == nil {
		return nil, fmt.Errorf("ingest: nil bus")
	}
	if logger == nil {
		logger = slog.Default()
	}
	if options.SubjectPrefix == "" {
		options.SubjectPrefix = "aegis."
	}
	if options.SubjectPrefix != "aegis." && options.SubjectPrefix != "aegis.shadow." {
		return nil, fmt.Errorf("ingest: unsupported subject prefix %q", options.SubjectPrefix)
	}
	if options.ConsumerName == "" {
		options.ConsumerName = "stage-ingest"
		if options.SubjectPrefix == "aegis.shadow." {
			options.ConsumerName = "shadow-stage-ingest"
		}
	}
	if options.Concurrency == 0 {
		options.Concurrency = 4
	}
	if options.Concurrency < 1 || options.Concurrency > 32 {
		return nil, fmt.Errorf("ingest: concurrency must be within 1..32")
	}
	if options.NakDelay == 0 {
		options.NakDelay = DefaultNakDelay
	}
	if options.NakDelay < 0 {
		return nil, fmt.Errorf("ingest: negative retry delay")
	}
	return &Stage{records: records, publisher: publisher, log: logger, opts: options}, nil
}

// NotificationSubject is the declared stage input subject. The host maps it to
// aegis.shadow.in.alertmanager.notification in shadow mode (HST-9), the same
// prefix the stage's SubjectPrefix selects for its publications.
const NotificationSubject = "aegis.in.alertmanager.notification"

// stageMaxAckPending bounds the shared durable's outstanding deliveries.
const stageMaxAckPending = 32

// Consumer is the one spec of the shared stage-ingest durable: the host role
// (cmd/aegis) passes it as host.Options.Ingest, and the host creates or joins
// the durable with it. The host keeps the foundation's 30-second default
// AckWait; retries are unlimited and delayed by the stage's NakDelay.
func (s *Stage) Consumer() host.Consumer {
	return host.Consumer{Spec: host.ConsumerSpec{
		Name: s.opts.ConsumerName, Subjects: []string{NotificationSubject},
		Concurrency: s.opts.Concurrency, MaxAckPending: stageMaxAckPending,
		MaxDeliver: -1, NakDelay: s.opts.NakDelay,
	}, Handler: s.Handle}
}

// HookEnvelope is the ingress wire shape consumed by the stage. Body remains
// raw JSON so record persistence does not add, remove, or rename body members.
type HookEnvelope struct {
	Version    int             `json:"v"`
	Kind       string          `json:"kind"`
	Source     string          `json:"source"`
	Type       string          `json:"type"`
	DedupKey   string          `json:"dedup_key"`
	ReceivedAt string          `json:"received_at"`
	Ingress    string          `json:"ingress"`
	Principal  string          `json:"principal"`
	Body       json.RawMessage `json:"body"`
}

// Record is the exact four-member MOD-7 record schema.
type Record struct {
	ID         string          `json:"id"`
	ReceivedAt string          `json:"received_at"`
	Path       string          `json:"path"`
	Body       json.RawMessage `json:"body"`
}

// RecordID derives the timestamp and all eighty entropy bits from the stored
// hook alone, making every host and redelivery compute the same identity.
func RecordID(receivedAt time.Time, dedupKey string, sequence uint64) string {
	digest := sha256.Sum256([]byte(dedupKey + "\n" + strconv.FormatUint(sequence, 10)))
	id := ulid.MustNew(ulid.Timestamp(receivedAt), bytes.NewReader(digest[:10]))
	return id.String()
}

// RecordKey is the immutable records-bucket key for one hook stream sequence.
func RecordKey(receivedAt time.Time, dedupKey string, sequence uint64) string {
	return "record." + RecordID(receivedAt, dedupKey, sequence)
}

// ErrTerminated is the terminal outcome of a dead-lettered delivery (MOD-4
// record collision, MOD-11 oversized record): the delivery MUST be terminally
// acknowledged (AckTerm through the consumer loop's term path, counted as term
// in aegis_messages_consumed_total) and never acknowledged with its message id
// nor redelivered. A redelivery is still safe: the dead letter carries the
// stable id dlq:seq:<n>, so its publication deduplicates. It is the bus-level
// bus.ErrTerminate sentinel, which every consumer loop settles terminally.
var ErrTerminated = bus.ErrTerminate

// Handle processes one delivery. A returned error is retried by the consumer
// loop; a dead-lettered delivery returns ErrTerminated, which the consumer loop
// settles terminally (AckTerm) instead of acknowledging or retrying.
func (s *Stage) Handle(ctx context.Context, message bus.Message) error {
	if message == nil {
		return fmt.Errorf("ingest: nil message")
	}
	spanContext, trace, endSpan := s.startStageTrace(ctx, message)
	defer endSpan()
	ctx = bus.ContextWithTrace(spanContext, trace)
	var hook HookEnvelope
	if err := json.Unmarshal(message.Data(), &hook); err != nil {
		return fmt.Errorf("ingest: decode hook: %w", err)
	}
	receivedAt, err := time.Parse(time.RFC3339, hook.ReceivedAt)
	if err != nil {
		return fmt.Errorf("ingest: invalid received_at: %w", err)
	}
	if hook.Version != 1 || hook.Kind != "hook" || hook.Source != "alertmanager" || hook.Type != "notification" || hook.DedupKey == "" || !json.Valid(hook.Body) {
		return fmt.Errorf("ingest: invalid Alertmanager hook envelope")
	}
	if receivedAt.UnixMilli() < 0 || uint64(receivedAt.UnixMilli()) > ulid.MaxTime() {
		return fmt.Errorf("ingest: received_at is outside the ULID timestamp range")
	}
	key := RecordKey(receivedAt, hook.DedupKey, message.Seq())
	id := key[len("record."):]
	record := Record{ID: id, ReceivedAt: hook.ReceivedAt, Path: AlertPath, Body: hook.Body}
	encoded, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("ingest: encode record: %w", err)
	}
	_, err = s.records.Create(ctx, key, encoded)
	if errors.Is(err, store.ErrTooLarge) {
		s.log.Error("record too large", "record", key, "sequence", message.Seq())
		return s.deadLetter(ctx, message, trace, receivedAt, hook.Source)
	}
	if errors.Is(err, store.ErrExists) {
		entry, getErr := s.records.Get(ctx, key)
		if getErr != nil {
			return fmt.Errorf("ingest: read existing record: %w", getErr)
		}
		equal, compareErr := equalRecord(entry.Value, record)
		if compareErr != nil || !equal {
			s.log.Error("record collision", "record", key, "sequence", message.Seq())
			return s.deadLetter(ctx, message, trace, receivedAt, hook.Source)
		}
	} else if err != nil {
		s.log.Error("record write failed", "record", key, "sequence", message.Seq(), "error_class", "store")
		return fmt.Errorf("ingest: create record: %w", err)
	}

	events, err := alertEvents(hook.Body, key)
	if err != nil {
		return fmt.Errorf("ingest: encode alert events: %w", err)
	}
	for index, payload := range events {
		_, err := s.publisher.PublishMessage(ctx, bus.Publication{
			Subject: s.opts.SubjectPrefix + "alert", MsgID: "alertmanager:" + id + ":" + strconv.Itoa(index),
			Data: payload, Trace: trace, Headers: hookHeaders(receivedAt, hook.Source),
		})
		if err != nil {
			s.log.Error("alert publish failed", "record", key, "alert", index, "error_class", "publish")
			return fmt.Errorf("ingest: publish alert %d: %w", index, err)
		}
	}
	return nil
}

// hookHeaders are the hook-path headers of every message the stage publishes
// for a hook: Aegis-Hook-At (OBS-9) and Aegis-Hook-Source (D-24), both taken
// from the stored hook envelope that ingress wrote together with them.
func hookHeaders(receivedAt time.Time, source string) map[string]string {
	return map[string]string{"Aegis-Hook-At": strconv.FormatInt(receivedAt.UnixMilli(), 10), "Aegis-Hook-Source": source}
}

func (s *Stage) deadLetter(ctx context.Context, message bus.Message, trace bus.TraceContext, receivedAt time.Time, source string) error {
	_, err := s.publisher.PublishMessage(ctx, bus.Publication{
		Subject: s.opts.SubjectPrefix + "dlq.stage.ingest", MsgID: "dlq:seq:" + strconv.FormatUint(message.Seq(), 10),
		Data: message.Data(), Trace: trace,
		Headers: hookHeaders(receivedAt, source),
	})
	if err != nil {
		return fmt.Errorf("ingest: publish dead letter: %w", err)
	}
	// MOD-4 / MOD-11: the delivery terminates after its dead letter instead of
	// being acknowledged with its own message id.
	return ErrTerminated
}

func equalRecord(encoded []byte, want Record) (bool, error) {
	var have Record
	if err := json.Unmarshal(encoded, &have); err != nil {
		return false, err
	}
	if have.ReceivedAt != want.ReceivedAt {
		return false, nil
	}
	left, err := decodeJSONForComparison(have.Body)
	if err != nil {
		return false, err
	}
	right, err := decodeJSONForComparison(want.Body)
	if err != nil {
		return false, err
	}
	return equalJSONValue(left, right), nil
}

func decodeJSONForComparison(encoded []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	return value, nil
}

// equalJSONValue compares JSON values without converting their numbers to
// float64. Decimal normalization gives equivalent spellings one representation
// and cannot round two distinct integers onto the same value.
func equalJSONValue(left, right any) bool {
	switch l := left.(type) {
	case nil:
		return right == nil
	case bool:
		r, ok := right.(bool)
		return ok && l == r
	case string:
		r, ok := right.(string)
		return ok && l == r
	case json.Number:
		r, ok := right.(json.Number)
		if !ok {
			return false
		}
		leftNumber, leftOK := normalizeDecimal(l.String())
		rightNumber, rightOK := normalizeDecimal(r.String())
		return leftOK && rightOK && leftNumber == rightNumber
	case []any:
		r, ok := right.([]any)
		if !ok || len(l) != len(r) {
			return false
		}
		for index := range l {
			if !equalJSONValue(l[index], r[index]) {
				return false
			}
		}
		return true
	case map[string]any:
		r, ok := right.(map[string]any)
		if !ok || len(l) != len(r) {
			return false
		}
		for key, leftValue := range l {
			rightValue, exists := r[key]
			if !exists || !equalJSONValue(leftValue, rightValue) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

type decimalValue struct {
	sign     int
	digits   string
	exponent string
}

// normalizeDecimal returns sign, non-zero coefficient digits without leading
// or trailing zeroes, and their base-ten exponent. It performs only string and
// big-integer exponent arithmetic, never an exponent-sized power allocation.
func normalizeDecimal(text string) (decimalValue, bool) {
	mantissa := text
	exponent := new(big.Int)
	if index := strings.IndexAny(text, "eE"); index >= 0 {
		mantissa = text[:index]
		if _, ok := exponent.SetString(text[index+1:], 10); !ok {
			return decimalValue{}, false
		}
	}
	sign := 1
	if strings.HasPrefix(mantissa, "-") {
		sign = -1
		mantissa = mantissa[1:]
	}
	fractionDigits := 0
	if point := strings.IndexByte(mantissa, '.'); point >= 0 {
		fractionDigits = len(mantissa) - point - 1
		mantissa = mantissa[:point] + mantissa[point+1:]
	}
	exponent.Sub(exponent, big.NewInt(int64(fractionDigits)))
	digits := strings.TrimLeft(mantissa, "0")
	if digits == "" {
		return decimalValue{digits: "0", exponent: "0"}, true
	}
	trimmed := strings.TrimRight(digits, "0")
	exponent.Add(exponent, big.NewInt(int64(len(digits)-len(trimmed))))
	return decimalValue{sign: sign, digits: trimmed, exponent: exponent.String()}, true
}
