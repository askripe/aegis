package natsx

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// HookAtHeader carries the hook acceptance time in Unix milliseconds (OBS-9).
const HookAtHeader = "Aegis-Hook-At"

// HookSourceHeader carries the source of the accepted hook beside
// HookAtHeader; it is copied wherever HookAtHeader is copied (OBS-9, D-24).
const HookSourceHeader = "Aegis-Hook-Source"

// BusMetrics receives the bus observations of one role (OBS-9 to OBS-11). It is
// implemented by *metrics.Role; natsx performs no metric I/O itself.
type BusMetrics interface {
	Published(subject string, data []byte)
	Consumed(consumer, outcome string)
	QueueWait(consumer string, numDelivered uint64, published, delivered time.Time)
	HookAge(unit, hookAt string, finished time.Time)
}

// hookUnit is the unit label of a consumer: a command delivery is attributed
// to <target>.<op>, the stage consumer to ingest, and any other consumer to its
// name without the shadow and proc prefixes.
func hookUnit(consumer, subject string) string {
	rest, ok := strings.CutPrefix(subject, "aegis.shadow.")
	if !ok {
		rest, _ = strings.CutPrefix(subject, "aegis.")
	}
	if tokens := strings.Split(rest, "."); len(tokens) == 3 && tokens[0] == "cmd" && tokens[1] != "proc" {
		return tokens[1] + "." + tokens[2]
	}
	name := strings.TrimPrefix(consumer, "shadow-")
	if strings.HasPrefix(name, "stage-") {
		return "ingest"
	}
	return strings.TrimPrefix(name, "proc-")
}

// ConsumerCount is one consumer-info snapshot for aegis_consumer_pending and
// aegis_consumer_ack_pending (OBS-12).
type ConsumerCount struct {
	Consumer   string
	Pending    int64
	AckPending int64
}

// ConsumerCounts reads consumer info of the named durables of this role. A
// durable that does not exist yet is skipped; any other failure is returned so
// that the caller keeps its last good snapshot.
func (c *Conn) ConsumerCounts(ctx context.Context, stream string, names []string) ([]ConsumerCount, error) {
	out := make([]ConsumerCount, 0, len(names))
	for _, name := range names {
		callCtx, cancel := callCtx(ctx)
		consumer, err := c.js.Consumer(callCtx, stream, name)
		if errors.Is(err, jetstream.ErrConsumerNotFound) {
			cancel()
			continue
		}
		if err != nil {
			cancel()
			return nil, err
		}
		info, err := consumer.Info(callCtx)
		cancel()
		if err != nil {
			return nil, err
		}
		out = append(out, ConsumerCount{Consumer: name, Pending: int64(info.NumPending), AckPending: int64(info.NumAckPending)})
	}
	return out, nil
}

// StoreSize is one logical store snapshot for aegis_store_bytes and
// aegis_store_max_bytes (OBS-12), named by its IF-14 store name.
type StoreSize struct {
	Store    string
	Bytes    int64
	MaxBytes int64
}

// storeLabel maps a store kind to its IF-14 store name.
func storeLabel(kind string) string {
	switch kind {
	case "stream", "data", "records":
		return kind
	case "proc", "effects", "outbox", "timers", "locks", "rate", "registry", "catalog", "blobs":
		return "aegis_" + kind
	default:
		return ""
	}
}

// StoreSizes reads cached-by-caller stream, bucket and object-store info of
// exactly the stores this role ensured (STR-*, IF-14). The shadow effects
// bucket has no IF-14 store name and is not reported.
func (c *Conn) StoreSizes(ctx context.Context, stream string) ([]StoreSize, error) {
	out := []StoreSize{}
	callCtx, cancel := callCtx(ctx)
	defer cancel()
	handle, err := c.js.Stream(callCtx, stream)
	if err != nil {
		return nil, err
	}
	info, err := handle.Info(callCtx)
	if err != nil {
		return nil, err
	}
	out = append(out, StoreSize{Store: "stream", Bytes: int64(info.State.Bytes), MaxBytes: maxBytes(info.Config.MaxBytes)})
	for kind, kv := range c.stores {
		label := storeLabel(kind)
		if label == "" || kv == nil || kv.kv == nil {
			continue
		}
		status, err := kv.kv.Status(callCtx)
		if err != nil {
			return nil, err
		}
		var limit int64
		if kvStatus, ok := status.(*jetstream.KeyValueBucketStatus); ok {
			limit = kvStatus.StreamInfo().Config.MaxBytes
		}
		out = append(out, StoreSize{Store: label, Bytes: int64(status.Bytes()), MaxBytes: maxBytes(limit)})
	}
	if c.blobs != nil {
		status, err := c.blobs.Status(callCtx)
		if err != nil {
			return nil, err
		}
		var limit int64
		if objectStatus, ok := status.(*jetstream.ObjectBucketStatus); ok {
			limit = objectStatus.StreamInfo().Config.MaxBytes
		}
		out = append(out, StoreSize{Store: "aegis_blobs", Bytes: int64(status.Size()), MaxBytes: maxBytes(limit)})
	}
	return out, nil
}

// maxBytes reports an unlimited (-1) store as zero.
func maxBytes(value int64) int64 {
	if value < 0 {
		return 0
	}
	return value
}
