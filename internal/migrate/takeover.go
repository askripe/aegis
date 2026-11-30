package migrate

import (
	"context"
	"errors"
	"fmt"

	"github.com/askripe/aegis/internal/effectrt"
	"github.com/nats-io/nats.go/jetstream"
)

// TakeoverPair names one MIG-6 takeover: the v1 durable whose ack floor F is
// read and the v2 process type whose consumer starts at F + 1.
type TakeoverPair struct {
	V1Consumer string
	Type       string
}

// TakeoverPairs are the two takeover consumers of MIG-6: the v1 linking and
// ticket durables hand aegis.alert and aegis.link to proc-link and
// proc-ticket. closure has no v2 consumer; replay-closure covers it.
var TakeoverPairs = []TakeoverPair{{V1Consumer: "linking", Type: "link"}, {V1Consumer: "ticket", Type: "ticket"}}

// TakeoverOptions supplies the stream, a consumer manager that can read and
// create (never update), the loaded definitions and the per-type
// max_in_flight of the host configuration.
type TakeoverOptions struct {
	Stream      string
	Consumers   ConsumerCreator
	Definitions effectrt.Catalog
	MaxInFlight map[string]int
	Pairs       []TakeoverPair
}

// TakeoverConsumer reports one created takeover consumer.
type TakeoverConsumer struct {
	V1Consumer    string `json:"v1_consumer"`
	AckFloor      uint64 `json:"ack_floor"`
	Consumer      string `json:"consumer"`
	StartSequence uint64 `json:"start_sequence"`
}

// TakeoverResult is the JSON report of aegis migrate takeover.
type TakeoverResult struct {
	Created []TakeoverConsumer `json:"created"`
}

// Takeover implements MIG-6 as amended by P-44 (owner answer E-35, F-321
// option (d)): with v1 stopped, it reads the ack floor F of every v1 durable
// of the pairs, then creates each v2 process consumer create-only with
// deliver policy by start sequence F + 1. Nothing is created when any v1
// durable is missing or any v2 consumer already exists; each failure names
// the consumer.
func Takeover(ctx context.Context, options TakeoverOptions) (TakeoverResult, error) {
	var result TakeoverResult
	if options.Stream == "" || options.Consumers == nil {
		return result, errors.New("migrate: takeover stream and consumer manager are required")
	}
	pairs := options.Pairs
	if pairs == nil {
		pairs = TakeoverPairs
	}
	type plan struct {
		pair   TakeoverPair
		floor  uint64
		config jetstream.ConsumerConfig
	}
	plans := make([]plan, 0, len(pairs))
	for _, pair := range pairs {
		def := options.Definitions[pair.Type]
		if def == nil {
			return result, fmt.Errorf("migrate: takeover type %s is not loaded", pair.Type)
		}
		v1, err := options.Consumers.Consumer(ctx, options.Stream, pair.V1Consumer)
		if err != nil {
			return result, fmt.Errorf("migrate: takeover v1 consumer %s: %w", pair.V1Consumer, err)
		}
		info, err := v1.Info(ctx)
		if err != nil {
			return result, fmt.Errorf("migrate: takeover v1 consumer %s info: %w", pair.V1Consumer, err)
		}
		config, err := TakeoverConsumerConfig(def, options.MaxInFlight[pair.Type], info.AckFloor.Stream)
		if err != nil {
			return result, err
		}
		if _, err := options.Consumers.Consumer(ctx, options.Stream, config.Durable); err == nil {
			return result, fmt.Errorf("migrate: takeover consumer %s already exists", config.Durable)
		} else if !errors.Is(err, jetstream.ErrConsumerNotFound) {
			return result, fmt.Errorf("migrate: takeover consumer %s: %w", config.Durable, err)
		}
		plans = append(plans, plan{pair: pair, floor: info.AckFloor.Stream, config: config})
	}
	for _, p := range plans {
		if _, err := options.Consumers.CreateConsumer(ctx, options.Stream, p.config); err != nil {
			return result, fmt.Errorf("migrate: takeover consumer %s: %w", p.config.Durable, err)
		}
		result.Created = append(result.Created, TakeoverConsumer{
			V1Consumer: p.pair.V1Consumer, AckFloor: p.floor, Consumer: p.config.Durable, StartSequence: p.config.OptStartSeq,
		})
	}
	return result, nil
}
