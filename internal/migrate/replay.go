package migrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/ingress"
	"github.com/askripe/aegis/internal/store"
	"github.com/nats-io/nats.go/jetstream"
)

// The rollback replay tools of MIG-8. Each one is a local one-shot read of the
// shared stores plus publications with fixed message ids, so a repeated run is
// deduplicated inside the stream duplicate window and never duplicates work.

// ReplayMessage is one retained stream message at or after a start sequence.
type ReplayMessage struct {
	Sequence uint64
	Subject  string
	Data     []byte
}

// MessageSource reads the retained messages of one subject at or after a stream
// sequence without acknowledging anything, so the source consumers' state is
// untouched by a replay run.
type MessageSource interface {
	Messages(ctx context.Context, subject string, from uint64) ([]ReplayMessage, error)
}

// StreamReader is the JetStream MessageSource: one ephemeral pull consumer
// per read, starting at the requested sequence, acknowledging nothing and
// deleted afterwards.
type StreamReader struct {
	JS        jetstream.JetStream
	Stream    string
	BatchSize int
	FetchWait time.Duration
}

// streamReadBatch and streamFetchWait bound one ephemeral read batch.
const (
	streamReadBatch = 256
	streamFetchWait = 2 * time.Second
)

func (r StreamReader) Messages(ctx context.Context, subject string, from uint64) ([]ReplayMessage, error) {
	if r.JS == nil || r.Stream == "" {
		return nil, errors.New("migrate: stream reader requires the JetStream context and stream")
	}
	batchSize := r.BatchSize
	if batchSize <= 0 {
		batchSize = streamReadBatch
	}
	fetchWait := r.FetchWait
	if fetchWait <= 0 {
		fetchWait = streamFetchWait
	}
	if from == 0 {
		from = 1
	}
	consumer, err := r.JS.CreateConsumer(ctx, r.Stream, jetstream.ConsumerConfig{
		FilterSubject: subject, DeliverPolicy: jetstream.DeliverByStartSequencePolicy,
		OptStartSeq: from, AckPolicy: jetstream.AckExplicitPolicy, AckWait: 30 * time.Second,
		MaxAckPending: batchSize, InactiveThreshold: time.Minute,
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		if info := consumer.CachedInfo(); info != nil && info.Name != "" {
			_ = r.JS.DeleteConsumer(context.Background(), r.Stream, info.Name)
		}
	}()
	out := []ReplayMessage{}
	for {
		batch, err := consumer.Fetch(batchSize, jetstream.FetchMaxWait(fetchWait))
		if err != nil {
			return nil, err
		}
		read := 0
		for message := range batch.Messages() {
			metadata, err := message.Metadata()
			if err != nil {
				return nil, err
			}
			out = append(out, ReplayMessage{
				Sequence: metadata.Sequence.Stream, Subject: message.Subject(),
				Data: append([]byte(nil), message.Data()...),
			})
			read++
		}
		if err := batch.Error(); err != nil {
			return nil, err
		}
		if read == 0 {
			return out, nil
		}
	}
}

// ReplayPublisher is the publishing half the replay tools need: a fixed
// message id plus the server's duplicate flag.
type ReplayPublisher interface {
	PublishMessage(ctx context.Context, publication bus.Publication) (bus.PublishResult, error)
}

// HookPoster delivers one hook body to the v1 HTTP route of its source.
type HookPoster interface {
	PostHook(ctx context.Context, source, hookType string, body []byte) error
}

// V1HookRoute maps a hook envelope to the v1 HTTP route of its source. The
// paths are the v1 ingress routes, unchanged in v2.
func V1HookRoute(source, hookType string) (string, error) {
	switch source {
	case "alertmanager":
		return ingress.AlertmanagerPath, nil
	case "youtrack":
		if hookType == "comment" {
			return ingress.CommentPath, nil
		}
		return ingress.YouTrackPath, nil
	}
	return "", fmt.Errorf("migrate: replay hook source %q has no v1 route", source)
}

// HookReplaySource pairs one hook subject with the v2 consumer whose ack floor
// bounds the replay: every message above the floor was not consumed by v2.
type HookReplaySource struct {
	Subject  string
	Consumer string
}

// ReplayHooksOptions selects the stream, the v2 hook consumers, the retained
// messages, and the v1 HTTP delivery.
type ReplayHooksOptions struct {
	Stream    string
	Sources   []HookReplaySource
	Consumers ConsumerReader
	Messages  MessageSource
	Poster    HookPoster
}

// ReplayHooksResult is the stable machine-readable summary on stdout.
type ReplayHooksResult struct {
	Posted int `json:"posted"`
}

// ReplayHooks reads every retained aegis.in.* message above the ack floor of
// its v2 consumer and posts the hook body to the v1 HTTP route of its source
// (MIG-8). Messages are never acknowledged, so the run is read-only on the
// consumers and v1's own hook identity handles any repeat delivery.
func ReplayHooks(ctx context.Context, options ReplayHooksOptions) (ReplayHooksResult, error) {
	result := ReplayHooksResult{}
	if options.Stream == "" || options.Consumers == nil || options.Messages == nil || options.Poster == nil {
		return result, errors.New("migrate: replay-hooks stream, consumers, messages and poster are required")
	}
	if len(options.Sources) == 0 {
		return result, errors.New("migrate: replay-hooks found no v2 hook consumers")
	}
	sources := append([]HookReplaySource(nil), options.Sources...)
	sort.Slice(sources, func(i, j int) bool { return sources[i].Subject < sources[j].Subject })
	for _, source := range sources {
		consumer, err := options.Consumers.Consumer(ctx, options.Stream, source.Consumer)
		if err != nil {
			return result, fmt.Errorf("migrate: replay-hooks consumer %s: %w", source.Consumer, err)
		}
		info, err := consumer.Info(ctx)
		if err != nil {
			return result, fmt.Errorf("migrate: replay-hooks consumer %s info: %w", source.Consumer, err)
		}
		messages, err := options.Messages.Messages(ctx, source.Subject, info.AckFloor.Stream+1)
		if err != nil {
			return result, fmt.Errorf("migrate: replay-hooks subject %s: %w", source.Subject, err)
		}
		for _, message := range messages {
			var envelope ingress.HookEnvelope
			if err := json.Unmarshal(message.Data, &envelope); err != nil {
				return result, fmt.Errorf("migrate: replay-hooks stream sequence %d: %w", message.Sequence, err)
			}
			if envelope.Source == "" || envelope.Type == "" || len(envelope.Body) == 0 {
				return result, fmt.Errorf("migrate: replay-hooks stream sequence %d is not a hook envelope", message.Sequence)
			}
			if err := options.Poster.PostHook(ctx, envelope.Source, envelope.Type, envelope.Body); err != nil {
				return result, fmt.Errorf("migrate: replay-hooks stream sequence %d: %w", message.Sequence, err)
			}
			result.Posted++
		}
	}
	return result, nil
}

// ReplayLinksOptions supplies the data bucket and the publisher.
type ReplayLinksOptions struct {
	Data      store.Store
	Publisher ReplayPublisher
}

// ReplayLinksResult is the stable machine-readable summary on stdout.
type ReplayLinksResult struct {
	Published int `json:"published"`
	Duplicate int `json:"duplicate"`
	Skipped   int `json:"skipped"`
}

// membershipValue is the v1 membership record form v2 preserves (MIG-1).
type membershipValue struct {
	Link    string `json:"link"`
	Episode string `json:"episode"`
	Record  string `json:"record"`
	Alert   int    `json:"alert"`
}

// ReplayLinks publishes one aegis.link event for every open v2 link without a
// ticket (MIG-8), so the v1 ticket procedure creates its ticket. The event is
// the v1 linking form built from the link's latest membership of its current
// episode, and its message id replay-link:<H>:<episode> makes a re-run of the
// tool a duplicate inside the stream duplicate window.
func ReplayLinks(ctx context.Context, options ReplayLinksOptions) (ReplayLinksResult, error) {
	result := ReplayLinksResult{}
	if options.Data == nil || options.Publisher == nil {
		return result, errors.New("migrate: replay-links data store and publisher are required")
	}
	entries, err := store.List(ctx, options.Data, "link.")
	if err != nil {
		return result, fmt.Errorf("migrate: replay-links data: %w", err)
	}
	keys := make([]string, 0, len(entries))
	byKey := make(map[string]linkValue, len(entries))
	for _, entry := range entries {
		var value linkValue
		if err := strictJSON(entry.Value, &value); err != nil {
			return result, fmt.Errorf("migrate: replay-links %s: %w", entry.Key, err)
		}
		if value.State == "" || value.Episode == "" {
			return result, fmt.Errorf("migrate: replay-links %s: state and episode are required", entry.Key)
		}
		keys = append(keys, entry.Key)
		byKey[entry.Key] = value
	}
	sort.Strings(keys)
	for _, key := range keys {
		link := byKey[key]
		if link.State != "open" || link.Ticket != "" {
			continue
		}
		hash := strings.TrimPrefix(key, "link.")
		event, err := latestLinkEvent(ctx, options.Data, key, link.Episode)
		if err != nil {
			return result, err
		}
		if event == nil {
			// A link without a membership of its current episode has no record
			// the v1 ticket procedure could summarize; it stays for the
			// operator's reconciliation step instead of failing the run.
			result.Skipped++
			continue
		}
		publication, err := json.Marshal(event)
		if err != nil {
			return result, err
		}
		outcome, err := options.Publisher.PublishMessage(ctx, bus.Publication{
			Subject: "aegis.link", MsgID: ReplayLinkDedupKey(hash, link.Episode), Data: publication,
		})
		if err != nil {
			return result, fmt.Errorf("migrate: replay-links %s: %w", key, err)
		}
		if outcome.Duplicate {
			result.Duplicate++
			continue
		}
		result.Published++
	}
	return result, nil
}

// ReplayLinkDedupKey gives replay-links a stable identity across reruns.
func ReplayLinkDedupKey(hash, episode string) string {
	return fmt.Sprintf("replay-link:%s:%s", hash, episode)
}

// v1LinkEvent is the exact aegis.link payload form of v1 LNK-9: three members
// link, record and alert. The v1 ticket procedure requires size(input.data)
// == 3, so the v2 episode member MUST NOT travel in the replayed event
// (E-25 / F-88 mandatory fix).
type v1LinkEvent struct {
	Link   string `json:"link"`
	Record string `json:"record"`
	Alert  int    `json:"alert"`
}

// latestLinkEvent builds the v1 aegis.link event of a link from the latest
// membership of the given episode. Membership keys end in the record ULID and
// alert index, so key order is acceptance order; a nil event means the episode
// has no membership.
func latestLinkEvent(ctx context.Context, data store.Store, key, episode string) (*v1LinkEvent, error) {
	hash := strings.TrimPrefix(key, "link.")
	members, err := store.List(ctx, data, "member."+hash+"."+episode+".")
	if err != nil {
		return nil, fmt.Errorf("migrate: replay-links memberships of %s: %w", key, err)
	}
	if len(members) == 0 {
		return nil, nil
	}
	sort.Slice(members, func(i, j int) bool { return members[i].Key < members[j].Key })
	latest := members[len(members)-1]
	var value membershipValue
	if err := strictJSON(latest.Value, &value); err != nil {
		return nil, fmt.Errorf("migrate: replay-links %s: %w", latest.Key, err)
	}
	if value.Record == "" {
		return nil, fmt.Errorf("migrate: replay-links %s: record is required", latest.Key)
	}
	return &v1LinkEvent{Link: key, Record: value.Record, Alert: value.Alert}, nil
}

// The v1 closure consumer name and subject of the MIG-6 takeover table.
const (
	V1ClosureConsumer = "closure"
	V1ClosureSubject  = "aegis.youtrack"
)

// replayReceivedAtText is the ingress hook receive-time representation. The
// format is duplicated here because ingress keeps its helper unexported; the
// value is observational only.
func replayReceivedAtText(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}

// ReplayClosureOptions supplies the v1 closure consumer, the retained
// messages, and the publisher of the state hook subject.
type ReplayClosureOptions struct {
	Stream    string
	Consumer  string
	Subject   string
	Consumers ConsumerReader
	Messages  MessageSource
	Publisher ReplayPublisher
	Now       func() time.Time
}

// ReplayClosureResult is the stable machine-readable summary on stdout.
type ReplayClosureResult struct {
	Published int `json:"published"`
	Duplicate int `json:"duplicate"`
}

// ReplayClosure republishes every v1 aegis.youtrack message above the v1
// closure consumer's ack floor as a YouTrack state hook on
// aegis.in.youtrack.state (MIG-6): v2 closure has no consumer on the v1
// subject, so its unconsumed closure work crosses over in the hook form. The
// message id yts-req:v1seq:<v1 stream sequence> makes a re-run of the tool a
// duplicate inside the stream duplicate window.
func ReplayClosure(ctx context.Context, options ReplayClosureOptions) (ReplayClosureResult, error) {
	result := ReplayClosureResult{}
	if options.Stream == "" || options.Consumers == nil || options.Messages == nil || options.Publisher == nil {
		return result, errors.New("migrate: replay-closure stream, consumers, messages and publisher are required")
	}
	if options.Consumer == "" {
		options.Consumer = V1ClosureConsumer
	}
	if options.Subject == "" {
		options.Subject = V1ClosureSubject
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	consumer, err := options.Consumers.Consumer(ctx, options.Stream, options.Consumer)
	if err != nil {
		return result, fmt.Errorf("migrate: replay-closure consumer %s: %w", options.Consumer, err)
	}
	info, err := consumer.Info(ctx)
	if err != nil {
		return result, fmt.Errorf("migrate: replay-closure consumer %s info: %w", options.Consumer, err)
	}
	messages, err := options.Messages.Messages(ctx, options.Subject, info.AckFloor.Stream+1)
	if err != nil {
		return result, fmt.Errorf("migrate: replay-closure subject %s: %w", options.Subject, err)
	}
	for _, message := range messages {
		if len(message.Data) == 0 {
			return result, fmt.Errorf("migrate: replay-closure stream sequence %d is empty", message.Sequence)
		}
		dedupKey := ReplayClosureDedupKey(message.Sequence)
		received := now()
		envelope := ingress.HookEnvelope{
			Version: 1, Kind: "hook", Source: "youtrack", Type: "state",
			DedupKey: dedupKey, ReceivedAt: replayReceivedAtText(received), Ingress: "migrate",
			Principal: "none", Body: append([]byte(nil), message.Data...),
		}
		data, err := json.Marshal(envelope)
		if err != nil {
			return result, err
		}
		outcome, err := options.Publisher.PublishMessage(ctx, bus.Publication{
			Subject: ingress.YouTrackSubject, MsgID: dedupKey, Data: data,
			Headers: map[string]string{
				ingress.HookAtHeader:     strconv.FormatInt(received.UnixMilli(), 10),
				ingress.HookSourceHeader: envelope.Source,
			},
		})
		if err != nil {
			return result, fmt.Errorf("migrate: replay-closure stream sequence %d: %w", message.Sequence, err)
		}
		if outcome.Duplicate {
			result.Duplicate++
			continue
		}
		result.Published++
	}
	return result, nil
}
