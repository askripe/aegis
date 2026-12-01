package ingest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/askripe/aegis/internal/bus"
	"github.com/askripe/aegis/internal/store"
)

type fanoutAttempt struct {
	Stream    string `json:"stream"`
	Digest    string `json:"digest"`
	Expected  uint64 `json:"expected"`
	Confirmed uint64 `json:"confirmed,omitempty"`
}

func (s *Stage) publishAlert(ctx context.Context, record string, index int, publication bus.Publication) error {
	key := "ingest." + s.opts.ConsumerName + "." + record + "." + strconv.Itoa(index)
	entry, err := s.journal.Get(ctx, key)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return fmt.Errorf("read fan-out attempt: %w", err)
	}
	head, headErr := s.publisher.StreamHead(ctx)
	if headErr != nil {
		return fmt.Errorf("read fan-out stream: %w", headErr)
	}
	if head.Created.IsZero() || head.Name == "" {
		return errors.New("fan-out stream identity unavailable")
	}
	sum := sha256.Sum256(publication.Data)
	digest := hex.EncodeToString(sum[:])
	stream := head.Name + ":" + head.Created.UTC().Format(time.RFC3339Nano)
	attempt := fanoutAttempt{Stream: stream, Digest: digest, Expected: head.LastSequence}
	revision := entry.Revision
	if errors.Is(err, store.ErrNotFound) {
		revision, err = s.journal.Create(ctx, key, attempt.encode())
		if err != nil {
			return fmt.Errorf("create fan-out attempt: %w", err)
		}
	} else {
		if err := json.Unmarshal(entry.Value, &attempt); err != nil {
			return fmt.Errorf("decode fan-out attempt: %w", err)
		}
		if attempt.Stream != stream || attempt.Digest != digest || head.LastSequence < attempt.Expected || head.LastSequence < attempt.Confirmed {
			return errors.New("fan-out journal and stream disagree")
		}
		if attempt.Confirmed != 0 {
			return nil
		}
		if head.LastSequence > attempt.Expected {
			sequence := attempt.Expected + 1
			stored, found, err := s.publisher.StoredMessage(ctx, sequence)
			if err != nil {
				return fmt.Errorf("read fan-out position %d: %w", sequence, err)
			}
			if !found {
				return fmt.Errorf("fan-out position %d unavailable after stream advanced", sequence)
			}
			if stored.MsgID == publication.MsgID {
				if !sameAlert(stored, publication) {
					return fmt.Errorf("fan-out identity conflict at sequence %d", sequence)
				}
				return s.confirmAlert(ctx, key, revision, attempt, sequence)
			}
			attempt.Expected = head.LastSequence
			revision, err = s.journal.Update(ctx, key, attempt.encode(), revision)
			if err != nil {
				return fmt.Errorf("advance fan-out attempt: %w", err)
			}
		}
	}
	publication.ExpectedLastSequence = &attempt.Expected
	result, err := s.publisher.PublishMessage(ctx, publication)
	if err != nil {
		return err
	}
	if result.Sequence == 0 || (!result.Duplicate && result.Sequence != attempt.Expected+1) {
		return fmt.Errorf("unexpected fan-out acknowledgement at sequence %d for tail %d", result.Sequence, attempt.Expected)
	}
	if result.Duplicate {
		stored, found, err := s.publisher.StoredMessage(ctx, result.Sequence)
		if err != nil {
			return fmt.Errorf("verify duplicate acknowledgement: %w", err)
		}
		if !found || !sameAlert(stored, publication) {
			return fmt.Errorf("unverified duplicate acknowledgement at sequence %d", result.Sequence)
		}
	}
	return s.confirmAlert(ctx, key, revision, attempt, result.Sequence)
}

func (a fanoutAttempt) encode() []byte {
	encoded, _ := json.Marshal(a)
	return encoded
}

func (s *Stage) confirmAlert(ctx context.Context, key string, revision uint64, attempt fanoutAttempt, sequence uint64) error {
	attempt.Confirmed = sequence
	if _, err := s.journal.Update(ctx, key, attempt.encode(), revision); err != nil {
		return fmt.Errorf("confirm fan-out attempt: %w", err)
	}
	return nil
}

func sameAlert(stored bus.StoredMessage, expected bus.Publication) bool {
	return stored.Subject == expected.Subject && stored.MsgID == expected.MsgID && bytes.Equal(stored.Data, expected.Data)
}
