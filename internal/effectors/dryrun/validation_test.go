package dryrun_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/dryrun"
	"github.com/askripe/aegis/internal/store"
)

const dryRunCounterKey = "mark.dryrun.create_issue.counter"

func commandSubject(target, op string) string {
	return dryrun.ShadowCommandPrefix + target + "." + op
}

type counterFaultStore struct {
	*memoryStore
	getErr    error
	createErr error
	updateErr error
}

func (s *counterFaultStore) Get(ctx context.Context, key string) (store.Entry, error) {
	if key == dryRunCounterKey && s.getErr != nil {
		return store.Entry{}, s.getErr
	}
	return s.memoryStore.Get(ctx, key)
}

func (s *counterFaultStore) Create(ctx context.Context, key string, value []byte) (uint64, error) {
	if key == dryRunCounterKey && s.createErr != nil {
		return 0, s.createErr
	}
	return s.memoryStore.Create(ctx, key, value)
}

func (s *counterFaultStore) Update(ctx context.Context, key string, value []byte, revision uint64) (uint64, error) {
	if key == dryRunCounterKey && s.updateErr != nil {
		return 0, s.updateErr
	}
	return s.memoryStore.Update(ctx, key, value, revision)
}

func TestDryRunIssueAllocatorFailuresAreFinalSafeResults(t *testing.T) {
	secretFault := errors.New("backend secret-token=do-not-log")
	for _, test := range []struct {
		name      string
		initial   string
		getErr    error
		createErr error
		updateErr error
	}{
		{name: "read_failure", initial: `{"v":1,"issued":4}`, getErr: secretFault},
		{name: "create_failure", createErr: secretFault},
		{name: "update_failure", initial: `{"v":1,"issued":4}`, updateErr: secretFault},
		{name: "cas_does_not_converge", initial: `{"v":1,"issued":4}`, updateErr: store.ErrRevision},
		{name: "malformed_counter", initial: `{`},
		{name: "wrong_counter_version", initial: `{"v":2,"issued":4}`},
		{name: "counter_overflow", initial: `{"v":1,"issued":18446744073709551615}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			memory := newMemoryStore()
			if test.initial != "" {
				if _, err := memory.Create(ctx, dryRunCounterKey, []byte(test.initial)); err != nil {
					t.Fatal(err)
				}
			}
			effects := &counterFaultStore{memoryStore: memory, getErr: test.getErr, createErr: test.createErr, updateErr: test.updateErr}
			bus := &shadowBus{}
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, nil))
			local, err := dryrun.New(effects, effectorPublisher{bus: bus}, nil, logger)
			if err != nil {
				t.Fatal(err)
			}
			local.SetNow(func() time.Time { return dryRunNow })
			command := validCommand("allocator-" + test.name)
			delivery := &testDelivery{data: shadowCommand(t, command), seq: 1, delivered: 1}
			if err := local.Handle(ctx, delivery); err != nil {
				t.Fatalf("handle allocator failure: %v", err)
			}
			if delivery.acks != 0 || delivery.terms != 1 || len(delivery.naks) != 0 {
				t.Fatalf("final failure settlement = ack %d term %d nak %v", delivery.acks, delivery.terms, delivery.naks)
			}

			result := dryRunResultForCommand(t, bus, command.CmdID)
			if result.Status != effector.StatusFailed || result.Error == nil {
				t.Fatalf("allocator failure result = %+v", result)
			}
			if result.Error.Class != effector.ClassTransient || result.Error.Code != effector.CodeStoreUnavailable || result.Error.Message != effector.CodeStoreUnavailable {
				t.Fatalf("unsafe or wrong allocator error = %+v", result.Error)
			}
			if _, present := result.Output["issue"]; present {
				t.Fatalf("failed allocation returned an issue: %+v", result.Output)
			}
			if strings.Contains(logs.String(), "do-not-log") || strings.Contains(logs.String(), "secret-token") {
				t.Fatalf("allocator leaked a backend error into logs: %s", logs.String())
			}
			if got := memory.count(t, "done."); got != 1 {
				t.Fatalf("allocator failure done records = %d, want one", got)
			}
		})
	}
}

func TestDryRunConstructionClockAndSubjectValidation(t *testing.T) {
	bus := &shadowBus{}
	effects := newMemoryStore()
	publisher := effectorPublisher{bus: bus}
	if _, err := dryrun.New(nil, publisher, nil, nil); err == nil {
		t.Fatal("nil effects store was accepted")
	}
	if _, err := dryrun.New(effects, nil, nil, nil); err == nil {
		t.Fatal("nil publisher was accepted")
	}
	if _, err := dryrun.New(effects, publisher, dryrun.Fixtures{"bad.operation.name": {}}, nil); err == nil {
		t.Fatal("fixture without exactly one target-operation separator was accepted")
	}
	if got := commandSubject("youtrack", "create_issue"); got != "aegis.shadow.cmd.youtrack.create_issue" {
		t.Fatalf("command subject = %q", got)
	}
	local, err := dryrun.New(effects, publisher, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := local.Handle(context.Background(), nil); err == nil {
		t.Fatal("nil delivery was accepted")
	}
	local.SetNow(func() time.Time { return dryRunNow })
	runDryRunCommand(t, context.Background(), local, validCommand("clock-before-reset"), 1)

	// Resetting the clock must update both the owner and processors that already
	// exist. Use a fresh deadline so the real clock can execute successfully.
	local.SetNow(nil)
	command := validCommand("clock-after-reset")
	command.IssuedAt = time.Now().Add(-time.Minute)
	command.NotAfter = time.Now().Add(time.Hour)
	runDryRunCommand(t, context.Background(), local, command, 2)
	result := dryRunResultForCommand(t, bus, command.CmdID)
	if result.Status != effector.StatusOK || result.Output["issue"] != "SHADOW-2" {
		t.Fatalf("result after clock reset = %+v", result)
	}
}

func TestDryRunRejectsMalformedCommandsWithoutSideEffects(t *testing.T) {
	ctx := context.Background()
	for _, test := range []struct {
		name string
		data []byte
	}{
		{name: "malformed_json", data: []byte(`{`)},
		{name: "missing_address", data: []byte(`{}`)},
		{name: "production_reply", data: []byte(`{"target":"youtrack","op":"create_issue","reply_to":"aegis.res.ticket","caller":{"type":"ticket"}}`)},
		{name: "invalid_target", data: []byte(`{"target":"Bad Target","op":"create_issue","reply_to":"aegis.shadow.res.ticket","caller":{"type":"ticket"}}`)},
	} {
		t.Run(test.name, func(t *testing.T) {
			bus := &shadowBus{}
			effects := newMemoryStore()
			local, err := dryrun.New(effects, effectorPublisher{bus: bus}, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			delivery := &testDelivery{data: test.data, seq: 1, delivered: 1}
			if err := local.Handle(ctx, delivery); err == nil {
				t.Fatal("invalid command was accepted")
			}
			if delivery.acks != 0 || delivery.terms != 0 || len(delivery.naks) != 0 {
				t.Fatalf("rejected command was settled by the adapter: %+v", delivery)
			}
			if len(bus.all) != 0 || effects.count(t, "") != 0 {
				t.Fatalf("rejected command caused side effects: publications %+v, keys %d", bus.all, effects.count(t, ""))
			}
		})
	}
}
