package youtrack

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/limiter"
)

// seedRateRecord writes one rl.<key> bucket record so an acquire is refused
// with a controlled wait before any upstream call is made.
func seedRateRecord(t *testing.T, rig *testRig, key string, tokensMilli int64, blockFor time.Duration) {
	t.Helper()
	var reason *string
	var blockUntil int64
	if blockFor > 0 {
		text := "http_429"
		reason = &text
		blockUntil = rig.now.Add(blockFor).UnixMilli()
	}
	rateMilli, burst := int64(5000), 10
	if key == WriteRateKey {
		rateMilli, burst = 2000, 4
	}
	record := limiter.BucketRecord{V: 1, TokensMilli: tokensMilli, TSMS: rig.now.UnixMilli(), BlockUntilMS: blockUntil,
		BlockReason: reason, RateMilli: rateMilli, Burst: burst, Writer: "yt-1"}
	if _, err := rig.rate.Create(context.Background(), "rl."+key, []byte(jsonBody(t, record))); err != nil {
		t.Fatal(err)
	}
}

func TestPRIM_13_PerOperationCallBound(t *testing.T) {
	t.Run("Every operation passes its PRIM-13 bound", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t, func(cfg *Config) { cfg.AttemptTimeout = 25 * time.Second })
		for op := range operationClasses {
			processor := rig.processor(t, e, op)
			cmd := rig.command(t, op, 1, map[string]any{"issue": "ITI-1"})
			request := processor.limiterRequest(cmd, rig.delivery(t, cmd, 1), 1)
			want := 10 * time.Second
			if op == "attach" {
				want = 20 * time.Second
			}
			if request.Limits.CallBound != want {
				t.Errorf("%s call bound = %s, want %s", op, request.Limits.CallBound, want)
			}
			if request.Limits.AttemptTimeout != 25*time.Second {
				t.Errorf("%s attempt timeout = %s", op, request.Limits.AttemptTimeout)
			}
		}
	})

	t.Run("Twelve-second wait holds a read and defers an upload", func(t *testing.T) {
		rig := newTestRig(t)
		data := []byte("loopback-png")
		blobs := &testBlobStore{}
		ref := primitive.MakeBlobRef(primitive.BlobBucket, "picture", "image/png", data)
		blobs.object = primitive.BlobObject{Ref: ref, Data: data}
		fakeNow := *rig.now
		e := rig.effector(t, func(cfg *Config) {
			cfg.Rate = rig.rate
			cfg.AttemptTimeout = 25 * time.Second
			cfg.Blobs = blobs
			cfg.Now = func() time.Time { return fakeNow }
			cfg.Sleep = func(_ context.Context, delay time.Duration) error { fakeNow = fakeNow.Add(delay); return nil }
		})
		seedRateRecord(t, rig, ReadRateKey, 10000, 12*time.Second)
		seedRateRecord(t, rig, WriteRateKey, 4000, 12*time.Second)
		rig.server.Set(issuePath("ITI-1"), testAnswer(jsonBody(t, issueWithFields("ITI-1", "Open", "Normal"))))
		// RLM-1 allows hold_max up to 30 s per operation. Raising it above the
		// 12 s wait leaves the room condition of RLM-5 (wait plus the PRIM-13
		// call bound against the 25 s attempt timeout) as the only difference
		// between the two operations, which is exactly what is under test.
		// The upload runs first: a deferral does not advance the clock, while
		// the read's hold below sleeps the full 12 s on the shared fake clock.
		uploadProcessor := rig.processor(t, e, "attach")
		uploadProcessor.manifest.Limits.HoldMax = 13 * time.Second
		uploadCmd := rig.command(t, "attach", 1, map[string]any{"issue": "ITI-1", "name": "aegis-shot-1.png", "blob": ref})
		uploadDelivery := rig.delivery(t, uploadCmd, 1)
		if err := uploadProcessor.Handle(context.Background(), uploadDelivery); err != nil {
			t.Fatal(err)
		}
		ack, term, naks := uploadDelivery.state()
		if ack != 0 || term != 0 || len(naks) != 1 || naks[0] != 12*time.Second {
			t.Fatalf("upload settlement ack=%d term=%d naks=%v; the 20 s bound leaves no room to hold", ack, term, naks)
		}
		if len(rig.pub.results(t)) != 0 || rig.effects.exists("sent."+uploadCmd.CmdID) {
			t.Fatal("deferred upload published a result or created sent")
		}
		if requests := rig.server.Requests(); len(requests) != 0 {
			t.Fatalf("deferred upload reached upstream: %#v", requests)
		}
		readProcessor := rig.processor(t, e, "get_issue")
		readProcessor.manifest.Limits.HoldMax = 13 * time.Second
		readDelivery := rig.delivery(t, rig.command(t, "get_issue", 1, map[string]any{"issue": "ITI-1"}), 1)
		if err := readProcessor.Handle(context.Background(), readDelivery); err != nil {
			t.Fatal(err)
		}
		ack, term, naks = readDelivery.state()
		if ack != 1 || term != 0 || len(naks) != 0 {
			t.Fatalf("read settlement ack=%d term=%d naks=%v; the 10 s bound leaves room to hold", ack, term, naks)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusOK || results[0].Output["issue"] != "ITI-1" {
			t.Fatalf("held read results = %#v", results)
		}
	})

	t.Run("Comment write token does not reserve a holdable wait", func(t *testing.T) {
		rig := newTestRig(t)
		e := rig.effector(t, func(cfg *Config) { cfg.Rate = rig.rate })
		// An empty youtrack.write bucket needs 500 ms for one token, which is
		// holdable inside the comment call bound of 10 s, so the acquire must
		// refuse without reserving (RLM-3 reserves only deferrals).
		seedRateRecord(t, rig, WriteRateKey, 0, 0)
		errFailure := e.takeWriteToken(context.Background())
		if errFailure == nil || errFailure.Code != effector.CodeRateLimited || !errFailure.Defer {
			t.Fatalf("write token failure = %#v", errFailure)
		}
		if errFailure.RetryAfter != 500*time.Millisecond {
			t.Fatalf("retry after = %s, want 500ms", errFailure.RetryAfter)
		}
		var record limiter.BucketRecord
		if err := json.Unmarshal(rig.rate.value(t, "rl."+WriteRateKey), &record); err != nil {
			t.Fatal(err)
		}
		if record.TokensMilli != 0 {
			t.Fatalf("bucket = %#v; a holdable wait must not reserve tokens", record)
		}
	})
}
