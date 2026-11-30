package primitive

import (
	"context"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectrt"
)

// TestWFC2_AttachWithRemovedBlob pins EFC-12's "Blob was removed" scenario on
// the production attach path: the command still carries a syntactically valid
// reference, but the object is gone from aegis_blobs, so the attach finishes
// failed invalid without any upstream upload or remaining sent record. The
// first delivery of a marker-creating write enters the sent grace, and the
// reconciliation of the redelivery carries the definite invalid outcome.
func TestWFC2_AttachWithRemovedBlob(t *testing.T) {
	run := func(t *testing.T, blobs *memoryBlobs, api *fakeYouTrack, args AttachArgs) effector.Result {
		t.Helper()
		processor, effects, publisher := newAttachProcessor(t, api, blobs, args)
		clock := time.Now()
		processor.SetNow(func() time.Time { return clock })
		effects.now = func() time.Time { return clock }
		command := newAttachCommand(t, args)
		delivery := &processorDelivery{data: mustEncodeAttachCommand(t, command), seq: 17, delivered: 1}
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		if _, term, naks := delivery.state(); term != 0 || len(naks) != 1 || naks[0] != 30*time.Second {
			t.Fatalf("term=%d naks=%v, want the first delivery to enter the sent grace", term, naks)
		}
		if _, err := effects.Get(context.Background(), "sent."+command.CmdID); err != nil {
			t.Fatalf("grace delivery lost its sent marker: %v", err)
		}
		// The grace elapses on the processor's clock before the redelivery.
		clock = clock.Add(31 * time.Second)
		redelivery := &processorDelivery{data: mustEncodeAttachCommand(t, command), seq: 17, delivered: 2}
		if err := processor.Handle(context.Background(), redelivery); err != nil {
			t.Fatal(err)
		}
		if _, term, _ := redelivery.state(); term != 1 {
			t.Fatal("failed attach was not terminated")
		}
		// The production sent marker is retained after a reconciliation
		// failure; only the outcome record and its publish settle the command.
		if _, err := effects.Get(context.Background(), "sent."+command.CmdID); err != nil {
			t.Fatalf("failed attach lost its sent marker: %v", err)
		}
		messages := publisher.bySubject(command.ReplyTo)
		if len(messages) != 1 {
			t.Fatalf("got %d results, want 1", len(messages))
		}
		result, err := effector.DecodeResult([]byte(messages[0]))
		if err != nil {
			t.Fatalf("DecodeResult: %v", err)
		}
		return result
	}

	t.Run("Blob was removed", func(t *testing.T) {
		blobs := newMemoryBlobs()
		data := []byte("\x89PNG\r\n\x1a\nremoved")
		reference := MakeBlobRef(BlobBucket, "render/removed.png", "image/png", data)
		args := AttachArgs{Issue: "ITI-1", Name: "aegis-3f2a9c01d4e5b6a7-removed.png", Blob: reference}
		api := &fakeYouTrack{attachments: AttachmentList{Outcome: "ok", Items: []Attachment{}}}
		result := run(t, blobs, api, args)
		if result.Error == nil || result.Error.Class != effector.ClassInvalid || result.Error.Code != effector.CodeBadBlob {
			t.Fatalf("removed blob result = %#v", result)
		}
		if api.uploadCalls != 0 {
			t.Fatalf("removed blob caused %d uploads", api.uploadCalls)
		}
	})

	t.Run("Recreated object with different bytes is rejected", func(t *testing.T) {
		blobs := newMemoryBlobs()
		data := []byte("\x89PNG\r\n\x1a\noriginal")
		reference := MakeBlobRef(BlobBucket, "render/rewritten.png", "image/png", data)
		args := AttachArgs{Issue: "ITI-1", Name: "aegis-3f2a9c01d4e5b6a7-rewrite.png", Blob: reference}
		blobs.add(reference, data)
		api := &fakeYouTrack{attachments: AttachmentList{Outcome: "ok", Items: []Attachment{}}}
		// The reference survives but another upload replaced the object under
		// the same name: the digest no longer matches the stored bytes.
		replacement := []byte("\x89PNG\r\n\x1a\nother-bytes")
		blobs.objects[blobKey(BlobBucket, reference.Name)] = BlobObject{
			Ref:  MakeBlobRef(BlobBucket, reference.Name, "image/png", replacement),
			Data: replacement,
		}
		result := run(t, blobs, api, args)
		if result.Error == nil || result.Error.Class != effector.ClassInvalid || result.Error.Code != effector.CodeBadBlob {
			t.Fatalf("rewritten blob result = %#v", result)
		}
		if api.uploadCalls != 0 {
			t.Fatalf("rewritten blob caused %d uploads", api.uploadCalls)
		}
	})
}

// newAttachProcessor mirrors the production attach wiring (cmd/aegis
// v2_effector.go plus internal/effectors/youtrack operation.execute): the
// effector processor owns the sent marker machine and the handler runs the
// primitive AttachOperation against the YouTrack API and the blob store.
func newAttachProcessor(t *testing.T, api *fakeYouTrack, blobs *memoryBlobs, args AttachArgs) (*effector.Processor, *processorEffects, *processorPublisher) {
	t.Helper()
	effects, publisher := newProcessorEffects(), newProcessorPublisher()
	manifest := effector.OperationManifest{Class: effector.WriteNonIdempotent,
		ArgsSchema: map[string]any{"type": "object", "additionalProperties": true},
		Outcomes:   []string{"ok", "empty", "not_found"},
		Limits: effector.Limits{Concurrency: 2, MaxInFlight: 8, AttemptTimeout: 20 * time.Second,
			MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second,
			RepeatMax: 3, DeferMax: 3, LockMax: 10, RateKeys: []string{"youtrack.write"}},
		Reconcile: &effector.ReconcileSpec{Grace: 30 * time.Second}}
	attach := &AttachOperation{API: api, Blobs: blobs, Args: args}
	processor, err := effector.NewProcessor("youtrack", "attach", manifest, operationFuncs{
		ExecuteFunc: func(ctx context.Context, request effector.Request) effector.AttemptResult {
			return attachAttempt(ctx, attach)
		},
		ReconcileFunc: func(ctx context.Context, request effector.Request) effector.ReconcileResult {
			output, found, failure := attach.Reconcile(ctx)
			if failure != nil {
				return effector.ReconcileResult{Failure: effector.Failure(effector.ErrorClass(failure.Class), failure.Code)}
			}
			if found {
				return effector.ReconcileResult{Found: true, Output: output}
			}
			return effector.ReconcileResult{ReliableMiss: true}
		},
	}, effects, publisher, slogForPrimitive())
	if err != nil {
		t.Fatalf("NewProcessor: %v", err)
	}
	return processor, effects, publisher
}

func attachAttempt(ctx context.Context, attach *AttachOperation) effector.AttemptResult {
	if failure := attach.Validate(); failure != nil {
		return effector.AttemptResult{Failure: effector.Failure(effector.ErrorClass(failure.Class), failure.Code)}
	}
	output, found, failure := attach.Reconcile(ctx)
	if failure != nil {
		return effector.AttemptResult{Failure: effector.Failure(effector.ErrorClass(failure.Class), failure.Code)}
	}
	if found {
		return effector.AttemptResult{Output: output}
	}
	output, failure = attach.Send(ctx)
	if failure != nil {
		return effector.AttemptResult{Failure: effector.Failure(effector.ErrorClass(failure.Class), failure.Code)}
	}
	return effector.AttemptResult{Output: output}
}

func newAttachCommand(t *testing.T, args AttachArgs) effector.Command {
	t.Helper()
	// The identities the effect runtime derives for the call (EFR-11).
	cmdID, effectKey, err := effectrt.CommandIdentity("p1", "att.0", 1, "youtrack.attach",
		map[string]any{"issue": args.Issue, "name": args.Name})
	if err != nil {
		t.Fatal(err)
	}
	corr := "p1.att.0.1"
	return effector.Command{V: 1, Kind: "command", CmdID: cmdID, EffectKey: effectKey, Corr: corr,
		Target: "youtrack", Op: "attach", Caller: effector.Caller{Type: "ticket", PID: "p1", Slot: "att.0", Gen: 1, Depth: 1},
		ReplyTo:  "aegis.res.ticket",
		Args:     map[string]any{"issue": args.Issue, "name": args.Name, "blob": map[string]any{"bucket": args.Blob.Bucket, "name": args.Blob.Name, "size": args.Blob.Size, "sha256": args.Blob.SHA256, "content_type": args.Blob.ContentType}},
		IssuedAt: time.Now().Add(-time.Second), NotAfter: time.Now().Add(10 * time.Minute),
		Retry: effector.Retry{MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second}}
}

func mustEncodeAttachCommand(t *testing.T, command effector.Command) []byte {
	t.Helper()
	encoded, err := effector.EncodeCommand(command)
	if err != nil {
		t.Fatalf("EncodeCommand: %v", err)
	}
	return encoded
}
