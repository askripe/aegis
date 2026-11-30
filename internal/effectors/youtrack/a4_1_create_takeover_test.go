package youtrack

import (
	"context"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/testyt"
)

// exhaustOwnerRepeatBudget drives the owner command of lostCreateProcessor
// until it ends failed permanent write_not_confirmed after four lost creates,
// keeping its sent, done and intent records (YTE-8).
func exhaustOwnerRepeatBudget(t *testing.T, rig *testRig, processor *Processor, cmd effector.Command) {
	t.Helper()
	if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
		t.Fatal(err)
	}
	deliveryNumber := uint64(1)
	for send := 1; send <= 4; send++ {
		for miss := 0; miss < 2; miss++ {
			*rig.now = rig.now.Add(10 * time.Second)
			deliveryNumber++
			if err := processor.Handle(context.Background(), rig.delivery(t, cmd, deliveryNumber)); err != nil {
				t.Fatal(err)
			}
		}
	}
	results := rig.pub.results(t)
	if len(results) != 1 || results[0].Error == nil || results[0].Error.Code != effector.CodeWriteNotConfirmed {
		t.Fatalf("owner result = %#v, want write_not_confirmed", results)
	}
	if !rig.effects.exists("done."+cmd.CmdID) || !rig.effects.exists("sent."+cmd.CmdID) {
		t.Fatal("owner records were not kept after write_not_confirmed")
	}
}

func resultOf(t *testing.T, rig *testRig, cmdID string) []effector.Result {
	t.Helper()
	var out []effector.Result
	for _, result := range rig.pub.results(t) {
		if result.CmdID == cmdID {
			out = append(out, result)
		}
	}
	return out
}

// TestF943LaterCommandCreatesAfterOwnerFinished proves F-943 and F-944: after
// the intent's owner ended write_not_confirmed (its sent, done and intent
// kept), a later create_issue with the same marker takes the intent over,
// searches, creates and finishes ok (YTE-8, YTE-22, TKM-15 «Recreate after
// write_not_confirmed uses the same marker»), and a command that shared the
// marker during the owner's flight does the same on its next delivery.
func TestF943LaterCommandCreatesAfterOwnerFinished(t *testing.T) {
	postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})

	t.Run("Recreate after write_not_confirmed creates", func(t *testing.T) {
		rig, _, processor, owner, marker := lostCreateProcessor(t, 3)
		exhaustOwnerRepeatBudget(t, rig, processor, owner)
		rig.server.Set(postPath, testyt.Answer{Body: `{"id":"2-78","idReadable":"ITI-78"}`})
		recreate := rig.command(t, "create_issue", 2, createArgsForTest(marker))
		delivery := rig.delivery(t, recreate, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		results := resultOf(t, rig, recreate.CmdID)
		if len(results) != 1 || results[0].Status != effector.StatusOK {
			t.Fatalf("recreate results = %#v, want one ok", results)
		}
		if got := len(rig.server.RequestsOf(postPath)); got != 5 {
			t.Fatalf("create sends = %d, want 5 (four lost by the owner, one by the recreate)", got)
		}
		intent, _, found, failure := rig.effectorFor(t, processor).getIntent(context.Background(), marker)
		if failure != nil || !found || intent.CmdID != recreate.CmdID || intent.Issue == nil || intent.Issue.Issue != "ITI-78" {
			t.Fatalf("intent = %#v found=%t failure=%#v, want owned by the recreate with ITI-78", intent, found, failure)
		}
	})

	t.Run("Command sharing the marker in flight creates after takeover", func(t *testing.T) {
		rig, _, processor, owner, marker := lostCreateProcessor(t, 3)
		if err := processor.Handle(context.Background(), rig.delivery(t, owner, 1)); err != nil {
			t.Fatal(err)
		}
		shared := rig.command(t, "create_issue", 2, createArgsForTest(marker))
		waiting := rig.delivery(t, shared, 1)
		if err := processor.Handle(context.Background(), waiting); err != nil {
			t.Fatal(err)
		}
		if _, _, naks := waiting.state(); len(naks) != 1 || len(resultOf(t, rig, shared.CmdID)) != 0 {
			t.Fatalf("shared command during the owner's flight: naks=%v results=%#v, want one NAK and no result", naks, resultOf(t, rig, shared.CmdID))
		}
		deliveryNumber := uint64(1)
		for send := 1; send <= 4; send++ {
			for miss := 0; miss < 2; miss++ {
				*rig.now = rig.now.Add(10 * time.Second)
				deliveryNumber++
				if err := processor.Handle(context.Background(), rig.delivery(t, owner, deliveryNumber)); err != nil {
					t.Fatal(err)
				}
			}
		}
		if results := resultOf(t, rig, owner.CmdID); len(results) != 1 || results[0].Error == nil || results[0].Error.Code != effector.CodeWriteNotConfirmed {
			t.Fatalf("owner result = %#v, want write_not_confirmed", results)
		}
		rig.server.Set(postPath, testyt.Answer{Body: `{"id":"2-79","idReadable":"ITI-79"}`})
		if err := processor.Handle(context.Background(), rig.delivery(t, shared, 2)); err != nil {
			t.Fatal(err)
		}
		results := resultOf(t, rig, shared.CmdID)
		if len(results) != 1 || results[0].Status != effector.StatusOK {
			t.Fatalf("shared command results = %#v, want one ok after the takeover", results)
		}
	})
}

func (r *testRig) effectorFor(t *testing.T, processor *Processor) *Effector {
	t.Helper()
	return processor.effector
}
