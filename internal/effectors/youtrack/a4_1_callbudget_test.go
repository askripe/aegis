package youtrack

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/testyt"
)

// overrideCallBudgetTable replaces the per-call table New checks and installs
// for the rest of the test (YTE-12, F-668, F-936).
func overrideCallBudgetTable(t *testing.T, table func(target, op string, lockHeld bool) time.Duration) {
	t.Helper()
	previous := callBudgetTable
	callBudgetTable = table
	t.Cleanup(func() { callBudgetTable = previous })
}

// shortRowTable answers the given bound for one call kind and the production
// bound for every other row.
func shortRowTable(kind string, bound time.Duration) func(target, op string, lockHeld bool) time.Duration {
	return func(target, op string, lockHeld bool) time.Duration {
		if target == "youtrack" && op == kind {
			return bound
		}
		return primitive.CallBudget(target, op, lockHeld)
	}
}

// TestF668YouTrackCallsTakeTheCheckedTable proves owner answer E-56 to F-668,
// option c': every YouTrack upstream call takes its bound from the table that
// New checks at start, not from a literal at the call site. A row shortened to
// 150 ms makes a call of that kind against a server that answers after 3 s end
// with timeout well before the production bound (10 s or 20 s).
func TestF668YouTrackCallsTakeTheCheckedTable(t *testing.T) {
	const short = 150 * time.Millisecond
	slow := testyt.Answer{Delay: 3 * time.Second, Body: "[]"}
	calls := []struct {
		name string
		kind string
		path string
		call func(e *Effector) *effector.Error
		// want is the failure of a call that ends at its bound; OwnLogin maps
		// every non-401 failure to own_user_unknown.
		want effector.ErrorClass
	}{
		{name: "Generic GET is a read", kind: primitive.YouTrackReadCall, path: "/api/issues/ITI-1",
			call: func(e *Effector) *effector.Error {
				_, failure := e.do(context.Background(), http.MethodGet, "/api/issues/ITI-1", "/api/issues/{issue}", nil, nil)
				return failure
			}},
		{name: "Generic POST is a write", kind: primitive.YouTrackWriteCall, path: "/api/issues/ITI-1",
			call: func(e *Effector) *effector.Error {
				_, failure := e.do(context.Background(), http.MethodPost, "/api/issues/ITI-1", "/api/issues/{issue}", nil, map[string]any{})
				return failure
			}},
		{name: "Field check is a read", kind: primitive.YouTrackReadCall, path: fieldCheckPath("ITI"),
			call: func(e *Effector) *effector.Error {
				_, failure := e.legacy.CheckAegisID(context.Background(), "ITI")
				return convertError(failure)
			}},
		{name: "Own user is a read", kind: primitive.YouTrackReadCall, path: uri("/api/users/me", map[string][]string{"fields": {"login"}}),
			call: func(e *Effector) *effector.Error {
				e.legacy.SetOwnLogin("")
				_, failure := e.legacy.OwnLogin(context.Background())
				return convertError(failure)
			}, want: effector.ClassTransient},
		{name: "Comment post is a write", kind: primitive.YouTrackWriteCall,
			path: uri("/api/issues/ITI-1/comments", map[string][]string{"fields": {"id,text,created,deleted,author(login)"}}),
			call: func(e *Effector) *effector.Error {
				_, failure := e.legacy.PostComment(context.Background(), "ITI-1", "text")
				return convertError(failure)
			}},
		{name: "Attachment upload is an attach", kind: primitive.YouTrackAttachCall,
			path: uri("/api/issues/ITI-1/attachments", map[string][]string{"fields": {"id,name,size,mimeType,removed,author(login)"}}),
			call: func(e *Effector) *effector.Error {
				_, failure := e.legacy.UploadAttachment(context.Background(), "ITI-1", "panel.png", []byte("png"))
				return convertError(failure)
			}},
	}
	for _, call := range calls {
		t.Run(call.name, func(t *testing.T) {
			overrideCallBudgetTable(t, shortRowTable(call.kind, short))
			rig := newTestRig(t)
			rig.server.Set(call.path, slow)
			e := rig.effector(t)
			started := time.Now()
			failure := call.call(e)
			elapsed := time.Since(started)
			want := call.want
			if want == "" {
				want = effector.ClassTimeout
			}
			if failure == nil || failure.Class != want {
				t.Fatalf("failure = %#v, want %s at the %s row", failure, want, call.kind)
			}
			if elapsed > 2*time.Second {
				t.Fatalf("call took %s, want about %s (the %s row of the checked table)", elapsed, short, call.kind)
			}
			if got := len(rig.server.RequestsOf(call.path)); got != 1 {
				t.Fatalf("requests of %s = %d, want 1", call.path, got)
			}
		})
	}

	t.Run("Processor wait bound reads the same table", func(t *testing.T) {
		overrideCallBudgetTable(t, func(target, op string, lockHeld bool) time.Duration {
			switch op {
			case primitive.YouTrackReadCall:
				return 3 * time.Second
			case primitive.YouTrackWriteCall:
				return 4 * time.Second
			case primitive.YouTrackAttachCall:
				return 5 * time.Second
			}
			return primitive.CallBudget(target, op, lockHeld)
		})
		rig := newTestRig(t)
		e := rig.effector(t)
		for op, want := range map[string]time.Duration{"get_issue": 3 * time.Second, "comment": 4 * time.Second,
			"create_issue": 4 * time.Second, "attach": 5 * time.Second} {
			if got := rig.processor(t, e, op).callBound(); got != want {
				t.Fatalf("%s callBound = %s, want %s", op, got, want)
			}
		}
	})

	t.Run("Production rows keep the PRIM-13 values", func(t *testing.T) {
		for kind, want := range map[string]time.Duration{primitive.YouTrackReadCall: 10 * time.Second,
			primitive.YouTrackWriteCall: 10 * time.Second, primitive.YouTrackAttachCall: 20 * time.Second} {
			if got := primitive.YouTrackCallBound(kind); got != want {
				t.Fatalf("%s bound = %s, want %s", kind, got, want)
			}
		}
	})
}

// TestYTE_12_NewRejectsOversizedLockHeldCallBudget proves that New runs the
// YTE-12 check on the table it installs (F-936): a 25 s row of any YouTrack
// call kind stops the effector at construction.
func TestYTE_12_NewRejectsOversizedLockHeldCallBudget(t *testing.T) {
	for _, kind := range primitive.YouTrackCallKinds {
		t.Run(kind, func(t *testing.T) {
			overrideCallBudgetTable(t, shortRowTable(kind, 25*time.Second))
			rig := newTestRig(t)
			_, err := New(rig.config())
			if err == nil || !strings.Contains(err.Error(), kind) || !strings.Contains(err.Error(), "25s") {
				t.Fatalf("New error = %v, want the %s row refused at 25s", err, kind)
			}
		})
	}
	t.Run("Production table accepted", func(t *testing.T) {
		rig := newTestRig(t)
		if _, err := New(rig.config()); err != nil {
			t.Fatalf("New with the production table: %v", err)
		}
	})
}

// TestYTE_12_LockHeldCallBudgetIgnoresReadOperations proves the scope of the
// check (F-936): it asks the table only for the YouTrack call kinds, never for
// an operation name, so a 25 s answer for the read operation get_issue (which
// holds no lock) does not stop the effector.
func TestYTE_12_LockHeldCallBudgetIgnoresReadOperations(t *testing.T) {
	var asked []string
	err := validateLockHeldCallBudgets(func(target, op string, lockHeld bool) time.Duration {
		asked = append(asked, op)
		if op == "get_issue" {
			return 25 * time.Second
		}
		return 10 * time.Second
	})
	if err != nil {
		t.Fatalf("validate = %v, want nil", err)
	}
	if strings.Join(asked, ",") != strings.Join(primitive.YouTrackCallKinds, ",") {
		t.Fatalf("asked rows = %v, want exactly %v", asked, primitive.YouTrackCallKinds)
	}
}
