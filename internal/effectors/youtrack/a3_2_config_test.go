package youtrack

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectors/primitive"
)

func TestPRIM_20_YouTrackReadPreflight(t *testing.T) {
	tests := []struct {
		name          string
		issue         string
		answer        string
		status        int
		want          primitive.CheckReport
		wantReadCalls int
	}{
		{name: "Key absent", want: primitive.CheckReport{State: primitive.CheckNotConfigured}},
		{name: "List ok", issue: "SRE-123", answer: "[]", status: http.StatusOK,
			want: primitive.CheckReport{State: primitive.CheckPassed}, wantReadCalls: 1},
		{name: "List 404", issue: "SRE-123", answer: `{}`, status: http.StatusNotFound,
			want: primitive.CheckReport{State: primitive.CheckFailed, Reason: "not_found"}, wantReadCalls: 1},
		// F-937: an API failure of the attachment list reports its code.
		{name: "List 500", issue: "SRE-123", answer: `{}`, status: http.StatusInternalServerError,
			want: primitive.CheckReport{State: primitive.CheckFailed, Reason: primitive.CodeHTTP5xx}, wantReadCalls: 1},
		{name: "List 401", issue: "SRE-123", answer: `{}`, status: http.StatusUnauthorized,
			want: primitive.CheckReport{State: primitive.CheckFailed, Reason: primitive.CodeHTTP401}, wantReadCalls: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rig := newTestRig(t)
			path := attachmentsPath("SRE-123", 0)
			if test.issue != "" {
				rig.server.Set(path, testAnswerWithStatus(test.status, test.answer))
			}
			e := rig.effector(t, func(cfg *Config) {
				cfg.Projects = nil
				cfg.PreflightIssue = test.issue
			})
			reports := e.Preflight(context.Background())
			if got := reports["read"]; got != test.want {
				t.Fatalf("read report = %#v, want %#v", got, test.want)
			}
			if got := len(rig.server.RequestsOf(path)); got != test.wantReadCalls {
				t.Fatalf("attachment-list calls = %d, want %d", got, test.wantReadCalls)
			}
		})
	}
}

// TestYTE_12_LockHeldCallBudgetValidation asks the table for the uncut row
// (lockHeld false): the check sees a row above 20 s before the lock-held cut
// of CallBudget (P-97, F-1072).
func TestYTE_12_LockHeldCallBudgetValidation(t *testing.T) {
	t.Run("Current production budgets accepted", func(t *testing.T) {
		if err := validateLockHeldCallBudgets(primitive.CallBudget); err != nil {
			t.Fatalf("current lock-held call budgets refused: %v", err)
		}
	})

	t.Run("Twenty-second boundary accepted", func(t *testing.T) {
		err := validateLockHeldCallBudgets(func(target, op string, lockHeld bool) time.Duration {
			if target != "youtrack" || op == "" || lockHeld {
				t.Fatalf("budget query = %q/%q lockHeld=%t", target, op, lockHeld)
			}
			return 20 * time.Second
		})
		if err != nil {
			t.Fatalf("20-second lock-held call budget refused: %v", err)
		}
	})

	for _, kind := range primitive.YouTrackCallKinds {
		t.Run(kind+" 25 seconds refused", func(t *testing.T) {
			err := validateLockHeldCallBudgets(func(target, op string, lockHeld bool) time.Duration {
				if target != "youtrack" || lockHeld {
					t.Fatalf("budget query = %q/%q lockHeld=%t", target, op, lockHeld)
				}
				if op == kind {
					return 25 * time.Second
				}
				return 10 * time.Second
			})
			if err == nil || !strings.Contains(err.Error(), kind) || !strings.Contains(err.Error(), "25s") || !strings.Contains(err.Error(), "20s") {
				t.Fatalf("25-second lock-held call budget error = %v, want call kind and both bounds", err)
			}
		})
	}
}

func TestYTE_19_EmptyConfiguredProjects(t *testing.T) {
	t.Run("No configured project", func(t *testing.T) {
		rig := newTestRig(t)
		marker := validMarker()
		rig.server.Set(fieldCheckPath("ITI"), testAnswer(`[{"field":{"name":"Aegis ID"}}]`))
		setCreateDefaults(t, rig, marker, testAnswer(`{"id":"2-77","idReadable":"ITI-77"}`))
		e := rig.effector(t, func(cfg *Config) { cfg.Projects = nil })
		e.Preflight(context.Background())
		if got := e.Manifest().Gates["aegis_id_field"]; got != "open" {
			t.Fatalf("empty-project gate = %q, want open", got)
		}
		output := requireOK(t, executeOperation(t, e, rig.command(t, "create_issue", 1, createArgsForTest(marker))))
		if output["issue"] != "ITI-77" || output["reused"] != false {
			t.Fatalf("create output = %#v, want a newly served ITI-77", output)
		}
		if got := len(rig.server.RequestsOf(fieldCheckPath("ITI"))); got != 1 {
			t.Fatalf("first-create field checks = %d, want 1", got)
		}
		postPath := uri("/api/issues", map[string][]string{"fields": {"id,idReadable"}})
		if got := len(rig.server.RequestsOf(postPath)); got != 1 {
			t.Fatalf("create posts = %d, want 1", got)
		}
	})
}
