package reconcile

import (
	"strings"
	"testing"
	"time"
)

func TestSettingsDefaultsAndStrictDecoding(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		settings, err := ParseSettings([]byte("{}\n"))
		if err != nil {
			t.Fatal(err)
		}
		if settings.Cron != DefaultCron || settings.OnStart || settings.MinInterval != 10*time.Minute || settings.Lookback != 14*24*time.Hour || settings.Grace != 30*time.Minute || settings.MaxRun != 15*time.Minute || settings.MaxFindings != 500 || settings.MaxYTCalls != 200 || settings.ReportEmpty {
			t.Fatalf("wrong defaults: %+v", settings)
		}
		if strings.Join(settings.UnresolvedStates, ",") != "Open,In Progress" {
			t.Fatalf("wrong unresolved states: %v", settings.UnresolvedStates)
		}
	})

	t.Run("configured values", func(t *testing.T) {
		settings, err := ParseSettings([]byte("cron: '*/5 * * * *'\non_start: true\nmin_interval: 2m\nlookback: 48h\ngrace: 0s\nmax_run: 20m\nmax_findings: 25\nmax_yt_calls: 9\nreport:\n  issue: SRE-1\nreport_empty: true\nunresolved_states: [Open]\n"))
		if err != nil {
			t.Fatal(err)
		}
		if !settings.OnStart || !settings.ReportEmpty || settings.MinInterval != 2*time.Minute || settings.Lookback != 48*time.Hour || settings.Grace != 0 || settings.MaxRun != 20*time.Minute || settings.MaxFindings != 25 || settings.MaxYTCalls != 9 || settings.Report.Issue != "SRE-1" {
			t.Fatalf("configured values not retained: %+v", settings)
		}
	})

	for _, test := range []struct {
		name string
		yaml string
		want string
	}{
		{name: "empty unresolved states", yaml: "unresolved_states: []\n", want: "must not be empty"},
		{name: "obsolete repair switch", yaml: "repair_enabled: true\n", want: "field repair_enabled not found"},
		{name: "obsolete repair categories", yaml: "repair:\n  categories: [sent_no_done]\n", want: "field repair not found"},
		{name: "unknown key", yaml: "unexpected: true\n", want: "field unexpected not found"},
		{name: "multiple documents", yaml: "{}\n---\n{}\n", want: "multiple YAML documents"},
		{name: "empty state", yaml: "unresolved_states: ['']\n", want: "invalid state"},
		{name: "duplicate state", yaml: "unresolved_states: [Open, Open]\n", want: "duplicate"},
		{name: "bad min interval", yaml: "min_interval: 0s\n", want: "min_interval"},
		{name: "bad lookback", yaml: "lookback: never\n", want: "lookback"},
		{name: "negative grace", yaml: "grace: -1s\n", want: "grace"},
		{name: "bad max run", yaml: "max_run: 25h\n", want: "max_run"},
		{name: "too many findings", yaml: "max_findings: 501\n", want: "max_findings"},
		{name: "negative yt calls", yaml: "max_yt_calls: -1\n", want: "max_yt_calls"},
		{name: "report newline", yaml: "report:\n  issue: \"SRE-1\\nSRE-2\"\n", want: "report.issue"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := ParseSettings([]byte(test.yaml))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("expected error containing %q, got %v", test.want, err)
			}
		})
	}
}

func TestCronPeriodValidation(t *testing.T) {
	for _, expression := range []string{
		"17 */6 * * *",
		"* * * * *",
		"0 0 * * *",
		"0 0 1,6,11,16,21,26,31 * *",
		"0 0 */5 * *",
		"0 0 29 2 *",
	} {
		t.Run("accept "+expression, func(t *testing.T) {
			// The leap-day-only schedule is intentionally invalid; all other
			// expressions have no adjacent occurrences more than five days apart.
			if expression == "0 0 29 2 *" {
				if err := ValidateCron(expression); err == nil {
					t.Fatal("expected a sparse cron schedule to be rejected")
				}
				return
			}
			if err := ValidateCron(expression); err != nil {
				t.Fatalf("ValidateCron(%q): %v", expression, err)
			}
		})
	}
	for _, expression := range []string{
		"0 0 1 1 *",
		"0 0 1 * *",
		"0 0 * * 0",
		"0 0 * * 1",
		"0 0 1,6,11,16,21,26 * *",
		"0 0 */6 * *",
		"bad",
		"*/0 * * * *",
		"60 * * * *",
		"0 24 * * *",
		"0 0 32 * *",
		"0 0 * 13 *",
		"0 0 * * 8",
		"0 0 1--2 * *",
	} {
		t.Run("reject "+expression, func(t *testing.T) {
			if err := ValidateCron(expression); err == nil {
				t.Fatalf("ValidateCron(%q) unexpectedly succeeded", expression)
			}
		})
	}
}
