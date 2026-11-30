package host

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
)

func TestHST3TypeSelectionPerHost(t *testing.T) {
	loaded := []Type{testType("link"), testType("context_alert"), testType("panel_render_attach"), testType("panel_resolve"), testType("ticket")}

	t.Run("dedicated_grafana_library_host", func(t *testing.T) {
		selected, err := SelectTypes(loaded, []string{"context_alert", "panel_render_attach", "panel_resolve"})
		if err != nil {
			t.Fatal(err)
		}
		names := make([]string, len(selected))
		mapper, _ := NewSubjectMapper(NormalMode)
		consumers := make([]string, len(selected))
		for i, definition := range selected {
			names[i] = definition.Name
			spec, err := ProcessConsumer(mapper, definition, config.HostTypeConfig{})
			if err != nil {
				t.Fatal(err)
			}
			consumers[i] = spec.Name
		}
		if !slices.Equal(names, []string{"context_alert", "panel_render_attach", "panel_resolve"}) {
			t.Fatalf("selected = %v", names)
		}
		if !slices.Equal(consumers, []string{"proc-context_alert", "proc-panel_render_attach", "proc-panel_resolve"}) {
			t.Fatalf("consumers = %v", consumers)
		}
		for _, forbidden := range []string{"proc-link", "proc-ticket"} {
			if slices.Contains(consumers, forbidden) {
				t.Fatalf("dedicated host fetched %s", forbidden)
			}
		}
	})

	t.Run("wildcard_defaults_to_every_loaded_type", func(t *testing.T) {
		for _, enable := range [][]string{nil, {"*"}} {
			selected, err := SelectTypes(loaded, enable)
			if err != nil || len(selected) != len(loaded) {
				t.Fatalf("SelectTypes(%v) len=%d err=%v", enable, len(selected), err)
			}
		}
	})

	t.Run("unloaded_duplicate_and_mixed_wildcard_stop_startup", func(t *testing.T) {
		for _, tc := range []struct {
			enable []string
			want   string
		}{{[]string{"missing"}, "not loaded"}, {[]string{"link", "link"}, "duplicate"}, {[]string{"*", "link"}, "mixes"}} {
			_, err := SelectTypes(loaded, tc.enable)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("SelectTypes(%v) error=%v, want %q", tc.enable, err, tc.want)
			}
		}
	})
}

func TestHST2ConsumerConstruction(t *testing.T) {
	t.Run("efr19_defaults_and_separate_local_and_global_bounds", func(t *testing.T) {
		mapper, _ := NewSubjectMapper(NormalMode)
		definition := testType("enrich")
		spec, err := ProcessConsumer(mapper, definition, config.HostTypeConfig{})
		if err != nil {
			t.Fatal(err)
		}
		if spec.Name != "proc-enrich" || spec.AckWait != 30*time.Second || spec.MaxDeliver != 20 || spec.Concurrency != 4 || spec.MaxAckPending != 32 {
			t.Fatalf("consumer spec = %+v", spec)
		}
		for _, subject := range []string{"aegis.start.enrich", "aegis.res.enrich", "aegis.wait.enrich", "aegis.timer.enrich", "aegis.sig.enrich"} {
			if !slices.Contains(spec.Subjects, subject) {
				t.Errorf("filters %v omit %s", spec.Subjects, subject)
			}
		}
		if spec.DeadLetterSubject != "aegis.dlq.proc.enrich" {
			t.Fatalf("DLQ = %q", spec.DeadLetterSubject)
		}
	})

	t.Run("four_hosts_share_one_durable_and_consumer_wide_limit", func(t *testing.T) {
		mapper, _ := NewSubjectMapper(NormalMode)
		definition := testType("link")
		var names []string
		for range 4 {
			spec, err := ProcessConsumer(mapper, definition, config.HostTypeConfig{Concurrency: 16, MaxInFlight: 32})
			if err != nil {
				t.Fatal(err)
			}
			names = append(names, spec.Name)
			if spec.Concurrency != 16 || spec.MaxAckPending != 32 {
				t.Fatalf("host bounds = local %d global %d", spec.Concurrency, spec.MaxAckPending)
			}
		}
		if !slices.Equal(names, []string{"proc-link", "proc-link", "proc-link", "proc-link"}) {
			t.Fatalf("durable names = %v", names)
		}
	})

	t.Run("invalid_bounds_are_rejected", func(t *testing.T) {
		mapper, _ := NewSubjectMapper(NormalMode)
		for _, tuning := range []config.HostTypeConfig{{Concurrency: 33, MaxInFlight: 32}, {Concurrency: 1, MaxInFlight: 257}, {Concurrency: -1, MaxInFlight: 32}} {
			if _, err := ProcessConsumer(mapper, testType("link"), tuning); err == nil {
				t.Errorf("bounds %+v accepted", tuning)
			}
		}
	})
}
