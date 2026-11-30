package aggregate

import (
	"os"
	"strings"
	"testing"
	"time"
)

func validFamilyYAML() string {
	return "sink: {target: youtrack, op: comment}\n" +
		"mode: window\nwindow: 10s\nmin_gap: 0s\nmax_items: 20\nmax_bytes: 16384\n" +
		"max_wait: 10m\ncompose: agg_compose_comment\nreply: delivered\nrearms: 2\n"
}

func TestAggregatePureSettingsValidation(t *testing.T) {
	raw, err := os.ReadFile("../../../procedures/settings/aggregate.yaml")
	if err != nil {
		t.Fatal(err)
	}
	settings, err := ParseSettings(raw, func(target, op string) bool { return true })
	if err != nil {
		t.Fatal(err)
	}
	if len(settings.Families) != 3 || len(settings.Rejected) != 0 {
		t.Fatalf("default settings: %#v", settings)
	}
	if got := settings.Families["yt_repeat"]; got.Window != 30*time.Second || got.MinGap != 0 || got.MaxItems != 20 || got.Compose != ComposeComment || got.Append == nil || got.Append.MaxOwnComments != 3 || got.Append.Keep != 1 {
		t.Fatalf("yt_repeat defaults: %#v", got)
	}
	if got := settings.Families["yt_slices"]; got.Window != 10*time.Second || got.Compose != ComposePrepared || got.Append != nil || got.Reply != "delivered" {
		t.Fatalf("yt_slices defaults: %#v", got)
	}
	if got := settings.Families["render_coalesce"]; got.Mode != "coalesce" || got.Window != 10*time.Second || got.MaxItems != 50 || got.Compose != ComposeComment || got.Sink.Op != "render_panel" {
		t.Fatalf("render_coalesce defaults: %#v", got)
	}

	t.Run("defaults_applied", func(t *testing.T) {
		text := "families:\n  custom:\n    sink: {target: youtrack, op: comment}\n    mode: window\n    compose: agg_compose_comment\n    reply: accepted\n"
		parsed, err := ParseSettings([]byte(text), nil)
		if err != nil {
			t.Fatal(err)
		}
		got := parsed.Families["custom"]
		if got.Window != 10*time.Second || got.MinGap != 0 || got.MaxItems != 20 || got.MaxBytes != 16384 || got.MaxWait != 10*time.Minute || got.Rearms != 2 {
			t.Fatalf("defaults not applied: %#v", got)
		}
	})

	t.Run("unknown_sink_rejects_only_its_family", func(t *testing.T) {
		parsed, err := ParseSettings(raw, func(target, op string) bool { return target != "grafana" })
		if err != nil {
			t.Fatal(err)
		}
		if _, present := parsed.Families["render_coalesce"]; present || parsed.Rejected["render_coalesce"] != "unknown_family" {
			t.Fatalf("unknown Grafana family was not rejected: %#v", parsed)
		}
		if _, present := parsed.Families["yt_slices"]; !present {
			t.Fatal("unrelated YouTrack family was disabled")
		}
	})

	invalid := map[string]string{
		"window_zero":       "window: 0s",
		"window_too_long":   "window: 11m",
		"gap_negative":      "min_gap: -1s",
		"gap_too_long":      "min_gap: 11m",
		"items_zero":        "max_items: 0",
		"items_too_many":    "max_items: 51",
		"bytes_zero":        "max_bytes: 0",
		"bytes_too_many":    "max_bytes: 16385",
		"wait_too_short":    "max_wait: 5s",
		"wait_too_long":     "max_wait: 2h",
		"compose_unknown":   "compose: other",
		"reply_unknown":     "reply: eventually",
		"rearms_negative":   "rearms: -1",
		"rearms_too_many":   "rearms: 6",
		"telegram":          "sink: {target: telegram, op: send_message}",
		"unknown_sink":      "sink: {target: other, op: write}",
		"coalesce_youtrack": "sink: {target: youtrack, op: comment}\nmode: coalesce",
		"append_zero":       "append: {max_own_comments: 0, keep: 1}",
		"append_keep_zero":  "append: {max_own_comments: 3, keep: 0}",
		"append_keep_large": "append: {max_own_comments: 3, keep: 4}",
		"append_too_many":   "append: {max_own_comments: 21, keep: 1}",
		"unknown_field":     "unexpected: true",
	}
	for name, override := range invalid {
		t.Run(name, func(t *testing.T) {
			family := validFamilyYAML()
			lines := strings.Split(family, "\n")
			overrideLines := strings.Split(override, "\n")
			for _, line := range overrideLines {
				key := strings.SplitN(line, ":", 2)[0]
				kept := lines[:0]
				for _, old := range lines {
					if strings.SplitN(old, ":", 2)[0] != key {
						kept = append(kept, old)
					}
				}
				lines = append(kept, line)
			}
			text := "families:\n  custom:\n"
			for _, line := range lines {
				if line != "" {
					text += "    " + line + "\n"
				}
			}
			if _, err := ParseSettings([]byte(text), nil); err == nil {
				t.Fatalf("invalid settings accepted:\n%s", text)
			}
		})
	}
}
