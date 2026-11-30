package ticket

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effectrt"
	"gopkg.in/yaml.v3"
)

func TestSettingsDefaultsAndClosedSchema(t *testing.T) {
	settings, err := ParseSettings([]byte("project: SRE\n"))
	if err != nil {
		t.Fatal(err)
	}
	if settings.Project != "SRE" || settings.CreateDeadline != "10m" || settings.CreateRetryAfter != "2m" || *settings.CreateRetries != 3 || *settings.MaxCommentParts != 4 || settings.Poll.Every != "1h" || settings.Poll.When != "true" {
		t.Fatalf("defaults not applied: %+v", settings)
	}
	if settings.Fields == nil || len(settings.Fields) != 0 {
		t.Fatalf("fields default = %#v", settings.Fields)
	}
	settings.Fields["Team"] = "SRE"
	mapped := settings.Map()
	if mapped["create_retry_after"] != "2m" || mapped["poll"].(map[string]any)["when"] != "true" {
		t.Fatalf("unexpected CEL settings map: %#v", mapped)
	}
	settings.Fields["Team"] = "other"
	if got := mapped["fields"].(map[string]string)["Team"]; got != "SRE" {
		t.Fatalf("Map aliases the original fields map: %q", got)
	}
}

func TestSettingsValidationMatrix(t *testing.T) {
	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{name: "full valid", yaml: "project: SRE\nfields: {Team: SRE}\ncreate_deadline: 8m\ncreate_retry_after: 10s\ncreate_retries: 0\nmax_comment_parts: 8\npoll: {every: 5m, when: 'data.ticket != \"\" && now >= timestamp(\"2026-01-01T00:00:00Z\")'}\n"},
		{name: "bad part limit", yaml: "project: SRE\nmax_comment_parts: 20\n", wantErr: "max_comment_parts"},
		{name: "zero parts", yaml: "project: SRE\nmax_comment_parts: 0\n", wantErr: "max_comment_parts"},
		{name: "bad retries", yaml: "project: SRE\ncreate_retries: 11\n", wantErr: "create_retries"},
		{name: "negative retries", yaml: "project: SRE\ncreate_retries: -1\n", wantErr: "create_retries"},
		{name: "short retry", yaml: "project: SRE\ncreate_retry_after: 9s\n", wantErr: "create_retry_after"},
		{name: "long retry", yaml: "project: SRE\ncreate_retry_after: 31m\n", wantErr: "create_retry_after"},
		{name: "short poll", yaml: "project: SRE\npoll: {every: 4m}\n", wantErr: "poll.every"},
		{name: "long poll", yaml: "project: SRE\npoll: {every: 25h}\n", wantErr: "poll.every"},
		{name: "bad deadline", yaml: "project: SRE\ncreate_deadline: 0s\n", wantErr: "create_deadline"},
		{name: "bad poll expression", yaml: "project: SRE\npoll: {when: 'data.'}\n", wantErr: "poll.when"},
		{name: "forbidden clock", yaml: "project: SRE\npoll: {when: 'now() > event.at'}\n", wantErr: "poll.when"},
		{name: "unknown top field", yaml: "project: SRE\nfind_retry: 1m\n", wantErr: "find_retry"},
		{name: "unknown find spacing", yaml: "project: SRE\nfind_spacing: 1m\n", wantErr: "find_spacing"},
		{name: "unknown poll field", yaml: "project: SRE\npoll: {interval: 1h}\n", wantErr: "interval"},
		{name: "missing project", yaml: "create_retries: 3\n", wantErr: "project"},
		{name: "multiple documents", yaml: "project: SRE\n---\nproject: OPS\n", wantErr: "multiple YAML documents"},
		{name: "malformed second document", yaml: "project: SRE\n---\n[\n", wantErr: "ticket settings"},
		{name: "schema keyword is not a settings member", yaml: "project: SRE\ntype: object\n", wantErr: "field type not found"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			settings, err := ParseSettings([]byte(tt.yaml))
			if tt.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
				if settings.CreateRetryAfter != "10s" || *settings.MaxCommentParts != 8 || settings.Poll.Every != "5m" {
					t.Fatalf("valid values not preserved: %+v", settings)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want member %q", err, tt.wantErr)
			}
		})
	}
}

func TestSettingsDurationBounds(t *testing.T) {
	for _, tt := range []struct {
		text string
		min  time.Duration
		max  time.Duration
		ok   bool
	}{
		{text: "10s", min: 10 * time.Second, max: 30 * time.Minute, ok: true},
		{text: "30m", min: 10 * time.Second, max: 30 * time.Minute, ok: true},
		{text: "5m", min: 5 * time.Minute, max: 24 * time.Hour, ok: true},
		{text: "24h", min: 5 * time.Minute, max: 24 * time.Hour, ok: true},
		{text: "garbage", min: 5 * time.Minute, max: 24 * time.Hour, ok: false},
	} {
		err := validateDuration("test", tt.text, tt.min, tt.max)
		if (err == nil) != tt.ok {
			t.Fatalf("validateDuration(%q) error = %v, want ok %v", tt.text, err, tt.ok)
		}
	}
}

func TestCompilePollWhenUsesThePredicateRoots(t *testing.T) {
	if err := CompilePollWhen(`data.now == "now" && now > timestamp("2026-01-01T00:00:00Z")`); err != nil {
		t.Fatalf("valid record member and root time were not preserved: %v", err)
	}
	if err := CompilePollWhen(`now()`); err == nil {
		t.Fatal("clock function was accepted")
	}
}

func TestSettingsSchemaIsValidAndIndependent(t *testing.T) {
	var value any
	if err := json.Unmarshal([]byte(SettingsSchema), &value); err != nil {
		t.Fatalf("ticket settings schema: %v", err)
	}
	first := DefaultSettings()
	second := DefaultSettings()
	*first.CreateRetries = 9
	first.Fields["x"] = "y"
	if *second.CreateRetries != 3 || len(second.Fields) != 0 {
		t.Fatal("default settings share mutable state")
	}
	if reflect.DeepEqual(first, second) {
		t.Fatal("test did not mutate the first settings value")
	}
}

func TestTKM_12_ShippedSettingsAreValuesWithASeparateSchema(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", "settings", "ticket.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := yaml.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	for _, keyword := range []string{"type", "properties", "required", "additionalProperties"} {
		if _, exists := document[keyword]; exists {
			t.Fatalf("shipped settings carry the schema keyword %q: %v", keyword, document)
		}
	}
	if _, err := ParseSettings(raw); err != nil {
		t.Fatalf("shipped settings rejected by the domain validator: %v", err)
	}
	shipped, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", "settings", "ticket.schema.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fromFile, fromCode any
	if err := json.Unmarshal(shipped, &fromFile); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(SettingsSchema), &fromCode); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(fromFile, fromCode) {
		t.Fatal("procedures/settings/ticket.schema.json differs from SettingsSchema")
	}
	process, err := os.ReadFile(filepath.Join("..", "..", "..", "procedures", "processes", "ticket.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	def, err := effectrt.ParseDefinition(process, "ticket.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if def.SettingsRef == nil || def.SettingsRef.File != "ticket.yaml" || def.SettingsRef.Schema != "ticket.schema.json" {
		t.Fatalf("ticket settings reference = %+v", def.SettingsRef)
	}
}

func TestTKM_12_ValidateLoadedSettings(t *testing.T) {
	t.Run("Defaults are materialized in place", func(t *testing.T) {
		document := map[string]any{"project": "SRE"}
		if err := ValidateLoadedSettings(document); err != nil {
			t.Fatal(err)
		}
		want := map[string]any{
			"project": "SRE", "fields": map[string]any{}, "create_deadline": "10m", "create_retry_after": "2m",
			"create_retries": int64(3), "max_comment_parts": int64(4),
			"poll": map[string]any{"every": "1h", "when": "true"},
		}
		if !reflect.DeepEqual(document, want) {
			t.Fatalf("materialized settings = %#v, want %#v", document, want)
		}
	})
	t.Run("Explicit values are kept", func(t *testing.T) {
		document := map[string]any{
			"project": "OPS", "fields": map[string]any{"Team": "SRE"}, "create_retries": 0,
			"poll": map[string]any{"every": "5m", "when": `data.ticket != ""`},
		}
		if err := ValidateLoadedSettings(document); err != nil {
			t.Fatal(err)
		}
		if document["create_retries"] != int64(0) || document["fields"].(map[string]any)["Team"] != "SRE" ||
			document["poll"].(map[string]any)["every"] != "5m" || document["poll"].(map[string]any)["when"] != `data.ticket != ""` {
			t.Fatalf("explicit values changed: %#v", document)
		}
	})
	for _, tc := range []struct {
		name     string
		document map[string]any
		want     string
	}{
		{name: "Bad poll expression", document: map[string]any{"project": "SRE", "poll": map[string]any{"when": "data."}}, want: "poll.when"},
		{name: "Retry below minimum", document: map[string]any{"project": "SRE", "create_retry_after": "9s"}, want: "create_retry_after"},
		{name: "Poll below minimum", document: map[string]any{"project": "SRE", "poll": map[string]any{"every": "4m"}}, want: "poll.every"},
		{name: "Bad part limit", document: map[string]any{"project": "SRE", "max_comment_parts": 20}, want: "max_comment_parts"},
		{name: "Unknown member", document: map[string]any{"project": "SRE", "find_retry": "1m"}, want: "find_retry"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := fmt.Sprint(tc.document)
			err := ValidateLoadedSettings(tc.document)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
			if fmt.Sprint(tc.document) != before {
				t.Fatalf("rejected document was modified: %v", tc.document)
			}
		})
	}
	t.Run("Not a map", func(t *testing.T) {
		if err := ValidateLoadedSettings([]any{"project"}); err == nil {
			t.Fatal("non-map settings were accepted")
		}
	})
}
