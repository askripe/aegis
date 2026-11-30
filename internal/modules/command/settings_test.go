package command

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestSettingsDefaultsAndOverrides(t *testing.T) {
	t.Parallel()
	settings, err := ParseSettings([]byte("self: {}\nverbs: {}\n"), ValidationOptions{YouTrackLogin: "aegis-bot"})
	if err != nil {
		t.Fatal(err)
	}
	if settings.Self.YouTrackLogin != "aegis-bot" || settings.ReplyMaxWait != 10*time.Minute || settings.MaxAge != time.Hour {
		t.Fatalf("defaults = %+v", settings)
	}
	if settings.Close.State != "Done" || settings.Relink.State != "Duplicate" || settings.Relink.LinkType != "duplicates" {
		t.Fatalf("write defaults = %+v %+v", settings.Close, settings.Relink)
	}
	// The default allowlists themselves are asserted on the real engine by
	// TestCMD06_ShippedAndConfiguredAllowlists.
	for verb, want := range map[string][]string{
		"help": {"*"}, "status": {"*"}, "refresh": {}, "snooze": {}, "unsnooze": {},
		"check": {}, "recreate": {}, "close": {}, "relink": {},
	} {
		if got := settings.Verbs[verb].Allow; len(got) != len(want) || (len(want) == 1 && got[0] != want[0]) {
			t.Errorf("%s default allow = %v, want %v", verb, got, want)
		}
	}
	custom, err := ParseSettings([]byte(`
self: {youtrack_login: robot}
verbs:
  snooze: {allow: [ivanov, petrov]}
  check: {allow: ['*']}
reply_max_wait: 30s
max_age: 24h
close: {state: Duplicate}
relink: {state: Done, link_type: Relates}
`), ValidationOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if custom.Self.YouTrackLogin != "robot" || custom.ReplyMaxWait != 30*time.Second || custom.MaxAge != 24*time.Hour {
		t.Fatalf("overrides = %+v", custom)
	}
	if got := custom.Verbs["snooze"].Allow; len(got) != 2 || got[0] != "ivanov" || got[1] != "petrov" {
		t.Fatalf("configured snooze allow = %v", got)
	}
	if got := custom.Verbs["check"].Allow; len(got) != 1 || got[0] != "*" {
		t.Fatalf("configured check allow = %v", got)
	}
	if custom.Close.State != "Duplicate" || custom.Relink.State != "Done" || custom.Relink.LinkType != "Relates" {
		t.Fatalf("write overrides = %+v %+v", custom.Close, custom.Relink)
	}
}

func TestSettingsRejectInvalidDocuments(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"unknown verb":       "verbs: {rate_reset: {allow: ['*']}}",
		"unknown top key":    "reply_unknown: true",
		"denied reply":       "reply_denied: true",
		"telegram top key":   "telegram: {token: secret}",
		"telegram self key":  "self: {telegram_login: bot}",
		"unknown verb field": "verbs: {help: {channel: telegram}}",
		"close state":        "close: {state: Fixed}",
		"relink state":       "relink: {state: Fixed}",
		"relink type":        "relink: {link_type: blocks}",
		"wait too short":     "reply_max_wait: 0s",
		"wait too long":      "reply_max_wait: 25h",
		"wait malformed":     "reply_max_wait: soon",
		"age too short":      "max_age: 59s",
		"age too long":       "max_age: 25h",
		"age malformed":      "max_age: yesterday",
		"empty login":        "verbs: {help: {allow: ['']}}",
		"duplicate login":    "verbs: {help: {allow: [ivanov, ivanov]}}",
		"login whitespace":   "verbs: {help: {allow: [' ivanov']}}",
		"unknown close key":  "close: {state: Done, telegram: true}",
		"multiple docs":      "close: {state: Done}\n---\nclose: {state: Duplicate}",
	}
	for name, document := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseSettings([]byte(document), ValidationOptions{}); err == nil {
				t.Fatalf("ParseSettings accepted:\n%s", document)
			}
		})
	}
	if _, err := ParseSettings([]byte("close: {state: Fixed}"), ValidationOptions{AllowedStates: []string{"Done", "Duplicate"}}); err == nil || !strings.Contains(err.Error(), "close.state") {
		t.Fatalf("allowed state validation error = %v", err)
	}
	if _, err := ParseSettings([]byte("close: {state: Done}"), ValidationOptions{AllowedStates: []string{"Fixed"}}); err == nil {
		t.Fatal("state outside configured effector allowlist accepted")
	}
	if _, err := ParseSettings([]byte("relink: {link_type: duplicates}"), ValidationOptions{AllowedLinkTypes: []string{"Relates"}}); err == nil {
		t.Fatal("link type outside configured effector allowlist accepted")
	}
}

// TestCMD3OwnLoginFallbackFromManifest pins the E-27 / F-254 code gap fix:
// the registered settings validator materializes the CMD-3 fallback — an
// empty self.youtrack_login takes the login from the effector manifest.
func TestCMD3OwnLoginFallbackFromManifest(t *testing.T) {
	SetOwnLoginFallback("")
	document := map[string]any{
		"self":                 map[string]any{"youtrack_login": ""},
		"verbs":                map[string]any{"help": map[string]any{"allow": []any{"*"}}},
		"reply_max_wait":       json.Number("600"),
		"max_age":              json.Number("3600"),
		"close":                map[string]any{"state": "Done"},
		"relink":               map[string]any{"state": "Duplicate", "link_type": "duplicates"},
		"type":                 "object",
		"properties":           map[string]any{},
		"required":             []any{},
		"additionalProperties": false,
	}
	if err := ValidateLoadedSettings(document); err != nil {
		t.Fatalf("ValidateLoadedSettings: %v", err)
	}
	if got := document["self"].(map[string]any)["youtrack_login"]; got != "" {
		t.Fatalf("fallback applied without a manifest login: %v", got)
	}
	SetOwnLoginFallback("aegis-bot")
	defer SetOwnLoginFallback("")
	if err := ValidateLoadedSettings(document); err != nil {
		t.Fatalf("ValidateLoadedSettings with manifest login: %v", err)
	}
	if got := document["self"].(map[string]any)["youtrack_login"]; got != "aegis-bot" {
		t.Fatalf("CMD-3 fallback not materialized: %v", got)
	}
}
