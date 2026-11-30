package command

import (
	"encoding/json"
	"strconv"
	"sync/atomic"

	"github.com/askripe/aegis/internal/effectrt"
)

// EntrySubjects is the closed CMD-13 set of start and signal subjects the
// command definition may declare. The YouTrack comment hook and the command
// signal are its real triggers; the state hook subject stays in the set for
// the synthetic publication declaration of CMD-18. A Telegram start subject is
// out of this change and fails the load.
var EntrySubjects = []string{
	"aegis.in.youtrack.comment",
	"aegis.sig.command",
	"aegis.in.youtrack.state",
}

// ownLoginFallback is the YouTrack effector's own login from its manifest
// identity (E-27 / F-254 code gap: the binary reads manifest.<target> and
// feeds identity.youtrack_login into the CMD-3 fallback — an empty
// self.youtrack_login in settings/commands.yaml takes the login from the
// manifest).
var ownLoginFallback atomic.Value // string

// SetOwnLoginFallback installs the effector's manifest login for the CMD-3
// fallback; an empty value clears it.
func SetOwnLoginFallback(login string) { ownLoginFallback.Store(login) }

func currentOwnLoginFallback() string {
	login, _ := ownLoginFallback.Load().(string)
	return login
}

// ValidateLoadedSettings is the command settings validator of the shared
// definition loader: it runs the full CMD-15 semantics on the loaded document
// and materializes the CMD-3 login fallback in place, so the empty
// self.youtrack_login of the shipped settings takes the login from the
// effector manifest on the binary's path. The shipped commands.yaml doubles
// as its own JSON Schema; its schema-only members are data to no reader and
// are stripped before the strict decode.
func ValidateLoadedSettings(settings any) error {
	document, ok := settings.(map[string]any)
	if !ok {
		return errSettingsNotAMap
	}
	data := make(map[string]any, len(document))
	for key, value := range document {
		switch key {
		case "type", "properties", "required", "additionalProperties", "$schema", "$defs":
			continue
		}
		data[key] = value
	}
	// The shipped schema declares reply_max_wait and max_age as integer
	// seconds; ParseSettings speaks Go duration strings. Convert the integer
	// form so both spellings load.
	for _, key := range []string{"reply_max_wait", "max_age"} {
		if seconds, ok := integralSeconds(data[key]); ok {
			data[key] = strconv.FormatInt(seconds, 10) + "s"
		}
	}
	encoded, err := json.Marshal(data)
	if err != nil {
		return err
	}
	states, linkTypes := currentAllowedLists()
	parsed, err := ParseSettings(encoded, ValidationOptions{YouTrackLogin: currentOwnLoginFallback(), AllowedStates: states, AllowedLinkTypes: linkTypes})
	if err != nil {
		return err
	}
	if self, ok := document["self"].(map[string]any); ok {
		if login, ok := self["youtrack_login"].(string); ok && login == "" && parsed.Self.YouTrackLogin != "" {
			self["youtrack_login"] = parsed.Self.YouTrackLogin
		}
	}
	return nil
}

var errSettingsNotAMap = &settingsShapeError{}

type settingsShapeError struct{}

func (*settingsShapeError) Error() string { return "commands settings: document is not a map" }

// integralSeconds reads a whole number of seconds from the normalized YAML
// forms (json.Number, int, int64, float64).
func integralSeconds(value any) (int64, bool) {
	switch v := value.(type) {
	case json.Number:
		seconds, err := v.Int64()
		return seconds, err == nil
	case int:
		return int64(v), true
	case int64:
		return v, true
	case float64:
		if v == float64(int64(v)) {
			return int64(v), true
		}
	}
	return 0, false
}

// init closes the command entry subjects and installs the settings validator
// in the shared definition loader, so every host and test that links this
// package rejects a declaration outside the set at load (CMD-13) and
// validates the commands settings at startup (CMD-15).
func init() {
	effectrt.RegisterEntrySubjects("command", EntrySubjects)
	effectrt.RegisterSettingsValidator("command", ValidateLoadedSettings)
}

// MaterializeOwnLoginFallback fills an empty self.youtrack_login of the
// already-loaded command settings with the effector's manifest login (CMD-3).
func MaterializeOwnLoginFallback(settings any, login string) {
	document, ok := settings.(map[string]any)
	if !ok || login == "" {
		return
	}
	if self, ok := document["self"].(map[string]any); ok {
		if current, ok := self["youtrack_login"].(string); ok && current == "" {
			self["youtrack_login"] = login
		}
	}
}

// allowedLists holds the host's youtrack.allowed_states and
// youtrack.allowed_link_types (IF-18 as amended by P-46): CMD-15 fails the
// load of settings/commands.yaml when a configured state or link type is not
// in them. Unset lists select the effector defaults in ParseSettings.
var allowedLists atomic.Value // [2][]string

// SetAllowedLists installs the host's YouTrack allow lists for the CMD-15
// load check of the registered settings validator.
func SetAllowedLists(states, linkTypes []string) {
	allowedLists.Store([2][]string{append([]string(nil), states...), append([]string(nil), linkTypes...)})
}

func currentAllowedLists() (states, linkTypes []string) {
	lists, _ := allowedLists.Load().([2][]string)
	return lists[0], lists[1]
}
