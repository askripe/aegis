package effectrt

import "sync"

// DomainSettingsValidator is the semantic check a domain module owns for the
// settings of one process type (for example TKM-12 for ticket). It runs after
// the JSON Schema validation of the generic loader, may materialize defaults
// in place, and rejects the document by returning an error; the type is then
// disabled with reason "settings:<error>" like a schema failure.
type DomainSettingsValidator func(settings any) error

var settingsRegistry = struct {
	sync.RWMutex
	byType map[string]DomainSettingsValidator
}{byType: map[string]DomainSettingsValidator{}}

// RegisterSettingsValidator installs the domain validator of processType for
// every later LoadDefinitions call, whatever LoadOptions the caller passes, so
// that a host cannot load a domain type without its semantic checks.
// Registering a second validator for the same type replaces the first.
func RegisterSettingsValidator(processType string, validate DomainSettingsValidator) {
	settingsRegistry.Lock()
	defer settingsRegistry.Unlock()
	if validate == nil {
		delete(settingsRegistry.byType, processType)
		return
	}
	settingsRegistry.byType[processType] = validate
}

func registeredSettingsValidator(processType string) DomainSettingsValidator {
	settingsRegistry.RLock()
	defer settingsRegistry.RUnlock()
	return settingsRegistry.byType[processType]
}

// entrySubjectsRegistry lets a domain module close the set of start and signal
// subjects its process definition may declare (CMD-13 for command: a Telegram
// start subject is out of this change and SHALL fail the load). The check runs
// in finalizeDefinition, so it covers every load path of the one loader.
var entrySubjectsRegistry = struct {
	sync.RWMutex
	byType map[string][]string
}{byType: map[string][]string{}}

// RegisterEntrySubjects installs the closed entry-subject set of processType
// for every later definition load, whatever LoadOptions the caller passes.
// Registering nil removes the restriction.
func RegisterEntrySubjects(processType string, subjects []string) {
	entrySubjectsRegistry.Lock()
	defer entrySubjectsRegistry.Unlock()
	if subjects == nil {
		delete(entrySubjectsRegistry.byType, processType)
		return
	}
	entrySubjectsRegistry.byType[processType] = append([]string(nil), subjects...)
}

func registeredEntrySubjects(processType string) ([]string, bool) {
	entrySubjectsRegistry.RLock()
	defer entrySubjectsRegistry.RUnlock()
	subjects, ok := entrySubjectsRegistry.byType[processType]
	return subjects, ok
}
