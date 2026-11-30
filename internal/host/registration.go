package host

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
)

// TypeRegistrations is the EFC-15 startup hand-over of one process type: the
// declared registration targets, the closed list of full template ids per
// target, and the settings-derived entries the host writes at start.
type TypeRegistrations struct {
	Targets []string
	IDs     map[string][]string
	Entries map[string]map[string]any
}

// RegistrationsOf projects the loader result's registration declarations and
// built entries into the host shape. Types without a declaration are absent.
func RegistrationsOf(loaded *effectrt.LoadResult) map[string]TypeRegistrations {
	out := make(map[string]TypeRegistrations)
	if loaded == nil {
		return out
	}
	for name, declared := range loaded.Registrations {
		registration := TypeRegistrations{IDs: declared, Entries: loaded.RegistrationEntries[name]}
		for target := range declared {
			registration.Targets = append(registration.Targets, target)
		}
		sort.Strings(registration.Targets)
		out[name] = registration
	}
	return out
}

// writeRegistrations performs the EFC-15 host side for every enabled type that
// declares registrations: build the record from the loaded settings-derived
// entries and write reg.<target>.<process type> through the effector's own
// create/CAS writer. A write failure fails the start: without the hand-over
// the effectors hold no templates and the gate below could never pass.
func (s *Service) writeRegistrations() error {
	for _, name := range s.order {
		state := s.types[name]
		if state.definition.SettingsError != nil || len(state.registrations.Targets) == 0 {
			continue
		}
		if s.opts.RegistrationCatalog == nil {
			return fmt.Errorf("host: process %s declares registrations but no registration catalog is configured", name)
		}
		for _, target := range state.registrations.Targets {
			local := make(map[string]json.RawMessage)
			for id, entry := range state.registrations.Entries[target] {
				encoded, err := json.Marshal(entry)
				if err != nil {
					return fmt.Errorf("host: registration %s.%s: %w", name, id, err)
				}
				local[id] = encoded
			}
			record, err := effector.BuildRegistration(name, state.definition.SettingsRevision, local)
			if err != nil {
				return fmt.Errorf("host: registration %s for %s: %w", name, target, err)
			}
			if err := effector.WriteTargetRegistration(s.ctx, s.opts.RegistrationCatalog, target, record); err != nil {
				return fmt.Errorf("host: write reg.%s.%s: %w", target, name, err)
			}
		}
		s.logger.Info("process registration written", "type", name,
			"targets", strings.Join(state.registrations.Targets, ","), "entries", len(state.registrations.Entries))
	}
	return nil
}

// gateRegistrations evaluates the EFC-15 start gate of one type and reports
// whether the type may proceed to its REG-8 admission. A type that declares
// registrations gets its mod.<type> entry and consumer only after every
// target's live effector reports accepted the written registration for the
// current settings revision (activateType). A deciding rejection disables the
// type under EFR-22 (disableForRegistration). A pending type waits.
func (s *Service) gateRegistrations(state *processState) (bool, error) {
	if len(state.registrations.Targets) == 0 {
		return true, nil
	}
	name := state.definition.Name
	decision := s.registrationDecision(state)
	effector.LogRegistrationDecision(s.logger, name, decision)
	if decision.Rejected {
		if state.registrationPath != decision.Path {
			state.registrationPath = decision.Path
			s.logger.Error("process blocked", "type", name, "reason", "registration_rejected", "path", decision.Path)
			if s.opts.Metrics != nil {
				s.opts.Metrics.TargetCheckRejected(name, "registration", "registration_rejected")
			}
		}
		s.disableForRegistration(state, decision.Path)
		return false, nil
	}
	state.registrationPath = ""
	if !decision.Start {
		return false, nil
	}
	if err := s.activateType(state); err != nil {
		return false, err
	}
	return true, nil
}

// disableForRegistration applies EFR-22 to a type whose registration a
// deciding effector report rejected: the type is disabled on this host for
// the rest of its run like a settings rejection (no consumer is created or
// fetched, no mod.<type> entry stays published), and every type declaring it
// as a target is blocked target_disabled. A type that had already been
// accepted and activated is stopped and its live entry removed.
func (s *Service) disableForRegistration(state *processState, path string) {
	name := state.definition.Name
	reason := fmt.Errorf("registrations: rejected by an effector report at %s", path)
	state.definition.SettingsError = reason
	if state.running {
		s.stopType(state)
	}
	if disabler, ok := s.opts.Registry.(TypeDisabler); ok {
		if err := disabler.DisableType(s.ctx, name, reason); err != nil {
			s.logger.Warn("registry deregistration failed", "instance", s.opts.Instance, "error", err.Error())
		}
	}
	for _, other := range s.order {
		dependent := s.types[other]
		if dependent.definition.SettingsError != nil || !dependent.running {
			continue
		}
		for _, target := range dependent.definition.Targets {
			if target == name {
				s.stopType(dependent)
				break
			}
		}
	}
}

// registrationDecision combines the per-target decisions: Start only when
// every declared target has an accepted report for the current settings
// revision and none is rejected; any deciding rejection wins.
func (s *Service) registrationDecision(state *processState) effector.RegistrationDecision {
	combined := effector.RegistrationDecision{}
	accepted := true
	for _, target := range state.registrations.Targets {
		decision := effector.DecideRegistration(state.definition.Name, s.opts.RegistrationVersion,
			state.definition.SettingsRevision, s.registrationReports(target))
		combined.LogOnly = append(combined.LogOnly, decision.LogOnly...)
		if decision.Rejected && !combined.Rejected {
			combined.Rejected, combined.Path = true, decision.Path
		}
		if !decision.Start {
			accepted = false
		}
	}
	combined.Start = accepted && !combined.Rejected
	return combined
}

// registrationReports reads the target's live effector heartbeat entries and
// converts them to the EFC-15 report view. Liveness follows the registry's own
// freshness rule: a valid heartbeat interval and an entry not older than three
// heartbeats.
func (s *Service) registrationReports(target string) []effector.InstanceRegistrationReport {
	if s.opts.RegistrationRegistry == nil {
		return nil
	}
	entries, err := store.List(s.ctx, s.opts.RegistrationRegistry, "eff."+target+".")
	if err != nil {
		s.logger.Warn("registration reports unavailable", "target", target, "error", err.Error())
		return nil
	}
	now := s.now()
	reports := make([]effector.InstanceRegistrationReport, 0, len(entries))
	for _, entry := range entries {
		var live registry.LiveManifest
		if json.Unmarshal(entry.Value, &live) != nil || live.Target != target || live.Instance == "" {
			continue
		}
		heartbeat := time.Duration(live.Heartbeat) * time.Millisecond
		alive := heartbeat >= 2*time.Second && heartbeat <= 30*time.Second &&
			!entry.Created.IsZero() && now.Sub(entry.Created) < 3*heartbeat
		registrations := make(map[string]effector.RegistrationStatus, len(live.Registrations))
		for processType, status := range live.Registrations {
			registrations[processType] = effector.RegistrationStatus{
				SettingsRevision: status.SettingsRevision, Status: status.Status, Path: status.Path,
			}
		}
		reports = append(reports, effector.InstanceRegistrationReport{
			Instance: live.Instance, Version: live.Version, Live: alive, Registrations: registrations,
		})
	}
	return reports
}
