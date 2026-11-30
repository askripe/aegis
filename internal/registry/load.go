package registry

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
)

// Resolver is implemented by View and small host-side fixtures.
type Resolver interface {
	Resolve(target string) Resolution
}

type TypeSpec struct {
	Type    string
	Targets []string
}

type BlockInfo struct {
	Type    string   `json:"type"`
	Reason  string   `json:"reason"`
	Targets []string `json:"targets"`
}

// LoadHooks are the consumer actions of a load decision. The host composition
// passes no-op hooks: host.Service owns the consumers and their fetching and
// reads Running and Blocked instead. Tests record the hooks to observe the
// decisions. Recheck is the single entry point; the host calls it from its
// registry update loop (F-963).
type LoadHooks struct {
	// EnsureConsumer must idempotently create proc-<type> with EFR-19 settings.
	EnsureConsumer func(ctx context.Context, processType string) error
	// SetFetching starts or stops deliveries from an already-created consumer.
	SetFetching func(ctx context.Context, processType string, fetching bool) error
	Logger      *slog.Logger
}

type typeLoad struct {
	spec       TypeSpec
	running    bool
	blocked    *BlockInfo
	lastStates map[string]State
}

// LoadController owns REG-8 decisions. It never starts a process transition;
// its only action is consumer retention and fetching.
type LoadController struct {
	resolver Resolver
	hooks    LoadHooks
	mu       sync.Mutex
	types    map[string]*typeLoad
}

func NewLoadController(resolver Resolver, hooks LoadHooks) *LoadController {
	if hooks.Logger == nil {
		hooks.Logger = slog.Default()
	}
	if hooks.EnsureConsumer == nil {
		hooks.EnsureConsumer = func(context.Context, string) error { return nil }
	}
	if hooks.SetFetching == nil {
		hooks.SetFetching = func(context.Context, string, bool) error { return nil }
	}
	return &LoadController{resolver: resolver, hooks: hooks, types: make(map[string]*typeLoad)}
}

// AddType creates the durable consumer before evaluating targets, retaining
// messages published while the type is blocked.
func (c *LoadController) AddType(ctx context.Context, spec TypeSpec) error {
	if !namePattern.MatchString(spec.Type) {
		return fmt.Errorf("registry: invalid process type")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, present := c.types[spec.Type]; present {
		return nil
	}
	for _, target := range spec.Targets {
		if !validTargetReference(target) {
			return fmt.Errorf("registry: invalid static target in %s", spec.Type)
		}
	}
	if err := c.hooks.EnsureConsumer(ctx, spec.Type); err != nil {
		return err
	}
	c.types[spec.Type] = &typeLoad{spec: TypeSpec{Type: spec.Type, Targets: cloneStrings(spec.Targets)}, lastStates: make(map[string]State)}
	return c.recheckLocked(ctx)
}

// Recheck reevaluates direct unknown targets to a fixed point so dependents are
// blocked with target_blocked. Running types deliberately never transition back
// to blocked when a catalog entry is forgotten.
func (c *LoadController) Recheck(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.recheckLocked(ctx)
}

func (c *LoadController) recheckLocked(ctx context.Context) error {
	for _, load := range c.types {
		c.recordTargetStates(load)
	}
	for pass := 0; pass <= len(c.types); pass++ {
		changed := false
		for _, load := range c.types {
			if load.running {
				continue
			}
			unknown := make([]string, 0)
			blockedTargets := make([]string, 0)
			for _, target := range load.spec.Targets {
				resolution := c.resolver.Resolve(target)
				switch {
				case resolution.State == Unknown:
					unknown = append(unknown, target)
				case namePattern.MatchString(target):
					if dependency, present := c.types[target]; present && dependency.blocked != nil {
						blockedTargets = append(blockedTargets, target)
					}
				}
			}
			sort.Strings(unknown)
			sort.Strings(blockedTargets)
			switch {
			case len(unknown) > 0:
				changed = c.setBlocked(load, "target_unknown", unknown) || changed
			case len(blockedTargets) > 0:
				changed = c.setBlocked(load, "target_blocked", blockedTargets) || changed
			default:
				if load.blocked != nil {
					load.blocked = nil
					changed = true
				}
				if err := c.hooks.SetFetching(ctx, load.spec.Type, true); err != nil {
					return err
				}
				if !load.running {
					load.running = true
					changed = true
				}
			}
		}
		if !changed {
			return nil
		}
	}
	return nil
}

func (c *LoadController) setBlocked(load *typeLoad, reason string, targets []string) bool {
	if load.blocked != nil && load.blocked.Reason == reason && equalStrings(load.blocked.Targets, targets) {
		return false
	}
	load.blocked = &BlockInfo{Type: load.spec.Type, Reason: reason, Targets: cloneStrings(targets)}
	c.hooks.Logger.Error("process blocked", "type", load.spec.Type, "reason", reason, "targets", targets)
	return true
}

func (c *LoadController) recordTargetStates(load *typeLoad) {
	for _, target := range load.spec.Targets {
		state := c.resolver.Resolve(target).State
		previous, seen := load.lastStates[target]
		if seen && previous == state {
			continue
		}
		load.lastStates[target] = state
		switch state {
		case Available:
			c.hooks.Logger.Info("target available", "type", load.spec.Type, "target", target)
		case Unavailable:
			c.hooks.Logger.Warn("target unavailable", "type", load.spec.Type, "target", target)
		}
	}
}

func (c *LoadController) Blocked() map[string]BlockInfo {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]BlockInfo)
	for name, load := range c.types {
		if load.blocked != nil {
			out[name] = BlockInfo{Type: name, Reason: load.blocked.Reason, Targets: cloneStrings(load.blocked.Targets)}
		}
	}
	return out
}

func (c *LoadController) Running(processType string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	load := c.types[processType]
	return load != nil && load.running && load.blocked == nil
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
