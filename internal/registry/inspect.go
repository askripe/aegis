package registry

import (
	"strings"
)

// Inspection is the schema-free current view served by every host.
type Inspection struct {
	Targets map[string]Resolution `json:"targets"`
	Modules map[string]Resolution `json:"modules"`
	Blocked map[string]BlockInfo  `json:"blocked"`
}

func (v *View) Snapshot(blocked map[string]BlockInfo) Inspection {
	operationNames := make(map[string]bool)
	moduleNames := make(map[string]bool)
	v.mu.RLock()
	for key, entry := range v.catalogd {
		if name, present := strings.CutPrefix(key, "manifest."); present && entry.Operation == 0 {
			if manifest, err := decodeManifest(entry.Value, true); err == nil {
				for operation := range manifest.Ops {
					operationNames[name+"."+operation] = true
				}
			}
		}
		if name, present := strings.CutPrefix(key, "module."); present && entry.Operation == 0 {
			moduleNames[name] = true
		}
	}
	for _, entry := range v.live {
		if entry.Operation != 0 {
			continue
		}
		if live, err := decodeLiveManifest(entry.Value); err == nil {
			for operation := range live.Ops {
				operationNames[live.Target+"."+operation] = true
			}
		}
		if live, err := decodeLiveModule(entry.Value); err == nil {
			moduleNames[live.Type] = true
		}
	}
	v.mu.RUnlock()
	inspection := Inspection{
		Targets: make(map[string]Resolution, len(operationNames)),
		Modules: make(map[string]Resolution, len(moduleNames)),
		Blocked: make(map[string]BlockInfo, len(blocked)),
	}
	for target := range operationNames {
		inspection.Targets[target] = v.Resolve(target)
	}
	for module := range moduleNames {
		inspection.Modules[module] = v.Resolve(module)
	}
	for name, block := range blocked {
		inspection.Blocked[name] = BlockInfo{Type: name, Reason: block.Reason, Targets: cloneStrings(block.Targets)}
	}
	return inspection
}
