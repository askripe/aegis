package primitive

import "sync"

// Gate is the manifest-published state of one external precondition.
type Gate struct {
	State string `json:"state"`
	Code  string `json:"code,omitempty"`
}

// GateSet is safe for preflight writers and concurrent operation admission.
type GateSet struct {
	mu         sync.RWMutex
	gates      map[string]Gate
	operations map[string]string
}

func NewGateSet() *GateSet {
	return &GateSet{
		gates: make(map[string]Gate),
		operations: map[string]string{
			"grafana.render_panel":  "render_panel",
			"youtrack.create_issue": "aegis_id_field",
		},
	}
}

// Set records a configuration-derived gate. Transient preflight failures do
// not call Set and therefore cannot close or clear an existing gate.
func (g *GateSet) Set(name, state, code string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.gates[name] = Gate{State: state, Code: code}
}

func (g *GateSet) Clear(name string) { g.Set(name, "open", "") }

func (g *GateSet) Check(operation string) *Error {
	g.mu.RLock()
	name, bound := g.operations[operation]
	gate, exists := g.gates[name]
	g.mu.RUnlock()
	if bound && exists && gate.State == "closed" {
		code := gate.Code
		if code == "" {
			code = CodeRendererUnavailable
		}
		return Failure(ClassPrecondition, code)
	}
	return nil
}

// CheckDatasource distinguishes an unconfigured alias (handled by the caller)
// from a configured alias whose UID or proxy is unserved.
func (g *GateSet) CheckDatasource(alias string) *Error {
	g.mu.RLock()
	name := DatasourceGateName(alias)
	gate, exists := g.gates[name]
	g.mu.RUnlock()
	if exists && gate.State == "closed" {
		return Failure(ClassPrecondition, CodeUnsupportedDS)
	}
	return nil
}

func (g *GateSet) SetDatasource(alias string, served bool) {
	if served {
		g.Clear(DatasourceGateName(alias))
	} else {
		g.Set(DatasourceGateName(alias), "closed", CodeUnsupportedDS)
	}
}

// Snapshot returns a deep copy suitable for manifest serialization.
func (g *GateSet) Snapshot() map[string]Gate {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make(map[string]Gate, len(g.gates))
	for name, gate := range g.gates {
		out[name] = gate
	}
	return out
}

// DatasourceGateName is the manifest name of the PRIM-20 gate of one
// datasource alias: datasource_<alias> (owner answer E-35/E-36 for F-295,
// direction P-47). It stays inside the REG-3 gate grammar
// [a-z][a-z0-9_]{0,30} because aliases are limited to 20 characters at
// configuration load (MaxDatasourceAliasLength).
func DatasourceGateName(alias string) string { return "datasource_" + alias }

// MaxDatasourceAliasLength keeps datasource_<alias> within 31 characters.
const MaxDatasourceAliasLength = 20
