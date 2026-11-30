package main

// The domain modules register settings validators for the host loader (TKM-12, RCN-13, ENR-23).
// Before loading definitions, the host supplies the Grafana base URL and datasource aliases
// needed by enrichment. The definition supplies its EFC-15 expressions.
import (
	// The aggregate package is also imported by name in v2_migration.go, so
	// this blank import is redundant; it is kept to list every domain module
	// here. The production loader overrides its registered validator with the
	// registry-backed one (AGG-1, F-886).
	_ "github.com/askripe/aegis/internal/modules/aggregate"
	_ "github.com/askripe/aegis/internal/modules/reconcile"
	_ "github.com/askripe/aegis/internal/modules/ticket"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/grafanalib"
	"github.com/askripe/aegis/internal/variables"
)

// registerEnrichDomainLinks installs the enrich settings validator with the
// Grafana configuration of the first configured Grafana-family effector.
// Without a Grafana configuration
// (a role that selected no Grafana effector) the alias and base-URL checks run
// against empty inputs, which rejects the settings rather than skipping the
// checks.
func registerEnrichDomainLinks(cfg config.V2Config) {
	opts := grafanalib.LoadOptions{}
	if cfg.Effector != nil && cfg.Effector.Grafana != nil {
		opts.Datasources = cfg.Effector.Grafana.Datasources
		opts.GrafanaBaseURL = cfg.Effector.Grafana.BaseURL
	}
	for _, configured := range cfg.Effectors {
		if configured != nil && configured.Grafana != nil && len(configured.Grafana.Datasources) != 0 {
			opts.Datasources = configured.Grafana.Datasources
			opts.GrafanaBaseURL = configured.Grafana.BaseURL
			break
		}
	}
	if len(opts.Datasources) == 0 && cfg.Host != nil && len(cfg.Host.GrafanaDatasources) != 0 {
		// A host-only process checks against its copy of the base aliases (E-41).
		opts.Datasources = cfg.Host.GrafanaDatasources
		opts.GrafanaBaseURL = cfg.Host.GrafanaBaseURL
	}
	base := opts.Datasources
	// Additional datasources of the variables modules (E-41) are known aliases
	// too; the module check itself runs in LoadDefinitions.
	effectrt.RegisterVariablesValidator(nil)
	if cfg.Host != nil && cfg.Host.ProceduresDir != "" {
		if modules, err := effectrt.LoadVariables(cfg.Host.ProceduresDir); err == nil {
			opts.AdditionalDatasources = variables.Additional(modules)
		}
	}
	effectrt.RegisterSettingsValidator("enrich", effectrt.DomainSettingsValidator(grafanalib.EnrichSettingsValidator(opts)))
	// Imported variables modules are validated before constructing the PRC-23 transition
	// environment.
	effectrt.RegisterVariablesValidator(func(module string, values map[string]any) error {
		return variables.Validate(module, values, variables.Options{Datasources: base})
	})
}
