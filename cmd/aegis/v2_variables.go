package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/effectrt"
	"github.com/askripe/aegis/internal/variables"
)

// runV2VariablesCheck validates imported variables and probes their Grafana entries. GRL-24
// covers acceptance probes and PRIM-13 covers the mirrored call bounds. No active OpenSpec ID
// defines this CLI's per-entry output or exit status.
func runV2VariablesCheck(ctx context.Context, cfg config.V2Config, dir string, output io.Writer) error {
	effector := cfg.EffectorFor("grafana")
	if effector == nil || effector.Grafana == nil {
		return fmt.Errorf("variables check: the grafana effector configuration is required")
	}
	registerEnrichDomainLinks(cfg)
	modules, err := effectrt.LoadVariables(dir)
	if err != nil {
		return err
	}
	results := variables.Check(ctx, variables.Grafana{
		BaseURL: effector.Grafana.BaseURL, Token: effector.Grafana.Token, OrgID: effector.Grafana.OrgID,
		Datasources: effector.Grafana.Datasources,
		Client:      &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}, modules)
	failed, notChecked := 0, 0
	for _, result := range results {
		switch {
		case !result.Checked:
			notChecked++
		case !result.OK:
			failed++
		}
	}
	if err := json.NewEncoder(output).Encode(map[string]any{"results": results, "failed": failed, "not_checked": notChecked}); err != nil {
		return err
	}
	if failed != 0 || notChecked != 0 {
		return fmt.Errorf("variables check: %d of %d entries failed, %d not checked", failed, len(results), notChecked)
	}
	return nil
}
