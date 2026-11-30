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

// runV2VariablesCheck is aegis variables check <procedures dir> (owner answer
// E-40): it loads the variables modules with the load-time validation and
// asks Grafana, read-only, about every dashboard, panel render and Explore
// query of them, printing one JSON result per entry. Any failed entry makes
// the command fail after the report, so an editor sees what Grafana answered;
// entries not reached before the subcommand deadline are reported "not
// checked" and counted apart from the failures (D-211).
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
