package reconcile

import "github.com/askripe/aegis/internal/effectrt"

// init installs the reconciliation settings check (RCN-*) in the shared
// definition loader for both process types that read reconcile.yaml.
func init() {
	effectrt.RegisterSettingsValidator("reconcile", ValidateNormalizedSettings)
	effectrt.RegisterSettingsValidator("reconcile_gate", ValidateNormalizedSettings)
}
