package ticket

import "github.com/askripe/aegis/internal/effectrt"

// init installs the TKM-12 semantic settings check in the shared definition
// loader, so every host that links this package validates ticket settings.
func init() {
	effectrt.RegisterSettingsValidator(ProcessType, ValidateLoadedSettings)
}
