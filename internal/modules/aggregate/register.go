package aggregate

import "github.com/askripe/aegis/internal/effectrt"

func init() {
	// Offline loads accept the two operations admitted by the settings schema.
	// Production composition overrides this validator with the live registry view.
	effectrt.RegisterSettingsValidator("aggregate", func(settings any) error {
		return ValidateLoadedSettings(settings, nil)
	})
}
