package effectrt

import "fmt"

// validateLibraryDeclaration checks the GRL-1 layer and calls declarations a
// library module carries in its definition. The allowed edges themselves are
// checked by the library CI check (GRL-1); the loader only keeps the
// declarations consistent with the definition: a layer is high or low, it is
// declared only by a callable module, and every declared call is one of the
// module's targets.
func validateLibraryDeclaration(layer string, calls, targets []string, callable bool) error {
	if layer == "" && len(calls) == 0 {
		return nil
	}
	if layer != "high" && layer != "low" {
		return fmt.Errorf("layer must be high or low, got %q", layer)
	}
	if !callable {
		return fmt.Errorf("layer is declared by a module that is not callable")
	}
	declared := make(map[string]bool, len(targets))
	for _, target := range targets {
		declared[target] = true
	}
	seen := make(map[string]bool, len(calls))
	for _, call := range calls {
		if !declared[call] {
			return fmt.Errorf("calls entry %q is not a declared target", call)
		}
		if seen[call] {
			return fmt.Errorf("calls entry %q is duplicated", call)
		}
		seen[call] = true
	}
	return nil
}
