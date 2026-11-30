package registry

import "testing"

// ManifestForGatesForTest exposes a valid effector manifest with the given gates
// to the external registry tests.
func ManifestForGatesForTest(gates map[string]string) Manifest {
	manifest := testManifest("youtrack", "eff-youtrack-0", "2.1.0")
	manifest.Gates = gates
	return manifest
}

// ValidateManifestThroughRegistrationForTest exercises the production
// registration validator for external registry tests without restoring the
// deleted production-only validation wrapper.
func ValidateManifestThroughRegistrationForTest(t *testing.T, manifest Manifest) error {
	t.Helper()
	return validateManifestThroughRegistration(t, manifest)
}
