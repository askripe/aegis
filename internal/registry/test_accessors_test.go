package registry

// Test-only accessors (F-959): the binary never reads them; they stay with
// the tests of this package that assert through them.

// CatalogManifest exposes the durable version used by registration gates.
func (v *View) CatalogManifest(target string) (Manifest, bool) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	entry, present := v.catalogd["manifest."+target]
	if !present {
		return Manifest{}, false
	}
	manifest, err := decodeManifest(entry.Value, true)
	return manifest, err == nil
}
