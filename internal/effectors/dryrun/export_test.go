package dryrun

import "testing"

// ShadowCommandPrefix is the shadow command subject prefix the external tests
// of this package match publications against: the shadow mapping of
// aegis.cmd. (F-1087 moved it out of the production constants, which no
// production code read).
var ShadowCommandPrefix = shadowSubjectMapper.MustSubject("aegis.cmd.")

func TestShadowCommandPrefixIsTheShadowCommandSubject(t *testing.T) {
	if ShadowCommandPrefix != "aegis.shadow.cmd." {
		t.Fatalf("ShadowCommandPrefix = %q, want aegis.shadow.cmd.", ShadowCommandPrefix)
	}
}
