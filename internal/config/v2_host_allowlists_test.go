package config

import (
	"reflect"
	"strings"
	"testing"
)

// TestV2HostYouTrackAllowLists checks CMD-15 validation and the credential-free role
// configuration of IF-18.
func TestV2HostYouTrackAllowLists(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		c := mustLoadV2(t, v2YAML, []Role{RoleHost}, map[string]string{"NATS_PASSWORD": "invented-test-password"})
		if !reflect.DeepEqual(c.Host.AllowedStates, []string{"Done", "Duplicate"}) ||
			!reflect.DeepEqual(c.Host.AllowedLinkTypes, []string{"Relates", "duplicates"}) {
			t.Fatalf("host allow lists = %v / %v", c.Host.AllowedStates, c.Host.AllowedLinkTypes)
		}
	})
	t.Run("configured lists", func(t *testing.T) {
		text := strings.Replace(v2YAML, "youtrack:\n  base_url: http://127.0.0.1:18080\n",
			"youtrack:\n  base_url: http://127.0.0.1:18080\n  allowed_states: [Done, Duplicate, Fixed]\n  allowed_link_types: [duplicates]\n", 1)
		c := mustLoadV2(t, text, []Role{RoleHost}, map[string]string{"NATS_PASSWORD": "invented-test-password"})
		if !reflect.DeepEqual(c.Host.AllowedStates, []string{"Done", "Duplicate", "Fixed"}) ||
			!reflect.DeepEqual(c.Host.AllowedLinkTypes, []string{"duplicates"}) {
			t.Fatalf("host allow lists = %v / %v", c.Host.AllowedStates, c.Host.AllowedLinkTypes)
		}
	})
	t.Run("duplicate entry fails load", func(t *testing.T) {
		text := strings.Replace(v2YAML, "youtrack:\n  base_url: http://127.0.0.1:18080\n",
			"youtrack:\n  base_url: http://127.0.0.1:18080\n  allowed_states: [Done, Done]\n", 1)
		_, err := loadV2ForTest(t, text, []Role{RoleHost}, map[string]string{"NATS_PASSWORD": "invented-test-password"})
		if err == nil || !strings.Contains(err.Error(), "allowed_states") {
			t.Fatalf("duplicate allowed_states must fail naming the key: %v", err)
		}
	})
}
