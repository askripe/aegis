package config

import (
	"testing"
	"time"
)

// TestEFR28_29GroupRuntimeSettings proves that a host reads the group
// operation settings runtime.group.step_wait (EFR-28: default 10 min, 1-60 min)
// and runtime.group.halt_after (EFR-29: default 3, 1-20) named by owner
// Q-2951, and that a value outside its range stops startup naming the key.
func TestEFR28_29GroupRuntimeSettings(t *testing.T) {
	env := map[string]string{PasswordEnv: "test-nats-password"}
	t.Run("defaults", func(t *testing.T) {
		h := mustLoadV2(t, v2YAML, []Role{RoleHost}, env).Host
		if h.GroupStepWait != 10*time.Minute {
			t.Fatalf("runtime.group.step_wait default = %s, want 10m", h.GroupStepWait)
		}
		if h.GroupHaltAfter != 3 {
			t.Fatalf("runtime.group.halt_after default = %d, want 3", h.GroupHaltAfter)
		}
	})
	t.Run("configured values", func(t *testing.T) {
		content := setV2Scalar(t, v2YAML, "runtime.group.step_wait", "7m")
		content = setV2Scalar(t, content, "runtime.group.halt_after", "5")
		h := mustLoadV2(t, content, []Role{RoleHost}, env).Host
		if h.GroupStepWait != 7*time.Minute || h.GroupHaltAfter != 5 {
			t.Fatalf("configured group settings = %s / %d, want 7m / 5", h.GroupStepWait, h.GroupHaltAfter)
		}
	})
	t.Run("bounds", func(t *testing.T) {
		for _, tc := range []struct{ key, valid, invalid string }{
			{"runtime.group.step_wait", "1m", "59s"},
			{"runtime.group.step_wait", "60m", "61m"},
			{"runtime.group.step_wait", "30m", "ten"},
			{"runtime.group.halt_after", "1", "0"},
			{"runtime.group.halt_after", "20", "21"},
			{"runtime.group.halt_after", "3", "three"},
		} {
			valid := mustLoadV2(t, setV2Scalar(t, v2YAML, tc.key, tc.valid), []Role{RoleHost}, env).Host
			switch tc.key {
			case "runtime.group.step_wait":
				want, _ := time.ParseDuration(tc.valid)
				if valid.GroupStepWait != want {
					t.Errorf("%s=%s read as %s", tc.key, tc.valid, valid.GroupStepWait)
				}
			default:
				if got := valid.GroupHaltAfter; got != map[string]int{"1": 1, "20": 20, "3": 3}[tc.valid] {
					t.Errorf("%s=%s read as %d", tc.key, tc.valid, got)
				}
			}
			_, err := loadV2ForTest(t, setV2Scalar(t, v2YAML, tc.key, tc.invalid), []Role{RoleHost}, env)
			wantV2Error(t, err, tc.key)
		}
	})
	t.Run("host role only", func(t *testing.T) {
		content := setV2Scalar(t, v2YAML, "runtime.group.step_wait", "1s")
		content = setV2Scalar(t, content, "runtime.group.halt_after", "0")
		if _, err := loadV2ForTest(t, content, []Role{RoleIngress}, env); err != nil {
			t.Fatalf("ingress read host-only group settings: %v", err)
		}
	})
}
