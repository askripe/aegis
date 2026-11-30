package command

import (
	"strings"
	"testing"
)

func TestStrictFirstLineGrammar(t *testing.T) {
	t.Parallel()
	valid := []struct {
		text string
		verb string
		args []string
	}{
		{"/aegis help", "help", nil},
		{"/aegis help   \r\nignored /aegis close", "help", nil},
		{"/aegis check --force", "check", []string{"--force"}},
		{"/aegis relink SRE-40", "relink", []string{"SRE-40"}},
		{"/aegis check SRE-12 --force\n/aegis close", "check", []string{"SRE-12", "--force"}},
		{"/aegis snooze 2h", "snooze", []string{"2h"}},
	}
	for _, tc := range valid {
		t.Run("accept_"+tc.text, func(t *testing.T) {
			verb, args, ok := ParseFirstLine(tc.text)
			if !ok || verb != tc.verb {
				t.Fatalf("ParseFirstLine() = %q, %v, %v", verb, args, ok)
			}
			if len(args) != len(tc.args) {
				t.Fatalf("args = %v, want %v", args, tc.args)
			}
			for i := range args {
				if args[i] != tc.args[i] {
					t.Fatalf("args = %v, want %v", args, tc.args)
				}
			}
		})
	}
	invalid := []string{
		"", "please /aegis refresh", " /aegis refresh", "\t/aegis refresh",
		"/aegis@bot refresh", "/aegis @bot refresh", "/aegis Refresh",
		"/aegis refresh@bot", "/aegis  refresh", "/aegis refresh  now",
		"/aegis check a b c d", "/aegis snooze 2h!", "/aegis snooze\t2h",
		"/aegis help ", "/aegis help ", "/aegis help\v",
		"/aegis\nrefresh", "mention /aegis help", "/aegis help @name",
	}
	for _, text := range invalid {
		t.Run("decline_"+strings.ReplaceAll(text, "\n", "\\n"), func(t *testing.T) {
			if verb, args, ok := ParseFirstLine(text); ok {
				t.Fatalf("ParseFirstLine(%q) accepted %q %v", text, verb, args)
			}
		})
	}
}

func FuzzStrictFirstLineGrammar(f *testing.F) {
	for _, seed := range []string{"/aegis help", "/aegis check SRE-12 --force", " /aegis close", "/aegis\x00help", "/aegis snooze 2h\ntext"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, text string) {
		verb, args, ok := ParseFirstLine(text)
		if !ok {
			return
		}
		if len(args) > 3 || verb == "" || strings.ToLower(verb) != verb {
			t.Fatalf("invalid accepted parse %q %v", verb, args)
		}
		for _, arg := range args {
			if arg == "" || strings.ContainsAny(arg, " \t\r\n@") {
				t.Fatalf("invalid accepted argument %q", arg)
			}
		}
	})
}
