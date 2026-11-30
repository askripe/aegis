// Package command holds the host-side pieces of the command module: the
// validation and own-login fallback of settings/commands.yaml, the
// registration of the module with the generic effect runtime, and the strict
// CMD-4 first-line grammar the host uses to label the operator command
// metric of a declined comment. The command logic itself (admission,
// validation, reads, dispatch, groups and replies) is the shipped
// procedures/processes/command.yaml run by the effect runtime; this package
// performs no I/O.
package command

import (
	"regexp"
	"strings"
)

// Domain-outcome notes and decline reasons of command.yaml that the host's
// operator command metric distinguishes (OBS-10).
const (
	ReasonBadArgument = "bad_argument"
	ReasonNotCommand  = "not_command"
)

var firstLinePattern = regexp.MustCompile(`^/aegis ([a-z]+)((?: [A-Za-z0-9._:-]+){0,3})\s*$`)

// Verbs is the closed command verb set. Its order is stable for settings and
// tests; no rate-limit reset verb exists.
var Verbs = []string{
	"help", "status", "refresh", "snooze", "unsnooze", "check", "recreate", "close", "relink",
}

// ParseFirstLine applies the strict CMD-4 grammar. Later lines are ignored.
// The boolean is false only for not_command, never for an unknown verb or bad
// argument, which command.yaml classifies separately.
func ParseFirstLine(text string) (verb string, args []string, ok bool) {
	first := text
	if i := strings.IndexByte(first, '\n'); i >= 0 {
		first = first[:i]
	}
	match := firstLinePattern.FindStringSubmatch(first)
	if match == nil {
		return "", nil, false
	}
	if match[2] == "" {
		return match[1], []string{}, true
	}
	return match[1], strings.Split(strings.TrimPrefix(match[2], " "), " "), true
}

func knownVerb(verb string) bool {
	for _, candidate := range Verbs {
		if verb == candidate {
			return true
		}
	}
	return false
}
