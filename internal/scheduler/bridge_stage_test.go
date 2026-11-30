package scheduler

import "testing"

// TestSCH6HandBackStage pins the message ids the exhausted-delivery bridge
// accepts: the command's own id and its two hand-backs, and a group
// operation's write item grp:<op>:w<n>, whose op may itself contain ":w".
func TestSCH6HandBackStage(t *testing.T) {
	for _, tc := range []struct {
		msgID, cmdID string
		want         int
	}{
		{msgID: "cmd:x", cmdID: "x", want: 1},
		{msgID: "cmd:x:b1", cmdID: "x", want: 2},
		{msgID: "cmd:x:b2", cmdID: "x", want: 0},
		{msgID: "grp:op:w0", cmdID: "x", want: 1},
		{msgID: "grp:grp:2f4a1c:res:71ce:w3", cmdID: "x", want: 1},
		{msgID: "grp:op:w12", cmdID: "x", want: 1},
		{msgID: "grp:w:w1", cmdID: "x", want: 1},
		{msgID: "grp::w1", cmdID: "x", want: -1},
		{msgID: "grp:op:w", cmdID: "x", want: -1},
		{msgID: "grp:op:wx", cmdID: "x", want: -1},
		{msgID: "grp:op:w1x", cmdID: "x", want: -1},
		{msgID: "grp:op:w1:b1", cmdID: "x", want: -1},
		{msgID: "grp", cmdID: "x", want: -1},
		{msgID: "grp:", cmdID: "x", want: -1},
		{msgID: "xgrp:op:w1", cmdID: "x", want: -1},
		{msgID: "cmd:y", cmdID: "x", want: -1},
		{msgID: "", cmdID: "x", want: -1},
		{msgID: "cmd:x:b3", cmdID: "x", want: -1},
	} {
		if got := handBackStage(tc.msgID, tc.cmdID); got != tc.want {
			t.Errorf("handBackStage(%q, %q) = %d, want %d", tc.msgID, tc.cmdID, got, tc.want)
		}
	}
}
