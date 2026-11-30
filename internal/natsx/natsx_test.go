package natsx

import (
	"strings"
	"testing"
)

func TestNATSURLRedaction(t *testing.T) {
	for _, tc := range []struct {
		name    string
		input   string
		want    string
		secrets []string
	}{
		{
			name:  "single_server",
			input: "nats://alice:single-secret@127.0.0.1:4222",
			want:  "nats://127.0.0.1:4222", secrets: []string{"alice", "single-secret"},
		},
		{
			name:  "cluster_server_list",
			input: "nats://alice:first-secret@127.0.0.1:4222,nats://bob:second-secret@127.0.0.1:4223",
			want:  "nats://127.0.0.1:4222,nats://127.0.0.1:4223", secrets: []string{"alice", "bob", "first-secret", "second-secret"},
		},
		{
			name:  "plain_server",
			input: "nats://127.0.0.1:4222",
			want:  "nats://127.0.0.1:4222",
		},
		{
			name:  "malformed_is_not_echoed",
			input: "nats://alice:malformed-secret@%zz",
			want:  "unparsable URL", secrets: []string{"malformed-secret"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := redactURL(tc.input)
			if got != tc.want {
				t.Fatalf("redactURL() = %q, want %q", got, tc.want)
			}
			for _, secret := range tc.secrets {
				if strings.Contains(got, secret) {
					t.Errorf("redacted URL %q contains credential %q", got, secret)
				}
			}
		})
	}
}
