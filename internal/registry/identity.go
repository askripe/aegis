package registry

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strings"
)

// NewInstanceID uses POD_NAME when set and otherwise appends six random
// lowercase hexadecimal characters to a normalized hostname.
func NewInstanceID() (string, error) {
	return MakeInstanceID(os.Getenv("POD_NAME"), "", rand.Reader)
}

// MakeInstanceID is the deterministic seam used by role startup and tests. A
// blank hostname asks os.Hostname. A set pod name is never silently rewritten.
func MakeInstanceID(podName, hostname string, random io.Reader) (string, error) {
	if podName != "" {
		if !instancePattern.MatchString(podName) {
			return "", errors.New("registry: POD_NAME is not a valid instance id")
		}
		return podName, nil
	}
	if hostname == "" {
		var err error
		hostname, err = os.Hostname()
		if err != nil {
			return "", err
		}
	}
	hostname = normalizeHostname(hostname)
	if random == nil {
		random = rand.Reader
	}
	var suffix [3]byte
	if _, err := io.ReadFull(random, suffix[:]); err != nil {
		return "", err
	}
	id := hostname + "-" + hex.EncodeToString(suffix[:])
	if len(id) > 63 {
		id = id[:63-7] + "-" + hex.EncodeToString(suffix[:])
	}
	id = strings.TrimRight(id, "-")
	if !instancePattern.MatchString(id) {
		return "", errors.New("registry: could not construct a valid instance id")
	}
	return id, nil
}

func normalizeHostname(hostname string) string {
	var builder strings.Builder
	lastDash := false
	for _, character := range strings.ToLower(hostname) {
		valid := character >= 'a' && character <= 'z' || character >= '0' && character <= '9'
		if valid {
			builder.WriteRune(character)
			lastDash = false
		} else if builder.Len() > 0 && !lastDash {
			builder.WriteByte('-')
			lastDash = true
		}
	}
	result := strings.Trim(builder.String(), "-")
	if result == "" {
		return "host"
	}
	return result
}
