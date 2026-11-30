// Package config reads aegis.yaml and the NATS_PASSWORD and YOUTRACK_TOKEN
// environment variables, validates their closed required shape, and avoids
// exposing configured values in errors.
// See openspec/specs/process-lifecycle/design.md, "Implementation map".
// See openspec/specs/process-lifecycle/spec.md, IF-18.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// DefaultPath is the default value of the -config command-line flag.
const DefaultPath = "/etc/aegis/aegis.yaml"

// PasswordEnv names the environment variable holding the password for nats.user.
// The value is never read from the configuration file or logged.
// See openspec/specs/process-lifecycle/spec.md, IF-18 and IF-20.
const PasswordEnv = "NATS_PASSWORD"

// TokenEnv names the environment variable holding the YouTrack token. The value
// is never read from the configuration file, logged, or included in an error.
// See openspec/specs/ticketing/spec.md, YT-18.
// See openspec/specs/process-lifecycle/spec.md, IF-20.
const TokenEnv = "YOUTRACK_TOKEN"

// Config is the validated core configuration. NATSPassword and YouTrackToken
// are secrets; no error or log record may contain them or another configured value.
// See openspec/specs/process-lifecycle/spec.md, IF-18 and IF-20.
type Config struct {
	NATSURL           string // nats.url
	NATSUser          string // nats.user
	NATSStream        string // nats.stream
	NATSKVBucket      string // nats.kv_bucket
	NATSRecordsBucket string // nats.records_bucket
	HTTPListen        string // http.listen
	YouTrackBaseURL   string // youtrack.base_url: required, with http or https and a host
	ProceduresDir     string // procedures.dir: required directory of active procedure files
	NATSPassword      string // the environment variable NATS_PASSWORD
	YouTrackToken     string // the environment variable YOUTRACK_TOKEN
}

// ErrInvalid is wrapped by every Load error about a missing, empty, duplicate,
// non-scalar, or malformed setting. Error text names settings, never values.
// See openspec/specs/process-lifecycle/spec.md, IF-18.
var ErrInvalid = errors.New("config: invalid configuration")

// keys lists the settings Load reads, in check order. Unknown keys are ignored.
// See openspec/specs/process-lifecycle/spec.md, IF-18.
var keys = []string{
	"nats.url", "nats.user", "nats.stream", "nats.kv_bucket", "nats.records_bucket",
	"http.listen", "youtrack.base_url", "procedures.dir",
}

// Load reads the file at path and obtains both secrets through getenv. It
// reports all missing or empty required names before form validation. Required
// values must be scalar and unique; NATS and YouTrack URLs need an accepted
// scheme and host; the listener needs a decimal port and may have an empty host.
// Every error names settings or variables without exposing their values.
// See openspec/specs/process-lifecycle/spec.md, IF-18.
func Load(path string, getenv func(string) string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("config: read %s: %w", path, err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		// A parser error can quote input, so replace it with a value-safe error.
		return Config{}, fmt.Errorf("%w: %s is not a YAML document", ErrInvalid, path)
	}
	var root *yaml.Node // nil for an empty file: every key is missing
	if len(doc.Content) > 0 {
		root = resolve(doc.Content[0])
		if root.Kind != yaml.MappingNode {
			return Config{}, fmt.Errorf("%w: %s is not a YAML mapping of the aegis.yaml form", ErrInvalid, path)
		}
	}
	vals := make(map[string]string, len(keys))
	for _, key := range keys {
		v, err := scalar(root, key)
		if err != nil {
			return Config{}, err
		}
		vals[key] = v
	}
	// yaml.v3 also refuses a document it can only parse as a node tree, such as
	// a duplicate key in an otherwise ignored mapping.
	var probe any
	if err := yaml.Unmarshal(raw, &probe); err != nil {
		return Config{}, fmt.Errorf("%w: %s is not a YAML document of the aegis.yaml form", ErrInvalid, path)
	}
	c := Config{
		NATSURL:           vals["nats.url"],
		NATSUser:          vals["nats.user"],
		NATSStream:        vals["nats.stream"],
		NATSKVBucket:      vals["nats.kv_bucket"],
		NATSRecordsBucket: vals["nats.records_bucket"],
		HTTPListen:        vals["http.listen"],
		YouTrackBaseURL:   vals["youtrack.base_url"],
		ProceduresDir:     vals["procedures.dir"],
		NATSPassword:      getenv(PasswordEnv),
		YouTrackToken:     getenv(TokenEnv),
	}
	required := []struct{ key, val string }{
		{"nats.url", c.NATSURL},
		{"nats.user", c.NATSUser},
		{"nats.stream", c.NATSStream},
		{"nats.kv_bucket", c.NATSKVBucket},
		{"nats.records_bucket", c.NATSRecordsBucket},
		{"http.listen", c.HTTPListen},
		{"youtrack.base_url", c.YouTrackBaseURL},
		{"procedures.dir", c.ProceduresDir},
		{PasswordEnv, c.NATSPassword},
		{TokenEnv, c.YouTrackToken},
	}
	// Name every missing or empty required setting in the stable order above;
	// the combined error still wraps ErrInvalid.
	var missing []string
	for _, r := range required {
		if strings.Trim(r.val, " ") == "" { // a value of only spaces counts as empty
			missing = append(missing, r.key+" is missing or empty")
		}
	}
	if len(missing) > 0 {
		return Config{}, missingError(strings.Join(missing, "\n"))
	}
	if !validNATSURL(c.NATSURL) {
		return Config{}, fmt.Errorf("%w: nats.url is not a URL with scheme nats or tls and a host", ErrInvalid)
	}
	if !validHTTPURL(c.YouTrackBaseURL) {
		return Config{}, fmt.Errorf("%w: youtrack.base_url is not a URL with scheme http or https and a host", ErrInvalid)
	}
	if !validListen(c.HTTPListen) {
		return Config{}, fmt.Errorf("%w: http.listen is not of the form host:port with a decimal port 0-65535", ErrInvalid)
	}
	return c, nil
}

// scalar returns the value of key ("section.name") under root as text; a missing
// key, section or null value gives "". A section that is not a mapping, a value
// that is not a scalar and a key or section given twice are errors naming key,
// never the value.
// See openspec/specs/process-lifecycle/spec.md, IF-18.
func scalar(root *yaml.Node, key string) (string, error) {
	section, name, _ := strings.Cut(key, ".")
	sec, twice := child(root, section)
	if twice {
		return "", fmt.Errorf("%w: %s is not readable (the section %s is given more than once)", ErrInvalid, key, section)
	}
	if sec == nil {
		return "", nil
	}
	if sec.Kind != yaml.MappingNode {
		if isNull(sec) {
			return "", nil
		}
		return "", fmt.Errorf("%w: %s is not a string (the section %s is not a mapping)", ErrInvalid, key, section)
	}
	v, twice := child(sec, name)
	if twice {
		return "", fmt.Errorf("%w: %s is given more than once", ErrInvalid, key)
	}
	if v == nil || isNull(v) {
		return "", nil
	}
	if v.Kind != yaml.ScalarNode {
		return "", fmt.Errorf("%w: %s is not a string", ErrInvalid, key)
	}
	return v.Value, nil
}

// child returns the value node of name in the mapping m (nil if m is nil or has
// no such key); twice reports a name given more than once in m itself. A key
// m lacks is looked up in the mappings its merge key "<<" names, following
// yaml.v3 v3.0.1 precedence: direct keys win, then earlier merged mappings.
func child(m *yaml.Node, name string) (found *yaml.Node, twice bool) {
	if m == nil {
		return nil, false
	}
	var merges []*yaml.Node
	for i := 0; i+1 < len(m.Content); i += 2 {
		k := resolve(m.Content[i])
		if k.Kind != yaml.ScalarNode {
			continue
		}
		if isMerge(k) {
			merges = append(merges, resolve(m.Content[i+1]))
			continue
		}
		if k.Value == name {
			if found != nil {
				return nil, true
			}
			found = resolve(m.Content[i+1])
		}
	}
	if found != nil {
		return found, false
	}
	for _, mg := range merges {
		var from []*yaml.Node
		switch mg.Kind {
		case yaml.MappingNode:
			from = []*yaml.Node{mg}
		case yaml.SequenceNode:
			for _, it := range mg.Content {
				from = append(from, resolve(it))
			}
		}
		for _, f := range from {
			if f.Kind != yaml.MappingNode {
				continue
			}
			if v, _ := child(f, name); v != nil {
				return v, false
			}
		}
	}
	return nil, false
}

// isMerge reports whether k is the YAML merge key "<<", by the test of yaml.v3
// v3.0.1 (decode.go isMerge).
func isMerge(k *yaml.Node) bool {
	return k.Kind == yaml.ScalarNode && k.Value == "<<" && (k.Tag == "" || k.Tag == "!" || k.Tag == "!!merge")
}

// resolve follows a YAML alias to the node it names.
func resolve(n *yaml.Node) *yaml.Node {
	for n.Kind == yaml.AliasNode && n.Alias != nil {
		n = n.Alias
	}
	return n
}

func isNull(n *yaml.Node) bool {
	return n.Kind == yaml.ScalarNode && n.Tag == "!!null"
}

// validNATSURL reports whether s uses the accepted NATS URL schemes and a host.
// See openspec/specs/process-lifecycle/spec.md, IF-18.
func validNATSURL(s string) bool {
	u, err := url.Parse(s)
	if err != nil {
		return false
	}
	return (u.Scheme == "nats" || u.Scheme == "tls") && u.Hostname() != ""
}

// validHTTPURL reports whether s uses http or https and has a host. HTTP remains
// valid so isolated tests can use a loopback YouTrack double.
// See openspec/specs/ticketing/spec.md, YT-18.
func validHTTPURL(s string) bool {
	u, err := url.Parse(s)
	if err != nil {
		return false
	}
	return (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != ""
}

// validListen reports whether s is host:port with a decimal port from 0 through
// 65535. The host may be empty, as in ":8080".
// See openspec/specs/process-lifecycle/spec.md, IF-18.
func validListen(s string) bool {
	_, port, err := net.SplitHostPort(s)
	if err != nil || port == "" || len(port) > 5 || strings.Trim(port, "0123456789") != "" {
		return false
	}
	n, err := strconv.Atoi(port)
	return err == nil && n <= 65535
}

// missingError reports one line per missing or empty required name and wraps
// ErrInvalid.
// See openspec/specs/process-lifecycle/spec.md, IF-18.
type missingError string

func (e missingError) Error() string { return string(e) }

// Unwrap returns ErrInvalid.
func (e missingError) Unwrap() error { return ErrInvalid }
