package effector

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
)

var semverPattern = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:[-+][0-9A-Za-z.-]+)?$`)

// ConsumerSpec is the exact durable configuration owned by EFC-5.
type ConsumerSpec struct {
	Name          string
	FilterSubject string
	ExplicitAck   bool
	DeliverNew    bool
	BackOff       []time.Duration
	MaxAckPending int
	AckWait       time.Duration
	MaxDeliver    int
	Concurrency   int
}

// OperationConsumerSpec derives every shared setting from the manifest.
func OperationConsumerSpec(target, op string, manifest OperationManifest) ConsumerSpec {
	limits := normalizeLimits(manifest.Limits)
	return ConsumerSpec{
		Name: "eff-" + target + "-" + op, FilterSubject: commandSubject(target, op),
		ExplicitAck: true, DeliverNew: true, BackOff: nil,
		MaxAckPending: limits.MaxInFlight, AckWait: limits.AttemptTimeout + 10*time.Second,
		MaxDeliver:  limits.MaxAttempts + 3*(1+limits.RepeatMax) + limits.DeferMax + limits.LockMax,
		Concurrency: limits.Concurrency,
	}
}

// ManifestConsumerSpecs lists only operations supported by this instance.
func ManifestConsumerSpecs(manifest Manifest) []ConsumerSpec {
	names := make([]string, 0, len(manifest.Ops))
	for name := range manifest.Ops {
		names = append(names, name)
	}
	sort.Strings(names)
	specs := make([]ConsumerSpec, 0, len(names))
	for _, name := range names {
		specs = append(specs, OperationConsumerSpec(manifest.Target, name, manifest.Ops[name]))
	}
	return specs
}

// RecheckConsumerSpec applies read-style delivery bounds to EFC-19.
func RecheckConsumerSpec(target string, manifest Manifest) ConsumerSpec {
	maxPending := 1
	maxDeliver := 1
	ackWait := time.Duration(0)
	for _, op := range manifest.Ops {
		limits := normalizeLimits(op.Limits)
		if limits.MaxInFlight > maxPending {
			maxPending = limits.MaxInFlight
		}
		if limits.AttemptTimeout+10*time.Second > ackWait {
			ackWait = limits.AttemptTimeout + 10*time.Second
		}
		deliver := limits.MaxAttempts + 3 // repeat_max, defer_max and lock_max are zero for a read.
		if deliver > maxDeliver {
			maxDeliver = deliver
		}
	}
	return ConsumerSpec{Name: RecheckConsumerName(target), FilterSubject: RecheckSubject(target),
		ExplicitAck: true, DeliverNew: true, MaxAckPending: maxPending, AckWait: ackWait,
		MaxDeliver: maxDeliver, Concurrency: 1}
}

// AttemptNumber excludes limiter, lock and reconciliation deliveries.
func AttemptNumber(numDelivered uint64, record DeferRecord) (int, error) {
	if numDelivered == 0 || record.Count < 0 || record.LockCount < 0 || record.ReconcileCount < 0 {
		return 0, fmt.Errorf("effector: invalid delivery accounting")
	}
	attempt := numDelivered
	for _, excluded := range []int{record.Count, record.LockCount, record.ReconcileCount} {
		if uint64(excluded) >= attempt {
			return 0, fmt.Errorf("effector: delivery accounting underflow")
		}
		attempt -= uint64(excluded)
	}
	return int(attempt), nil
}

// CompareVersions returns -1, 0 or 1 for semantic versions. Build metadata does
// not affect precedence; prerelease identifiers follow semver numeric rules.
func CompareVersions(left, right string) (int, error) {
	l, err := parseVersion(left)
	if err != nil {
		return 0, err
	}
	r, err := parseVersion(right)
	if err != nil {
		return 0, err
	}
	for index := 0; index < 3; index++ {
		if comparison := compareNumericIdentifiers(l.nums[index], r.nums[index]); comparison != 0 {
			return comparison, nil
		}
	}
	return comparePrerelease(l.pre, r.pre), nil
}

type parsedVersion struct {
	nums [3]string
	pre  string
}

func parseVersion(value string) (parsedVersion, error) {
	if !semverPattern.MatchString(value) {
		return parsedVersion{}, fmt.Errorf("effector: invalid semantic version")
	}
	base := strings.SplitN(value, "+", 2)[0]
	if plus := strings.Index(value, "+"); plus >= 0 && !validVersionIdentifiers(value[plus+1:], false) {
		return parsedVersion{}, fmt.Errorf("effector: invalid semantic version build metadata")
	}
	parts := strings.SplitN(base, "-", 2)
	numbers := strings.Split(parts[0], ".")
	var parsed parsedVersion
	copy(parsed.nums[:], numbers)
	if len(parts) == 2 {
		if !validVersionIdentifiers(parts[1], true) {
			return parsedVersion{}, fmt.Errorf("effector: invalid semantic version prerelease")
		}
		parsed.pre = parts[1]
	}
	return parsed, nil
}

func validVersionIdentifiers(value string, prerelease bool) bool {
	if value == "" {
		return false
	}
	for _, identifier := range strings.Split(value, ".") {
		if identifier == "" {
			return false
		}
		for _, character := range identifier {
			if (character < '0' || character > '9') && (character < 'A' || character > 'Z') &&
				(character < 'a' || character > 'z') && character != '-' {
				return false
			}
		}
		if prerelease && len(identifier) > 1 && identifier[0] == '0' && numericVersionIdentifier(identifier) {
			return false
		}
	}
	return true
}

func numericVersionIdentifier(value string) bool {
	if value == "" {
		return false
	}
	for _, character := range value {
		if character < '0' || character > '9' {
			return false
		}
	}
	return true
}

func compareNumericIdentifiers(left, right string) int {
	if len(left) < len(right) {
		return -1
	}
	if len(left) > len(right) {
		return 1
	}
	if left < right {
		return -1
	}
	if left > right {
		return 1
	}
	return 0
}

func comparePrerelease(left, right string) int {
	if left == right {
		return 0
	}
	if left == "" {
		return 1
	}
	if right == "" {
		return -1
	}
	leftParts, rightParts := strings.Split(left, "."), strings.Split(right, ".")
	for index := 0; index < len(leftParts) && index < len(rightParts); index++ {
		l, r := leftParts[index], rightParts[index]
		if l == r {
			continue
		}
		lNumeric, rNumeric := numericVersionIdentifier(l), numericVersionIdentifier(r)
		switch {
		case lNumeric && rNumeric:
			return compareNumericIdentifiers(l, r)
		case lNumeric:
			return -1
		case rNumeric:
			return 1
		case l < r:
			return -1
		default:
			return 1
		}
	}
	if len(leftParts) < len(rightParts) {
		return -1
	}
	return 1
}

// ConsumerUpdateAllowed applies the rolling-version update rule.
func ConsumerUpdateAllowed(instanceVersion, catalogVersion string) (bool, error) {
	if catalogVersion == "" {
		return true, nil
	}
	comparison, err := CompareVersions(instanceVersion, catalogVersion)
	return comparison >= 0, err
}
