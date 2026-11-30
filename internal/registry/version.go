package registry

import (
	"errors"
	"strconv"
	"strings"
)

// Version is a parsed Semantic Version 2.0.0. Build metadata is retained for
// serialization but ignored by Compare, as required by semver precedence.
type Version struct {
	Major, Minor, Patch uint64
	Prerelease          []string
	Build               []string
}

func ParseVersion(text string) (Version, error) {
	var version Version
	if text == "" || strings.TrimSpace(text) != text {
		return version, errors.New("empty or padded semantic version")
	}
	main := text
	if index := strings.IndexByte(main, '+'); index >= 0 {
		build := main[index+1:]
		main = main[:index]
		if strings.Contains(build, "+") || !validVersionIdentifiers(build, false) {
			return version, errors.New("invalid build metadata")
		}
		version.Build = strings.Split(build, ".")
	}
	if index := strings.IndexByte(main, '-'); index >= 0 {
		prerelease := main[index+1:]
		main = main[:index]
		if !validVersionIdentifiers(prerelease, true) {
			return version, errors.New("invalid prerelease")
		}
		version.Prerelease = strings.Split(prerelease, ".")
	}
	parts := strings.Split(main, ".")
	if len(parts) != 3 {
		return Version{}, errors.New("semantic version requires major.minor.patch")
	}
	values := []*uint64{&version.Major, &version.Minor, &version.Patch}
	for index, part := range parts {
		if part == "" || (len(part) > 1 && part[0] == '0') || !asciiDigits(part) {
			return Version{}, errors.New("invalid numeric version component")
		}
		value, err := strconv.ParseUint(part, 10, 64)
		if err != nil {
			return Version{}, errors.New("version component overflows uint64")
		}
		*values[index] = value
	}
	return version, nil
}

func validVersionIdentifiers(text string, prerelease bool) bool {
	if text == "" {
		return false
	}
	for _, part := range strings.Split(text, ".") {
		if part == "" {
			return false
		}
		for _, character := range part {
			if (character < 'a' || character > 'z') && (character < 'A' || character > 'Z') &&
				(character < '0' || character > '9') && character != '-' {
				return false
			}
		}
		if prerelease && asciiDigits(part) && len(part) > 1 && part[0] == '0' {
			return false
		}
	}
	return true
}

func asciiDigits(text string) bool {
	if text == "" {
		return false
	}
	for _, character := range text {
		if character < '0' || character > '9' {
			return false
		}
	}
	return true
}

func (v Version) Compare(other Version) int {
	for _, pair := range [][2]uint64{{v.Major, other.Major}, {v.Minor, other.Minor}, {v.Patch, other.Patch}} {
		if pair[0] < pair[1] {
			return -1
		}
		if pair[0] > pair[1] {
			return 1
		}
	}
	if len(v.Prerelease) == 0 || len(other.Prerelease) == 0 {
		switch {
		case len(v.Prerelease) == 0 && len(other.Prerelease) != 0:
			return 1
		case len(v.Prerelease) != 0 && len(other.Prerelease) == 0:
			return -1
		default:
			return 0
		}
	}
	for index := 0; index < len(v.Prerelease) && index < len(other.Prerelease); index++ {
		left, right := v.Prerelease[index], other.Prerelease[index]
		if left == right {
			continue
		}
		leftNumeric, rightNumeric := asciiDigits(left), asciiDigits(right)
		switch {
		case leftNumeric && rightNumeric:
			leftNumber, leftErr := strconv.ParseUint(left, 10, 64)
			rightNumber, rightErr := strconv.ParseUint(right, 10, 64)
			if leftErr == nil && rightErr == nil {
				if leftNumber < rightNumber {
					return -1
				}
				return 1
			}
			// Semver numeric identifiers are compared by magnitude even when an
			// implementation's machine integer cannot hold them.
			left = strings.TrimLeft(left, "0")
			right = strings.TrimLeft(right, "0")
			if len(left) != len(right) {
				if len(left) < len(right) {
					return -1
				}
				return 1
			}
			if left < right {
				return -1
			}
			return 1
		case leftNumeric:
			return -1
		case rightNumeric:
			return 1
		default:
			if left < right {
				return -1
			}
			return 1
		}
	}
	if len(v.Prerelease) < len(other.Prerelease) {
		return -1
	}
	if len(v.Prerelease) > len(other.Prerelease) {
		return 1
	}
	return 0
}

func CompareVersions(left, right string) (int, error) {
	leftVersion, err := ParseVersion(left)
	if err != nil {
		return 0, err
	}
	rightVersion, err := ParseVersion(right)
	if err != nil {
		return 0, err
	}
	return leftVersion.Compare(rightVersion), nil
}
