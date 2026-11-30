// Package youtrack implements the v2 YouTrack external effector. It is the
// only package in this target that makes YouTrack REST calls.
package youtrack

import (
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
)

const AegisIDField = "Aegis ID"

var (
	issueMarkerPattern   = regexp.MustCompile(`^aegis2i[0-9a-f]{64}e(?:0|[1-9][0-9]*)$`)
	commentPartPattern   = regexp.MustCompile(`^v2:[a-z0-9_]{1,24}:[A-Za-z0-9._-]{1,100}$`)
	markerPrefixPattern  = regexp.MustCompile(`^v[12]:[a-z0-9_]{1,24}:[A-Za-z0-9._-]{0,100}$`)
	commentIDPattern     = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	summaryPrefixPattern = regexp.MustCompile(`^[A-Za-z0-9 _-]{1,40}$`)
)

func validIssueMarker(marker string) bool { return issueMarkerPattern.MatchString(marker) }
func validPart(part string) bool          { return commentPartPattern.MatchString(part) }

func partLine(part string) string { return "Aegis-Part-ID: " + part }

func hasPart(text, part string) bool {
	line := partLine(part)
	for _, candidate := range strings.Split(text, "\n") {
		if candidate == line {
			return true
		}
	}
	return false
}

func countParts(text string) int {
	count := 0
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "Aegis-Part-ID: ") && validPart(strings.TrimPrefix(line, "Aegis-Part-ID: ")) {
			count++
		}
	}
	return count
}

// validateText applies PRIM-16's UTF-8 and control rules with the operation's
// byte limit. Marker-looking input is never accepted from a module.
func validateText(text string, maxBytes int) *effector.Error {
	if len(text) > maxBytes || !utf8.ValidString(text) {
		return effector.Failure(effector.ClassInvalid, primitive.CodeBadText)
	}
	for _, r := range text {
		if (r < 0x20 && r != '\n' && r != '\t') || r == 0x7f {
			return effector.Failure(effector.ClassInvalid, primitive.CodeBadText)
		}
	}
	for _, line := range strings.Split(text, "\n") {
		lower := strings.ToLower(line)
		if !strings.HasPrefix(lower, "aegis-") {
			continue
		}
		firstSpace := strings.IndexByte(lower, ' ')
		marker := strings.Index(lower, "-id:")
		if marker >= 0 && (firstSpace < 0 || marker < firstSpace) {
			return effector.Failure(effector.ClassInvalid, primitive.CodeMarkerInText)
		}
	}
	return nil
}

func ownComment(login string, comment rawComment) bool {
	kind, marker, valid := primitive.FinalCommentMarker(comment.Text)
	return login != "" && comment.Author.Login == login && valid && kind != "" && marker != ""
}

func commentIdentity(login string, comment rawComment) (kind, marker string, own bool) {
	kind, marker, valid := primitive.FinalCommentMarker(comment.Text)
	if !valid || login == "" || comment.Author.Login != login {
		return "", "", false
	}
	return kind, marker, true
}

func appendPartText(oldText, addition, part string) (string, *effector.Error) {
	kind, marker, ok := primitive.FinalCommentMarker(oldText)
	if !ok {
		return "", effector.Failure(effector.ClassPrecondition, primitive.CodeNotOwnComment)
	}
	last := primitive.MarkerLine(kind, marker)
	base := strings.TrimSuffix(oldText, last)
	base = strings.TrimSuffix(base, "\n")
	var builder strings.Builder
	builder.WriteString(base)
	builder.WriteString("\n\n")
	builder.WriteString(addition)
	if addition != "" && !strings.HasSuffix(addition, "\n") {
		builder.WriteByte('\n')
	}
	builder.WriteString(partLine(part))
	builder.WriteByte('\n')
	builder.WriteString(last)
	result := builder.String()
	if len(result) > 16<<10 {
		return "", effector.Failure(effector.ClassPrecondition, primitive.CodeCommentFull)
	}
	return result, nil
}
