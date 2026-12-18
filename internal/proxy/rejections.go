package proxy

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
)

// Quick sometimes reports two conditions as an ordinary assistant reply
// instead of an error frame. Ported from magpie-aws-quick (MIT) and the
// arrry-07 fork's content-rejection fix:
//
//   - usage exhaustion: the whole reply is "You've reached your usage limit.
//     Check your profile for details." Passing it through would bill and
//     return the sentence as a normal answer.
//   - content rejection: the whole reply is "That content did not pass our
//     automated check." This is about the request, not the account.
//
// Only exact whole-reply matches count, so a normal answer that quotes either
// sentence is unaffected.

// ErrUsageLimit marks an account whose Quick usage window is exhausted. The
// request moves to another account and the exhausted one cools down for a
// while; it is never disabled.
var ErrUsageLimit = errors.New("quick usage limit reached")

// ErrContentFilter marks a request Quick refused on content grounds. It is
// returned to the caller as 400 and never counts against the account.
var ErrContentFilter = errors.New("quick content check rejected the request")

var usageLimitPhrases = []string{
	"you've reached your usage limit. check your profile for details.",
	"you have reached your usage limit. check your profile for details.",
}

var usageLimitExact = regexp.MustCompile(`^you(?:'ve| have) reached your usage limit\.\s*check your profile for details\.?$`)

var contentRejectionPhrases = []string{
	"that content did not pass our automated check.",
	"that content did not pass our automated check. try asking again - a small rephrase usually helps.",
}

var whitespaceRun = regexp.MustCompile(`\s+`)

func normalizeReply(text string) string {
	text = strings.ToLower(strings.TrimSpace(text))
	text = strings.NewReplacer("‘", "'", "’", "'", "–", "-", "—", "-").Replace(text)
	return whitespaceRun.ReplaceAllString(text, " ")
}

func isUsageLimitReply(text string) bool {
	norm := normalizeReply(text)
	return norm != "" && len(norm) <= 140 && usageLimitExact.MatchString(norm)
}

func isContentRejectionReply(text string) bool {
	norm := normalizeReply(text)
	for _, phrase := range contentRejectionPhrases {
		if norm == phrase {
			return true
		}
	}
	return false
}

// mayBecomeRejectionReply reports whether streamed text so far could still
// turn into one of the sentences above. The stream holds such text back so
// the client never sees it if the reply turns out to be a rejection.
func mayBecomeRejectionReply(text string) bool {
	norm := strings.TrimLeft(normalizeReply(text), " ")
	if norm == "" {
		return true
	}
	if len(norm) > 160 {
		return false
	}
	for _, list := range [][]string{usageLimitPhrases, contentRejectionPhrases} {
		for _, phrase := range list {
			if strings.HasPrefix(phrase, norm) {
				return true
			}
		}
	}
	return false
}

// rejectionFromReply converts a whole-reply rejection into a typed error.
func rejectionFromReply(text string) error {
	switch {
	case isUsageLimitReply(text):
		return &UpstreamError{StatusCode: http.StatusTooManyRequests, Code: "usage_limit", Err: ErrUsageLimit}
	case isContentRejectionReply(text):
		return &UpstreamError{StatusCode: http.StatusBadRequest, Code: "content_filter",
			Err: fmt.Errorf("%w: %s", ErrContentFilter, strings.TrimSpace(text))}
	}
	return nil
}

// rejectionFromEvent classifies error and guardrail frames. guardrail_blocked
// is always a content rejection; an error frame is one when its message is the
// rejection sentence, and a usage limit when any type field says usage_limit.
func rejectionFromEvent(eventType, message, code string, payload json.RawMessage) error {
	if isUsageLimitCode(code) || payloadHasUsageLimit(payload) {
		return &UpstreamError{StatusCode: http.StatusTooManyRequests, Code: "usage_limit", Err: ErrUsageLimit}
	}
	rejected := strings.HasPrefix(normalizeReply(message), contentRejectionPhrases[0])
	if eventType == "guardrail_blocked" || rejected {
		detail := strings.TrimSpace(message)
		if detail == "" {
			detail = eventType
		}
		return &UpstreamError{StatusCode: http.StatusBadRequest, Code: "content_filter",
			Err: fmt.Errorf("%w: %s", ErrContentFilter, detail)}
	}
	return nil
}

func isUsageLimitCode(code string) bool {
	return strings.EqualFold(strings.TrimSpace(code), "usage_limit")
}

func payloadHasUsageLimit(payload json.RawMessage) bool {
	if len(payload) == 0 {
		return false
	}
	var fields map[string]any
	if json.Unmarshal(payload, &fields) != nil {
		return false
	}
	for _, key := range []string{"error_type", "errorType", "failure_type", "failureType", "code", "reason", "error", "type"} {
		if value, ok := fields[key].(string); ok && isUsageLimitCode(value) {
			return true
		}
	}
	return false
}
