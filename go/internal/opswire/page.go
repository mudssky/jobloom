// Package opswire defines v1 value and pagination rules shared by the SDK
// and federation relay. It does not authorize requests or read from stores.
package opswire

import (
	"encoding/base64"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// Wire limits exclude the extra row fetched to detect the next page.
const (
	DefaultLimit = 50
	MaxLimit     = 200
	MaxCursorLen = 1024
)

// ValidText rejects blank, malformed or control-bearing names.
func ValidText(s string) bool {
	return utf8.ValidString(s) && strings.TrimSpace(s) != "" && strings.IndexFunc(s, unicode.IsControl) < 0
}

// ValidID checks a single decoded resource identifier.
func ValidID(s string) bool {
	return ValidText(s) && s != "." && s != ".." && !strings.ContainsAny(s, "/\\")
}

// ValidInstant checks the v1 range before UnixMilli can wrap an extreme year.
func ValidInstant(t time.Time) bool {
	return !t.Before(time.UnixMilli(0)) && t.Before(time.UnixMilli(100_000_000_000_000))
}

// ParseLimit validates an explicit decimal page size.
func ParseLimit(s string) (int, bool) {
	n, err := strconv.Atoi(s)
	return n, err == nil && n >= 1 && n <= MaxLimit && strconv.Itoa(n) == s
}

// EncodeCursor identifies the last returned row, not the lookahead.
func EncodeCursor(t time.Time, id string) string {
	boundary := strconv.FormatInt(t.UnixMilli(), 10) + ":" + id
	return base64.RawURLEncoding.EncodeToString([]byte(boundary))
}

// DecodeCursor splits only the first colon because an ID may contain colons.
func DecodeCursor(cursor string) (time.Time, string, bool) {
	if len(cursor) == 0 || len(cursor) > MaxCursorLen {
		return time.Time{}, "", false
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return time.Time{}, "", false
	}
	stamp, id, ok := strings.Cut(string(raw), ":")
	ms, err := strconv.ParseInt(stamp, 10, 64)
	t := time.UnixMilli(ms).UTC()
	// A round trip rejects both noncanonical decimals and alternate base64 spellings.
	if !ok || err != nil || !ValidID(id) || !ValidInstant(t) || EncodeCursor(t, id) != cursor {
		return time.Time{}, "", false
	}
	return t, id, true
}
