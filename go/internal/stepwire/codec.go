// Package stepwire defines the storage-independent limits and JSON profile
// shared by the handler and all owner adapters.
package stepwire

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strconv"
	"unicode/utf8"
)

// Limits count the stored JSON bytes, not envelope escapes or decoded runes.
const (
	MaxCount = 32
	MaxBytes = 4096
	MaxTotal = 16384
	MaxDepth = 16
)

var keyPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.-]{0,47}@v[1-9][0-9]{0,8}$`)

// ValidKey accepts only explicit portable business versions.
func ValidKey(key string) bool { return keyPattern.MatchString(key) }

// ValidResult rejects lossy inputs that encoding/json would silently
// normalize, including unpaired surrogate escapes and duplicate object keys.
func ValidResult(raw []byte) bool {
	if len(raw) > MaxBytes || !utf8.Valid(raw) || !json.Valid(raw) || !ValidSurrogates(raw) {
		return false
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	return value(d, 0)
}

// ValidSurrogates scans syntactically valid JSON before the decoder can
// replace malformed escape sequences by the (also legal) replacement rune.
func ValidSurrogates(raw []byte) bool {
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			continue
		}
		i++
		if i >= len(raw) {
			return false
		}
		if raw[i] != 'u' {
			continue
		}
		if i+5 > len(raw) {
			return false
		}
		u, _ := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		i += 4
		if u < 0xd800 || u > 0xdfff {
			continue
		}
		if u >= 0xdc00 || i+7 > len(raw) || string(raw[i+1:i+3]) != `\u` {
			return false
		}
		low, _ := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
		if low < 0xdc00 || low > 0xdfff {
			return false
		}
		i += 6
	}
	return true
}

func value(d *json.Decoder, depth int) bool {
	if depth > MaxDepth {
		return false
	}
	tok, err := d.Token()
	if err != nil {
		return false
	}
	switch t := tok.(type) {
	case json.Number:
		n, err := t.Int64()
		return err == nil && n >= -9007199254740991 && n <= 9007199254740991
	case json.Delim:
		seen := map[string]bool{}
		for d.More() {
			if t == '{' {
				k, err := d.Token()
				name, ok := k.(string)
				if err != nil || !ok || seen[name] {
					return false
				}
				seen[name] = true
			}
			if !value(d, depth+1) {
				return false
			}
		}
		_, err := d.Token()
		return err == nil
	default:
		return true
	}
}
