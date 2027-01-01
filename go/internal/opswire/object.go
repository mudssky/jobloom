package opswire

import (
	"bytes"
	"encoding/json"
	"unicode/utf8"
)

type object = map[string]any

// Depth is counted from the declaration (0) including scalar and null
// leaves. Each object, not the entire document, has its own member budget.
const (
	maxValueDepth    = 8
	maxObjectMembers = 128
)

// ParseObject rejects duplicate keys. A regular map unmarshal silently accepts duplicate keys. Parse just the
// shallow Ops envelopes, retaining integer lexemes and exact field names.
func ParseObject(raw []byte) (object, bool) {
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return nil, false
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	value, ok := parseValue(d, 0)
	o, isObject := value.(object)
	return o, ok && isObject
}

func parseValue(d *json.Decoder, depth int) (any, bool) {
	if depth > maxValueDepth {
		return nil, false
	}
	token, err := d.Token()
	if err != nil {
		return nil, false
	}
	switch token {
	case json.Delim('{'):
		o := make(object)
		for d.More() {
			k, _ := d.Token()
			name, ok := k.(string)
			if _, duplicate := o[name]; !ok || duplicate || len(o) >= maxObjectMembers {
				return nil, false
			}
			v, ok := parseValue(d, depth+1)
			if !ok {
				return nil, false
			}
			o[name] = v
		}
		end, err := d.Token()
		return o, err == nil && end == json.Delim('}')
	case json.Delim('['):
		a := make([]any, 0)
		for d.More() {
			v, ok := parseValue(d, depth+1)
			if !ok || len(a) >= 8192 {
				return nil, false
			}
			a = append(a, v)
		}
		end, err := d.Token()
		return a, err == nil && end == json.Delim(']')
	default:
		return token, true
	}
}
