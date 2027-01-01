package opswire

import (
	"bytes"
	"encoding/json"
	"unicode/utf8"
)

// ConfigAction is the bounded mutation envelope shared by HTTP and federation.
// The embedded document is a merge patch, not a storage row.
type ConfigAction struct {
	ScopeType        string          `json:"scope_type"`
	ScopeID          string          `json:"scope_id"`
	Namespace        string          `json:"namespace,omitempty"`
	Config           json.RawMessage `json:"config,omitempty"`
	ExpectedRevision *int64          `json:"expected_revision,omitempty"`
	UpdatedBy        string          `json:"updated_by,omitempty"`
}

// DecodeConfigAction rejects missing targets, duplicate or case-folded keys,
// and explicit nulls before SDK defaults can turn them into a different write.
func DecodeConfigAction(raw []byte, deleting bool) (ConfigAction, bool) {
	var action ConfigAction
	if len(raw) > 64<<10 || !utf8.Valid(raw) || !json.Valid(raw) {
		return action, false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if token, _ := dec.Token(); token != json.Delim('{') {
		return action, false
	}
	fields := map[string]any{"scope_type": &action.ScopeType, "scope_id": &action.ScopeID, "namespace": &action.Namespace}
	if !deleting {
		fields["config"] = &action.Config
		fields["expected_revision"] = &action.ExpectedRevision
		fields["updated_by"] = &action.UpdatedBy
	}
	for dec.More() {
		key, _ := dec.Token()
		name, ok := key.(string)
		dst := fields[name]
		if !ok || dst == nil || dec.Decode(dst) != nil {
			return action, false
		}
		delete(fields, name)
		switch name {
		case "namespace":
			if !ValidText(action.Namespace) || utf8.RuneCountInString(action.Namespace) > 64 {
				return action, false
			}
		case "updated_by":
			if !ValidText(action.UpdatedBy) || utf8.RuneCountInString(action.UpdatedBy) > 255 {
				return action, false
			}
		case "expected_revision":
			if action.ExpectedRevision == nil || *action.ExpectedRevision < 0 {
				return action, false
			}
		}
	}
	validTarget := ValidText(action.ScopeType) && ValidText(action.ScopeID) && utf8.RuneCountInString(action.ScopeID) <= 255
	return action, validTarget && (deleting || len(action.Config) > 0 && action.Config[0] == '{')
}
