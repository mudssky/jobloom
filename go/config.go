package jobloom

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
)

// ConfigScopeType identifies the precedence tier of a dynamic config entry.
// Effective resolution merges tiers in ascending order: global < service < queue < worker.
type ConfigScopeType string

const (
	ConfigScopeGlobal  ConfigScopeType = "global"
	ConfigScopeService ConfigScopeType = "service"
	ConfigScopeQueue   ConfigScopeType = "queue"
	ConfigScopeWorker  ConfigScopeType = "worker"

	// ConfigNamespaceRuntime is the built-in namespace for hot-reloaded runtime controls.
	ConfigNamespaceRuntime = "runtime"
	// ConfigGlobalScopeID is the canonical scope_id for global-tier config entries.
	ConfigGlobalScopeID = "default"
)

// ConfigEntry represents one persisted dynamic configuration record (revision 0003).
type ConfigEntry struct {
	ScopeType ConfigScopeType `json:"scope_type"`
	ScopeID   string          `json:"scope_id"`
	Namespace string          `json:"namespace"`
	Config    json.RawMessage `json:"config_json"`
	Revision  int64           `json:"revision"`
	UpdatedBy string          `json:"updated_by,omitempty"`
	UpdatedAt time.Time       `json:"updated_at"`
}

// ConfigFilter applies exact conjunctive predicates when listing dynamic configs.
type ConfigFilter struct {
	Namespace string
	ScopeType ConfigScopeType
	ScopeID   string
}

// UpsertConfigRequest creates or updates a dynamic config entry.
type UpsertConfigRequest struct {
	ScopeType        ConfigScopeType
	ScopeID          string
	Namespace        string
	Config           json.RawMessage
	ExpectedRevision *int64
	UpdatedBy        string
}

// ConfigSchema represents a registered JSON Schema for a dynamic config namespace.
type ConfigSchema struct {
	Namespace   string          `json:"namespace"`
	Schema      json.RawMessage `json:"schema_json"`
	Description string          `json:"description,omitempty"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

// EffectiveConfig is the merged view across global, service, queue and worker tiers.
type EffectiveConfig struct {
	Namespace string          `json:"namespace"`
	Config    json.RawMessage `json:"config"`
	Revision  int64           `json:"revision"`
}

// RuntimeDynamicConfig represents the parsed built-in "runtime" namespace controls.
type RuntimeDynamicConfig struct {
	GlobalLimit         *int  `json:"global_limit,omitempty"`
	LocalLimit          *int  `json:"local_limit,omitempty"`
	Draining            *bool `json:"draining,omitempty"`
	PollIntervalMs      *int  `json:"poll_interval_ms,omitempty"`
	SchedulerIntervalMs *int  `json:"scheduler_interval_ms,omitempty"`
}

// ConfigChangeHandler is invoked when a subscribed dynamic config namespace changes.
type ConfigChangeHandler func(ctx context.Context, effective EffectiveConfig)

var (
	configNamespacePattern = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,63}$`)
	urlCredPattern         = regexp.MustCompile(`(?i)[a-z][a-z0-9+.-]*://[^/\s:@]+:[^/\s@]+@`)
	sensitiveWords         = map[string]bool{
		"password": true, "passwd": true, "pwd": true, "secret": true, "token": true,
		"cookie": true, "cookies": true, "apikey": true, "accesskey": true, "secretkey": true,
		"privatekey": true, "credential": true, "credentials": true, "authorization": true,
		"bearer": true, "dsn": true, "passphrase": true,
	}
	sensitivePairs = map[string]bool{
		"api_key": true, "access_key": true, "secret_key": true, "private_key": true,
		"auth_header": true, "session_id": true, "session_key": true, "connection_string": true,
		"client_secret": true, "refresh_token": true, "access_token": true,
	}
)

const runtimeSchemaLiteral = `{"type":"object","additionalProperties":false,"properties":{"global_limit":{"type":"integer","minimum":1,"maximum":100000,"title":"Global concurrency limit","description":"Cluster-wide concurrent running job ceiling across all workers"},"local_limit":{"type":"integer","minimum":1,"maximum":4096,"title":"Local concurrency limit","description":"Per-worker process concurrent slot ceiling"},"draining":{"type":"boolean","title":"Draining mode","description":"Pause claiming new jobs while allowing in-flight attempts to finish"},"poll_interval_ms":{"type":"integer","minimum":1,"maximum":86400000,"title":"Poll interval (ms)","description":"Fallback poll interval in milliseconds"},"scheduler_interval_ms":{"type":"integer","minimum":1,"maximum":86400000,"title":"Scheduler interval (ms)","description":"Schedule scan interval in milliseconds"}}}`

// BuiltinRuntimeConfigSchema returns the immutable built-in schema for the "runtime" namespace.
func BuiltinRuntimeConfigSchema() ConfigSchema {
	return ConfigSchema{
		Namespace:   ConfigNamespaceRuntime,
		Schema:      json.RawMessage(runtimeSchemaLiteral),
		Description: "Built-in worker runtime concurrency, draining, and polling controls",
		UpdatedAt:   time.UnixMilli(0).UTC(),
	}
}

// ValidConfigScopeType reports whether s is one of global, service, queue, or worker.
func ValidConfigScopeType(s ConfigScopeType) bool {
	return s == ConfigScopeGlobal || s == ConfigScopeService || s == ConfigScopeQueue || s == ConfigScopeWorker
}

// ValidConfigNamespace reports whether ns matches the canonical namespace identifier pattern.
func ValidConfigNamespace(ns string) bool {
	return configNamespacePattern.MatchString(ns)
}

// Normalize validates and applies defaults to an UpsertConfigRequest.
func (r UpsertConfigRequest) Normalize() (UpsertConfigRequest, error) {
	if !ValidConfigScopeType(r.ScopeType) {
		return UpsertConfigRequest{}, ErrInvalidArgument
	}
	if r.ScopeID == "" && r.ScopeType == ConfigScopeGlobal {
		r.ScopeID = ConfigGlobalScopeID
	}
	if !validName(r.ScopeID) {
		return UpsertConfigRequest{}, ErrInvalidArgument
	}
	if r.Namespace == "" {
		r.Namespace = ConfigNamespaceRuntime
	}
	if !ValidConfigNamespace(r.Namespace) {
		return UpsertConfigRequest{}, ErrInvalidArgument
	}
	if r.UpdatedBy != "" && !validName(r.UpdatedBy) {
		return UpsertConfigRequest{}, ErrInvalidArgument
	}
	if r.ExpectedRevision != nil && *r.ExpectedRevision < 0 {
		return UpsertConfigRequest{}, ErrInvalidArgument
	}
	if len(bytes.TrimSpace(r.Config)) == 0 {
		r.Config = json.RawMessage(`{}`)
	}
	obj, canonical, err := parseConfigObject(r.Config)
	if err != nil {
		return UpsertConfigRequest{}, err
	}
	if err := RejectSensitiveConfig(obj); err != nil {
		return UpsertConfigRequest{}, err
	}
	r.Config = canonical
	return r, nil
}

// Normalize validates a ConfigFilter.
func (f ConfigFilter) Normalize() (ConfigFilter, error) {
	if f.Namespace != "" && !ValidConfigNamespace(f.Namespace) {
		return ConfigFilter{}, ErrInvalidArgument
	}
	if f.ScopeType != "" && !ValidConfigScopeType(f.ScopeType) {
		return ConfigFilter{}, ErrInvalidArgument
	}
	if f.ScopeID != "" && !validName(f.ScopeID) {
		return ConfigFilter{}, ErrInvalidArgument
	}
	return f, nil
}

func parseConfigObject(raw json.RawMessage) (map[string]any, json.RawMessage, error) {
	if !validJSON(raw) {
		return nil, nil, ErrInvalidArgument
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var parsed any
	if err := dec.Decode(&parsed); err != nil {
		return nil, nil, ErrInvalidArgument
	}
	obj, ok := parsed.(map[string]any)
	if !ok {
		return nil, nil, ErrInvalidArgument
	}
	canonical, err := json.Marshal(obj)
	if err != nil {
		return nil, nil, ErrInvalidArgument
	}
	return obj, canonical, nil
}

// RejectSensitiveConfig recursively inspects keys and string values to prevent
// plaintext credentials, cookies, tokens, or embedded-password DSNs from entering dynamic configs.
func RejectSensitiveConfig(v any) error {
	switch node := v.(type) {
	case map[string]any:
		for k, child := range node {
			if isSensitiveKey(k) {
				return ErrInvalidArgument
			}
			if err := RejectSensitiveConfig(child); err != nil {
				return err
			}
		}
	case []any:
		for _, item := range node {
			if err := RejectSensitiveConfig(item); err != nil {
				return err
			}
		}
	case string:
		trimmed := strings.TrimSpace(node)
		if strings.HasPrefix(strings.ToLower(trimmed), "bearer ") || urlCredPattern.MatchString(trimmed) {
			return ErrInvalidArgument
		}
	}
	return nil
}

func isSensitiveKey(key string) bool {
	tokens := splitIdentifierTokens(key)
	if len(tokens) == 0 {
		return false
	}
	joined := strings.Join(tokens, "_")
	if sensitiveWords[joined] || sensitivePairs[joined] {
		return true
	}
	for i, tok := range tokens {
		if sensitiveWords[tok] {
			return true
		}
		if i+1 < len(tokens) && sensitivePairs[tok+"_"+tokens[i+1]] {
			return true
		}
	}
	return false
}

func splitIdentifierTokens(s string) []string {
	var tokens []string
	var cur []rune
	runes := []rune(s)
	flush := func() {
		if len(cur) > 0 {
			tokens = append(tokens, strings.ToLower(string(cur)))
			cur = cur[:0]
		}
	}
	for i, r := range runes {
		if r == '_' || r == '-' || r == '.' || r == ' ' || r == ':' || r == '/' {
			flush()
			continue
		}
		if unicode.IsUpper(r) && len(cur) > 0 {
			prev := runes[i-1]
			nextLower := i+1 < len(runes) && unicode.IsLower(runes[i+1])
			if unicode.IsLower(prev) || unicode.IsDigit(prev) || (unicode.IsUpper(prev) && nextLower) {
				flush()
			}
		}
		cur = append(cur, r)
	}
	flush()
	return tokens
}

// ValidateConfigSchema checks that raw is a valid JSON Schema object supported by JobLoom.
func ValidateConfigSchema(raw json.RawMessage) (json.RawMessage, error) {
	obj, canonical, err := parseConfigObject(raw)
	if err != nil {
		return nil, err
	}
	if t, ok := obj["type"]; ok && t != "object" {
		return nil, ErrInvalidArgument
	}
	if props, ok := obj["properties"]; ok {
		propMap, ok := props.(map[string]any)
		if !ok {
			return nil, ErrInvalidArgument
		}
		for propName, propDef := range propMap {
			if isSensitiveKey(propName) {
				return nil, ErrInvalidArgument
			}
			defMap, ok := propDef.(map[string]any)
			if !ok {
				return nil, ErrInvalidArgument
			}
			if pt, ok := defMap["type"]; ok {
				s, ok := pt.(string)
				if !ok || !slices.Contains([]string{"string", "integer", "number", "boolean", "array", "object"}, s) {
					return nil, ErrInvalidArgument
				}
			}
		}
	}
	return canonical, nil
}

// ValidateConfigAgainstSchema validates a config JSON object against a JSON Schema subset.
// When enforceRequired is false (sparse non-global override), missing required keys are permitted.
func ValidateConfigAgainstSchema(configRaw, schemaRaw json.RawMessage, enforceRequired bool) error {
	obj, _, err := parseConfigObject(configRaw)
	if err != nil {
		return err
	}
	schema, _, err := parseConfigObject(schemaRaw)
	if err != nil {
		return err
	}
	return validateObjectAgainstSchema(obj, schema, enforceRequired)
}

func validateObjectAgainstSchema(obj, schema map[string]any, enforceRequired bool) error {
	props, _ := schema["properties"].(map[string]any)
	additionalAllowed := true
	if ap, ok := schema["additionalProperties"].(bool); ok {
		additionalAllowed = ap
	}
	if enforceRequired {
		if reqs, ok := schema["required"].([]any); ok {
			for _, req := range reqs {
				name, _ := req.(string)
				if val, exists := obj[name]; !exists || val == nil {
					return ErrInvalidArgument
				}
			}
		}
	}
	for k, v := range obj {
		if v == nil {
			// RFC 7396 null deletes an inherited key in sparse overrides;
			// at global tier reject null for required fields above.
			if !additionalAllowed && (props == nil || props[k] == nil) {
				return ErrInvalidArgument
			}
			continue
		}
		var propSchema map[string]any
		if props != nil {
			if ps, ok := props[k].(map[string]any); ok {
				propSchema = ps
			}
		}
		if propSchema == nil {
			if !additionalAllowed {
				return ErrInvalidArgument
			}
			continue
		}
		if err := validateValueAgainstSchema(v, propSchema); err != nil {
			return err
		}
	}
	return nil
}

func validateValueAgainstSchema(v any, schema map[string]any) error {
	if enumVals, ok := schema["enum"].([]any); ok {
		matched := false
		for _, allowed := range enumVals {
			if jsonEqual(v, allowed) {
				matched = true
				break
			}
		}
		if !matched {
			return ErrInvalidArgument
		}
	}
	expectedType, _ := schema["type"].(string)
	switch expectedType {
	case "string":
		s, ok := v.(string)
		if !ok {
			return ErrInvalidArgument
		}
		if minLen, ok := asFloat(schema["minLength"]); ok && float64(len([]rune(s))) < minLen {
			return ErrInvalidArgument
		}
		if maxLen, ok := asFloat(schema["maxLength"]); ok && float64(len([]rune(s))) > maxLen {
			return ErrInvalidArgument
		}
	case "boolean":
		if _, ok := v.(bool); !ok {
			return ErrInvalidArgument
		}
	case "integer":
		f, ok := asFloat(v)
		if !ok || math.Trunc(f) != f {
			return ErrInvalidArgument
		}
		if minVal, ok := asFloat(schema["minimum"]); ok && f < minVal {
			return ErrInvalidArgument
		}
		if maxVal, ok := asFloat(schema["maximum"]); ok && f > maxVal {
			return ErrInvalidArgument
		}
	case "number":
		f, ok := asFloat(v)
		if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
			return ErrInvalidArgument
		}
		if minVal, ok := asFloat(schema["minimum"]); ok && f < minVal {
			return ErrInvalidArgument
		}
		if maxVal, ok := asFloat(schema["maximum"]); ok && f > maxVal {
			return ErrInvalidArgument
		}
	case "array":
		if _, ok := v.([]any); !ok {
			return ErrInvalidArgument
		}
	case "object":
		child, ok := v.(map[string]any)
		if !ok {
			return ErrInvalidArgument
		}
		return validateObjectAgainstSchema(child, schema, true)
	}
	return nil
}

func asFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case float64:
		return n, true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	default:
		return 0, false
	}
}

func jsonEqual(a, b any) bool {
	if fa, ok := asFloat(a); ok {
		if fb, ok := asFloat(b); ok {
			return fa == fb
		}
	}
	ab, err1 := json.Marshal(a)
	bb, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && bytes.Equal(ab, bb)
}

// MergeConfigPatch applies an RFC 7396 JSON Merge Patch onto base and returns a new map.
func MergeConfigPatch(base, patch map[string]any) map[string]any {
	out := make(map[string]any, len(base))
	maps.Copy(out, base)
	for k, v := range patch {
		if v == nil {
			delete(out, k)
			continue
		}
		if patchObj, ok := v.(map[string]any); ok {
			if baseObj, ok := out[k].(map[string]any); ok {
				out[k] = MergeConfigPatch(baseObj, patchObj)
				continue
			}
			out[k] = MergeConfigPatch(nil, patchObj)
			continue
		}
		out[k] = v
	}
	return out
}

// ExtractRuntimeGlobalLimit parses runtime.global_limit if present and valid.
func ExtractRuntimeGlobalLimit(raw json.RawMessage) (int, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	var cfg RuntimeDynamicConfig
	if err := json.Unmarshal(raw, &cfg); err != nil || cfg.GlobalLimit == nil || *cfg.GlobalLimit < 1 {
		return 0, false
	}
	return *cfg.GlobalLimit, true
}

// UpsertConfig validates (secret guard + built-in/registered schema) and persists a dynamic config entry.
func (l *Loom) UpsertConfig(ctx context.Context, req UpsertConfigRequest) (ConfigEntry, error) {
	store, ok := l.backend.(ConfigStore)
	if !ok {
		return ConfigEntry{}, ErrBackendUnavailable
	}
	req, err := req.Normalize()
	if err != nil {
		return ConfigEntry{}, err
	}
	enforceRequired := req.ScopeType == ConfigScopeGlobal
	if req.Namespace == ConfigNamespaceRuntime {
		if err := ValidateConfigAgainstSchema(req.Config, BuiltinRuntimeConfigSchema().Schema, enforceRequired); err != nil {
			return ConfigEntry{}, err
		}
	} else {
		schema, err := store.GetConfigSchema(ctx, req.Namespace)
		if err != nil {
			return ConfigEntry{}, err
		}
		if schema != nil {
			if err := ValidateConfigAgainstSchema(req.Config, schema.Schema, enforceRequired); err != nil {
				return ConfigEntry{}, err
			}
		}
	}
	return store.UpsertConfig(ctx, req)
}

// DeleteConfig removes a dynamic config entry.
func (l *Loom) DeleteConfig(ctx context.Context, scopeType ConfigScopeType, scopeID, namespace string) (bool, error) {
	store, ok := l.backend.(ConfigStore)
	if !ok {
		return false, ErrBackendUnavailable
	}
	if !ValidConfigScopeType(scopeType) {
		return false, ErrInvalidArgument
	}
	if scopeID == "" && scopeType == ConfigScopeGlobal {
		scopeID = ConfigGlobalScopeID
	}
	if !validName(scopeID) {
		return false, ErrInvalidArgument
	}
	if namespace == "" {
		namespace = ConfigNamespaceRuntime
	}
	if !ValidConfigNamespace(namespace) {
		return false, ErrInvalidArgument
	}
	return store.DeleteConfig(ctx, scopeType, scopeID, namespace)
}

// ListConfigs returns matching dynamic config entries ordered by (namespace, scope_type, scope_id) ASC.
func (l *Loom) ListConfigs(ctx context.Context, filter ConfigFilter) ([]ConfigEntry, error) {
	reader, ok := l.backend.(ConfigReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	filter, err := filter.Normalize()
	if err != nil {
		return nil, err
	}
	return reader.ListConfigs(ctx, filter)
}

// GetEffectiveConfig resolves layered config across global < service < queue < worker using RFC 7396 merge.
func (l *Loom) GetEffectiveConfig(ctx context.Context, namespace, serviceName, queue, workerID string) (EffectiveConfig, error) {
	reader, ok := l.backend.(ConfigReader)
	if !ok {
		return EffectiveConfig{}, ErrBackendUnavailable
	}
	if namespace == "" {
		namespace = ConfigNamespaceRuntime
	}
	if !ValidConfigNamespace(namespace) {
		return EffectiveConfig{}, ErrInvalidArgument
	}
	if serviceName == "" {
		serviceName = l.serviceName
	}
	if queue == "" {
		queue = l.options.Queue
	}
	if workerID == "" {
		workerID = l.instanceID
	}
	layers := []struct {
		st ConfigScopeType
		id string
	}{
		{ConfigScopeGlobal, ConfigGlobalScopeID},
		{ConfigScopeService, serviceName},
		{ConfigScopeQueue, queue},
		{ConfigScopeWorker, workerID},
	}
	merged := map[string]any{}
	var revSum int64
	for _, layer := range layers {
		if layer.id == "" {
			continue
		}
		entry, err := reader.GetConfig(ctx, layer.st, layer.id, namespace)
		if err != nil {
			return EffectiveConfig{}, err
		}
		if entry == nil {
			continue
		}
		obj, _, err := parseConfigObject(entry.Config)
		if err != nil {
			return EffectiveConfig{}, err
		}
		merged = MergeConfigPatch(merged, obj)
		revSum += entry.Revision
	}
	encoded, err := json.Marshal(merged)
	if err != nil {
		return EffectiveConfig{}, ErrInternal
	}
	return EffectiveConfig{
		Namespace: namespace,
		Config:    encoded,
		Revision:  revSum,
	}, nil
}

// RegisterConfigSchema persists a JSON Schema for a custom dynamic config namespace.
// The built-in "runtime" namespace schema is immutable and cannot be overwritten.
func (l *Loom) RegisterConfigSchema(ctx context.Context, namespace string, schema json.RawMessage, description string) (ConfigSchema, error) {
	store, ok := l.backend.(ConfigStore)
	if !ok {
		return ConfigSchema{}, ErrBackendUnavailable
	}
	if !ValidConfigNamespace(namespace) || namespace == ConfigNamespaceRuntime {
		return ConfigSchema{}, ErrInvalidArgument
	}
	if description != "" && strings.ContainsAny(description, "\x00\r\n") {
		return ConfigSchema{}, ErrInvalidArgument
	}
	canonical, err := ValidateConfigSchema(schema)
	if err != nil {
		return ConfigSchema{}, err
	}
	return store.UpsertConfigSchema(ctx, namespace, canonical, description)
}

// ListConfigSchemas returns the built-in "runtime" schema alongside all registered custom schemas ordered by namespace ASC.
func (l *Loom) ListConfigSchemas(ctx context.Context) ([]ConfigSchema, error) {
	reader, ok := l.backend.(ConfigReader)
	if !ok {
		return nil, ErrBackendUnavailable
	}
	stored, err := reader.ListConfigSchemas(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]ConfigSchema, 0, len(stored)+1)
	hasRuntime := false
	for _, s := range stored {
		if s.Namespace == ConfigNamespaceRuntime {
			hasRuntime = true
			out = append(out, BuiltinRuntimeConfigSchema())
			continue
		}
		out = append(out, s)
	}
	if !hasRuntime {
		out = append(out, BuiltinRuntimeConfigSchema())
	}
	slices.SortFunc(out, func(a, b ConfigSchema) int {
		return strings.Compare(a.Namespace, b.Namespace)
	})
	return out, nil
}

// OnConfigChange subscribes to hot-reloaded effective config updates for namespace.
func (l *Loom) OnConfigChange(namespace string, fn ConfigChangeHandler) error {
	if !ValidConfigNamespace(namespace) || fn == nil {
		return ErrInvalidArgument
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.configSubscribers == nil {
		l.configSubscribers = make(map[string][]ConfigChangeHandler)
	}
	l.configSubscribers[namespace] = append(l.configSubscribers[namespace], fn)
	return nil
}
