package jobloom

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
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
	urlCredPattern         = regexp.MustCompile(`(?i)[a-z][a-z0-9+.-]*://[^/\s:@]*:[^/\s@]+@`)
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

var runtimeProperties = func() map[string]any {
	obj, _, err := parseConfigObject(json.RawMessage(runtimeSchemaLiteral))
	if err != nil {
		panic("invalid built-in runtime schema")
	}
	return obj
}()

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

// NormalizeConfigTarget applies SDK defaults for a single config row.
// Never trim an explicit ID: a blank target is not the global default.
func NormalizeConfigTarget(scopeType ConfigScopeType, scopeID, namespace string) (string, string, error) {
	if scopeID == "" && scopeType == ConfigScopeGlobal {
		scopeID = ConfigGlobalScopeID
	}
	if namespace == "" {
		namespace = ConfigNamespaceRuntime
	}
	if !ValidConfigScopeType(scopeType) || !validName(scopeID) || !ValidConfigNamespace(namespace) {
		return "", "", ErrInvalidArgument
	}
	return scopeID, namespace, nil
}

// Normalize validates and applies defaults to an UpsertConfigRequest.
func (r UpsertConfigRequest) Normalize() (UpsertConfigRequest, error) {
	var err error
	r.ScopeID, r.Namespace, err = NormalizeConfigTarget(r.ScopeType, r.ScopeID, r.Namespace)
	if err != nil {
		return UpsertConfigRequest{}, err
	}
	if r.UpdatedBy != "" && (!validName(r.UpdatedBy) || RejectSensitiveConfig(r.UpdatedBy) != nil) {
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
	if r.ScopeType == ConfigScopeGlobal && r.ScopeID != ConfigGlobalScopeID {
		return UpsertConfigRequest{}, ErrInvalidArgument
	}
	if r.Namespace == ConfigNamespaceRuntime {
		if err := validateObjectAgainstSchema(obj, runtimeProperties, true); err != nil {
			return UpsertConfigRequest{}, err
		}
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
	var obj map[string]any
	if err := dec.Decode(&obj); err != nil || obj == nil {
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
		lower := strings.ToLower(trimmed)
		if strings.HasPrefix(lower, "bearer ") || strings.HasPrefix(lower, "bearer\t") ||
			(strings.Contains(lower, "-----begin ") && strings.Contains(lower, "private key-----")) ||
			urlCredPattern.MatchString(trimmed) {
			return ErrInvalidArgument
		}
	}
	return nil
}

func isSensitiveKey(key string) bool {
	tokens := splitIdentifierTokens(key)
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
	if RejectSensitiveConfig(obj) != nil || !validSchemaNode(obj) {
		return nil, ErrInvalidArgument
	}
	return canonical, nil
}

// Reject malformed constraints at registration rather than silently treating
// them as absent when a later writer uses a different SDK.
func validSchemaNode(node map[string]any) bool {
	for key, value := range node {
		switch key {
		case "type":
			t, ok := value.(string)
			if !ok || !slices.Contains([]string{"string", "integer", "number", "boolean", "array", "object"}, t) {
				return false
			}
		case "properties":
			props, ok := value.(map[string]any)
			if !ok {
				return false
			}
			for _, property := range props {
				child, ok := property.(map[string]any)
				if !ok || !validSchemaNode(child) {
					return false
				}
			}
		case "required":
			names, ok := value.([]any)
			if !ok {
				return false
			}
			seen := make(map[string]bool, len(names))
			for _, raw := range names {
				name, ok := raw.(string)
				if !ok || seen[name] || isSensitiveKey(name) {
					return false
				}
				seen[name] = true
			}
		case "enum":
			if values, ok := value.([]any); !ok || len(values) == 0 {
				return false
			}
		case "minimum", "maximum":
			if _, ok := asFloat(value); !ok {
				return false
			}
		case "minLength", "maxLength":
			n, ok := value.(json.Number)
			if size, err := n.Int64(); !ok || err != nil || size < 0 {
				return false
			}
		case "additionalProperties":
			if _, ok := value.(bool); !ok {
				return false
			}
		case "title", "description":
			if _, ok := value.(string); !ok {
				return false
			}
		}
	}
	return true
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
	if enforceRequired {
		names, _ := schema["required"].([]any)
		for _, key := range names {
			if name, ok := key.(string); !ok || obj[name] == nil {
				return ErrInvalidArgument
			}
		}
	}
	for key, value := range obj {
		property, declared := props[key].(map[string]any)
		if !declared && schema["additionalProperties"] == false {
			return ErrInvalidArgument
		}
		// A null is an RFC 7396 deletion, not a typed value.
		if declared && value != nil {
			if err := validateValueAgainstSchema(value, property, enforceRequired); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateValueAgainstSchema(v any, schema map[string]any, enforceRequired bool) error {
	if allowed, ok := schema["enum"].([]any); ok && !slices.ContainsFunc(allowed, func(item any) bool {
		return jsonEqual(v, item)
	}) {
		return ErrInvalidArgument
	}
	expected, _ := schema["type"].(string)
	switch typed := v.(type) {
	case string:
		if expected != "" && expected != "string" || !withinBounds(float64(utf8.RuneCountInString(typed)), schema["minLength"], schema["maxLength"]) {
			return ErrInvalidArgument
		}
	case json.Number:
		if expected == "integer" {
			// Runtime controls decode into integers. Accepting 1.0 or 1e0
			// here would let the entire document fail during hot reload.
			if _, err := typed.Int64(); err != nil {
				return ErrInvalidArgument
			}
		} else if expected != "" && expected != "number" {
			return ErrInvalidArgument
		}
		if n, err := typed.Float64(); err != nil || !withinBounds(n, schema["minimum"], schema["maximum"]) {
			return ErrInvalidArgument
		}
	case bool:
		if expected != "" && expected != "boolean" {
			return ErrInvalidArgument
		}
	case []any:
		if expected != "" && expected != "array" {
			return ErrInvalidArgument
		}
	case map[string]any:
		if expected != "" && expected != "object" {
			return ErrInvalidArgument
		}
		return validateObjectAgainstSchema(typed, schema, enforceRequired)
	}
	return nil
}

func withinBounds(value float64, lower, upper any) bool {
	minimum, hasMin := asFloat(lower)
	maximum, hasMax := asFloat(upper)
	return (!hasMin || value >= minimum) && (!hasMax || value <= maximum)
}

func asFloat(v any) (float64, bool) {
	n, ok := v.(json.Number)
	if !ok {
		return 0, false
	}
	f, err := n.Float64()
	return f, err == nil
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
			baseObj, _ := out[k].(map[string]any)
			out[k] = MergeConfigPatch(baseObj, patchObj)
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
	if req.Namespace != ConfigNamespaceRuntime {
		schema, err := store.GetConfigSchema(ctx, req.Namespace)
		if err != nil {
			return ConfigEntry{}, err
		}
		if schema != nil {
			if err := ValidateConfigAgainstSchema(req.Config, schema.Schema, req.ScopeType == ConfigScopeGlobal); err != nil {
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
	scopeID, namespace, err := NormalizeConfigTarget(scopeType, scopeID, namespace)
	if err != nil {
		return false, err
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
		if err := ctx.Err(); err != nil {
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
	if description != "" && (strings.ContainsAny(description, "\x00\r\n") || RejectSensitiveConfig(description) != nil) {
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
	return listConfigSchemas(ctx, reader)
}

func listConfigSchemas(ctx context.Context, reader ConfigReader) ([]ConfigSchema, error) {
	stored, err := reader.ListConfigSchemas(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]ConfigSchema, 0, len(stored)+1)
	out = append(out, BuiltinRuntimeConfigSchema())
	for _, s := range stored {
		if s.Namespace != ConfigNamespaceRuntime {
			out = append(out, s)
		}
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
