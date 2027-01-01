package jobloom

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"
)

type configKey struct {
	namespace string
	scopeType ConfigScopeType
	scopeID   string
}

func (c ConfigEntry) snapshot() ConfigEntry {
	c.Config = bytes.Clone(c.Config)
	return c
}

func (s ConfigSchema) snapshot() ConfigSchema {
	s.Schema = bytes.Clone(s.Schema)
	return s
}

func (m *MemoryBackend) clampGlobalLimit(queue string, limit int) int {
	if row := m.configs[configKey{ConfigNamespaceRuntime, ConfigScopeQueue, queue}]; row != nil {
		if capLimit, ok := ExtractRuntimeGlobalLimit(row.Config); ok {
			running := 0
			for _, j := range m.running {
				if j.Queue == queue {
					running++
				}
			}
			rem := capLimit - running
			if rem <= 0 {
				return 0
			}
			if rem < limit {
				limit = rem
			}
		}
	}
	if row := m.configs[configKey{ConfigNamespaceRuntime, ConfigScopeGlobal, ConfigGlobalScopeID}]; row != nil {
		if capLimit, ok := ExtractRuntimeGlobalLimit(row.Config); ok {
			rem := capLimit - len(m.running)
			if rem <= 0 {
				return 0
			}
			if rem < limit {
				limit = rem
			}
		}
	}
	return limit
}

// UpsertConfig creates or updates a dynamic config entry in memory with optional CAS revision checking.
func (m *MemoryBackend) UpsertConfig(ctx context.Context, req UpsertConfigRequest) (ConfigEntry, error) {
	req, err := req.Normalize()
	if err != nil {
		return ConfigEntry{}, err
	}
	return locked(m, ctx, func(now time.Time) (ConfigEntry, error) {
		if schema := m.configSchemas[req.Namespace]; schema != nil {
			if err := ValidateConfigAgainstSchema(req.Config, schema.Schema, req.ScopeType == ConfigScopeGlobal); err != nil {
				return ConfigEntry{}, err
			}
		}
		k := configKey{req.Namespace, req.ScopeType, req.ScopeID}
		var current int64
		if prev := m.configs[k]; prev != nil {
			current = prev.Revision
		}
		if req.ExpectedRevision != nil && current != *req.ExpectedRevision {
			return ConfigEntry{}, ErrInvalidTransition
		}
		entry := &ConfigEntry{
			ScopeType: req.ScopeType,
			ScopeID:   req.ScopeID,
			Namespace: req.Namespace,
			Config:    req.Config,
			Revision:  current + 1,
			UpdatedBy: req.UpdatedBy,
			UpdatedAt: now,
		}
		m.configs[k] = entry
		return entry.snapshot(), nil
	})
}

// DeleteConfig deletes a dynamic config entry from memory.
func (m *MemoryBackend) DeleteConfig(ctx context.Context, scopeType ConfigScopeType, scopeID, namespace string) (bool, error) {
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
	return locked(m, ctx, func(time.Time) (bool, error) {
		k := configKey{namespace, scopeType, scopeID}
		if _, ok := m.configs[k]; !ok {
			return false, nil
		}
		delete(m.configs, k)
		return true, nil
	})
}

// GetConfig returns one dynamic config entry or nil when absent.
func (m *MemoryBackend) GetConfig(ctx context.Context, scopeType ConfigScopeType, scopeID, namespace string) (*ConfigEntry, error) {
	if !ValidConfigScopeType(scopeType) {
		return nil, ErrInvalidArgument
	}
	if scopeID == "" && scopeType == ConfigScopeGlobal {
		scopeID = ConfigGlobalScopeID
	}
	if !validName(scopeID) {
		return nil, ErrInvalidArgument
	}
	if namespace == "" {
		namespace = ConfigNamespaceRuntime
	}
	if !ValidConfigNamespace(namespace) {
		return nil, ErrInvalidArgument
	}
	return locked(m, ctx, func(time.Time) (*ConfigEntry, error) {
		entry := m.configs[configKey{namespace, scopeType, scopeID}]
		if entry == nil {
			return nil, nil
		}
		cp := entry.snapshot()
		return &cp, nil
	})
}

// ListConfigs returns matching dynamic config entries ordered by (namespace, scope_type, scope_id) ASC.
func (m *MemoryBackend) ListConfigs(ctx context.Context, filter ConfigFilter) ([]ConfigEntry, error) {
	filter, err := filter.Normalize()
	if err != nil {
		return nil, err
	}
	return locked(m, ctx, func(time.Time) ([]ConfigEntry, error) {
		out := make([]ConfigEntry, 0, len(m.configs))
		for _, entry := range m.configs {
			if filter.Namespace != "" && entry.Namespace != filter.Namespace {
				continue
			}
			if filter.ScopeType != "" && entry.ScopeType != filter.ScopeType {
				continue
			}
			if filter.ScopeID != "" && entry.ScopeID != filter.ScopeID {
				continue
			}
			out = append(out, entry.snapshot())
		}
		slices.SortFunc(out, func(a, b ConfigEntry) int {
			if c := strings.Compare(a.Namespace, b.Namespace); c != 0 {
				return c
			}
			if c := strings.Compare(string(a.ScopeType), string(b.ScopeType)); c != 0 {
				return c
			}
			return strings.Compare(a.ScopeID, b.ScopeID)
		})
		return out, nil
	})
}

// UpsertConfigSchema creates or updates a custom namespace JSON Schema in memory.
func (m *MemoryBackend) UpsertConfigSchema(ctx context.Context, namespace string, schema json.RawMessage, description string) (ConfigSchema, error) {
	if !ValidConfigNamespace(namespace) || namespace == ConfigNamespaceRuntime || RejectSensitiveConfig(description) != nil {
		return ConfigSchema{}, ErrInvalidArgument
	}
	canonical, err := ValidateConfigSchema(schema)
	if err != nil {
		return ConfigSchema{}, err
	}
	return locked(m, ctx, func(now time.Time) (ConfigSchema, error) {
		s := &ConfigSchema{
			Namespace:   namespace,
			Schema:      canonical,
			Description: description,
			UpdatedAt:   now,
		}
		m.configSchemas[namespace] = s
		return s.snapshot(), nil
	})
}

// GetConfigSchema returns one registered schema or nil when absent.
func (m *MemoryBackend) GetConfigSchema(ctx context.Context, namespace string) (*ConfigSchema, error) {
	if !ValidConfigNamespace(namespace) {
		return nil, ErrInvalidArgument
	}
	return locked(m, ctx, func(time.Time) (*ConfigSchema, error) {
		s := m.configSchemas[namespace]
		if s == nil {
			return nil, nil
		}
		cp := s.snapshot()
		return &cp, nil
	})
}

// ListConfigSchemas returns all registered custom schemas ordered by namespace ASC.
func (m *MemoryBackend) ListConfigSchemas(ctx context.Context) ([]ConfigSchema, error) {
	return locked(m, ctx, func(time.Time) ([]ConfigSchema, error) {
		out := make([]ConfigSchema, 0, len(m.configSchemas))
		for _, s := range m.configSchemas {
			out = append(out, s.snapshot())
		}
		slices.SortFunc(out, func(a, b ConfigSchema) int {
			return strings.Compare(a.Namespace, b.Namespace)
		})
		return out, nil
	})
}
