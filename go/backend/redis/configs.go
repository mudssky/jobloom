package redis

import (
	"context"
	"encoding/json"

	jl "github.com/mudssky/jobloom/go"
)

// UpsertConfig creates or updates a dynamic config entry in Redis with optional CAS revision checking.
func (b *Backend) UpsertConfig(ctx context.Context, req jl.UpsertConfigRequest) (jl.ConfigEntry, error) {
	req, err := req.Normalize()
	if err != nil {
		return jl.ConfigEntry{}, err
	}
	if req.Namespace != jl.ConfigNamespaceRuntime {
		schema, err := b.GetConfigSchema(ctx, req.Namespace)
		if err != nil {
			return jl.ConfigEntry{}, err
		}
		if schema != nil {
			if err := jl.ValidateConfigAgainstSchema(req.Config, schema.Schema, req.ScopeType == jl.ConfigScopeGlobal); err != nil {
				return jl.ConfigEntry{}, err
			}
		}
	}
	p := args{
		"scope_type":  string(req.ScopeType),
		"scope_id":    req.ScopeID,
		"namespace":   req.Namespace,
		"config_json": string(req.Config),
	}
	if req.ExpectedRevision != nil {
		p["expected_revision"] = *req.ExpectedRevision
	}
	if req.UpdatedBy != "" {
		p["updated_by"] = req.UpdatedBy
	}
	return one[jl.ConfigEntry](ctx, b, "upsert_config", p)
}

// DeleteConfig deletes a dynamic config entry in Redis.
func (b *Backend) DeleteConfig(ctx context.Context, scopeType jl.ConfigScopeType, scopeID, namespace string) (bool, error) {
	if !jl.ValidConfigScopeType(scopeType) {
		return false, jl.ErrInvalidArgument
	}
	if scopeID == "" && scopeType == jl.ConfigScopeGlobal {
		scopeID = jl.ConfigGlobalScopeID
	}
	if scopeID == "" {
		return false, jl.ErrInvalidArgument
	}
	if namespace == "" {
		namespace = jl.ConfigNamespaceRuntime
	}
	if !jl.ValidConfigNamespace(namespace) {
		return false, jl.ErrInvalidArgument
	}
	var removed bool
	if err := b.dispatch(ctx, "delete_config", args{
		"scope_type": string(scopeType),
		"scope_id":   scopeID,
		"namespace":  namespace,
	}, &removed); err != nil {
		return false, err
	}
	return removed, nil
}

// GetConfig returns one dynamic config entry or nil when absent.
func (b *Backend) GetConfig(ctx context.Context, scopeType jl.ConfigScopeType, scopeID, namespace string) (*jl.ConfigEntry, error) {
	if !jl.ValidConfigScopeType(scopeType) {
		return nil, jl.ErrInvalidArgument
	}
	if scopeID == "" && scopeType == jl.ConfigScopeGlobal {
		scopeID = jl.ConfigGlobalScopeID
	}
	if scopeID == "" {
		return nil, jl.ErrInvalidArgument
	}
	if namespace == "" {
		namespace = jl.ConfigNamespaceRuntime
	}
	if !jl.ValidConfigNamespace(namespace) {
		return nil, jl.ErrInvalidArgument
	}
	var r *row[jl.ConfigEntry]
	if err := b.dispatch(ctx, "get_config", args{
		"scope_type": string(scopeType),
		"scope_id":   scopeID,
		"namespace":  namespace,
	}, &r); err != nil {
		return nil, err
	}
	if r == nil {
		return nil, nil
	}
	v := r.value
	return &v, nil
}

// ListConfigs lists matching dynamic config entries ordered by (namespace, scope_type, scope_id) ASC.
func (b *Backend) ListConfigs(ctx context.Context, filter jl.ConfigFilter) ([]jl.ConfigEntry, error) {
	filter, err := filter.Normalize()
	if err != nil {
		return nil, err
	}
	p := args{}
	if filter.Namespace != "" {
		p["namespace"] = filter.Namespace
	}
	if filter.ScopeType != "" {
		p["scope_type"] = string(filter.ScopeType)
	}
	if filter.ScopeID != "" {
		p["scope_id"] = filter.ScopeID
	}
	return many[jl.ConfigEntry](ctx, b, "list_configs", p)
}

// UpsertConfigSchema creates or updates a custom namespace JSON Schema in Redis.
func (b *Backend) UpsertConfigSchema(ctx context.Context, namespace string, schema json.RawMessage, description string) (jl.ConfigSchema, error) {
	if !jl.ValidConfigNamespace(namespace) || namespace == jl.ConfigNamespaceRuntime || jl.RejectSensitiveConfig(description) != nil {
		return jl.ConfigSchema{}, jl.ErrInvalidArgument
	}
	canonical, err := jl.ValidateConfigSchema(schema)
	if err != nil {
		return jl.ConfigSchema{}, err
	}
	p := args{
		"namespace":   namespace,
		"schema_json": string(canonical),
	}
	if description != "" {
		p["description"] = description
	}
	return one[jl.ConfigSchema](ctx, b, "upsert_config_schema", p)
}

// GetConfigSchema returns one registered schema or nil when absent.
func (b *Backend) GetConfigSchema(ctx context.Context, namespace string) (*jl.ConfigSchema, error) {
	if !jl.ValidConfigNamespace(namespace) {
		return nil, jl.ErrInvalidArgument
	}
	var r *row[jl.ConfigSchema]
	if err := b.dispatch(ctx, "get_config_schema", args{"namespace": namespace}, &r); err != nil {
		return nil, err
	}
	if r == nil {
		return nil, nil
	}
	v := r.value
	return &v, nil
}

// ListConfigSchemas returns all registered custom schemas ordered by namespace ASC.
func (b *Backend) ListConfigSchemas(ctx context.Context) ([]jl.ConfigSchema, error) {
	return many[jl.ConfigSchema](ctx, b, "list_config_schemas", args{})
}
