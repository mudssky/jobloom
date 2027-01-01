package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	jl "github.com/mudssky/jobloom/go"
)

func scanConfigEntry(r Row) (jl.ConfigEntry, error) {
	var e jl.ConfigEntry
	var scopeType, cfgJSON string
	var updatedBy sql.NullString
	err := r.Scan(&scopeType, &e.ScopeID, &e.Namespace, &cfgJSON, &e.Revision, &updatedBy, required(&e.UpdatedAt))
	if err != nil {
		return jl.ConfigEntry{}, dbError(err)
	}
	e.ScopeType = jl.ConfigScopeType(scopeType)
	e.Config = json.RawMessage(cfgJSON)
	if updatedBy.Valid {
		e.UpdatedBy = updatedBy.String
	}
	return e, nil
}

func scanConfigSchema(r Row) (jl.ConfigSchema, error) {
	var s jl.ConfigSchema
	var schemaJSON string
	var desc sql.NullString
	err := r.Scan(&s.Namespace, &schemaJSON, &desc, required(&s.UpdatedAt))
	if err != nil {
		return jl.ConfigSchema{}, dbError(err)
	}
	s.Schema = json.RawMessage(schemaJSON)
	if desc.Valid {
		s.Description = desc.String
	}
	return s, nil
}

func (q session) getConfig(scopeType jl.ConfigScopeType, scopeID, namespace string) (*jl.ConfigEntry, error) {
	cfgCol := "config_json"
	if q.pg {
		cfgCol = "config_json::text"
	}
	entry, err := scanConfigEntry(q.row(
		"SELECT scope_type,scope_id,namespace,"+cfgCol+",revision,updated_by,updated_at FROM "+q.configs+
			" WHERE scope_type=$1 AND scope_id=$2 AND namespace=$3",
		string(scopeType), scopeID, namespace,
	))
	if errors.Is(err, jl.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &entry, nil
}

// Lock the actual cap rows in a stable order before counting. Explicit
// schema names and search_path may refer to the same PostgreSQL tables.
// SQLite already holds the writer reservation from BEGIN IMMEDIATE.
func (q session) clampGlobalLimit(queue string, limit int) (int, error) {
	for _, key := range []string{"global:default", "queue:" + queue} {
		if err := q.guard(q.configs, key, true); err != nil {
			return 0, err
		}
	}
	stmt := "SELECT scope_type,config_json FROM " + q.configs +
		" WHERE namespace=$1 AND ((scope_type='global' AND scope_id=$2) OR (scope_type='queue' AND scope_id=$3))"
	if q.pg {
		stmt += ` AND jsonb_typeof(config_json->'global_limit')='number' ORDER BY scope_type COLLATE "C" FOR UPDATE`
	}
	type ceiling struct {
		scope, config string
	}
	caps, err := query(q, func(r Row) (ceiling, error) {
		var c ceiling
		err := r.Scan(&c.scope, &c.config)
		return c, err
	}, stmt, jl.ConfigNamespaceRuntime, jl.ConfigGlobalScopeID, queue)
	if err != nil {
		return 0, err
	}
	for _, c := range caps {
		maxRunning, ok := jl.ExtractRuntimeGlobalLimit(json.RawMessage(c.config))
		if !ok {
			continue
		}
		count := "SELECT count(*) FROM " + q.jobs + " WHERE status='running'"
		var args []any
		if c.scope == "queue" {
			count += " AND queue=$1"
			args = append(args, queue)
		}
		var running int
		if err := q.row(count, args...).Scan(&running); err != nil {
			return 0, dbError(err)
		}
		if running >= maxRunning {
			return 0, nil
		}
		limit = min(limit, maxRunning-running)
	}
	return limit, nil
}

func (q session) lockCap(namespace string, scope jl.ConfigScopeType, id string) error {
	if namespace == jl.ConfigNamespaceRuntime && (scope == jl.ConfigScopeGlobal || scope == jl.ConfigScopeQueue) {
		return q.guard(q.configs, string(scope)+":"+id, false)
	}
	return nil
}

// UpsertConfig creates or updates a dynamic config entry with optional optimistic CAS revision checking.
func (s *Store) UpsertConfig(ctx context.Context, req jl.UpsertConfigRequest) (jl.ConfigEntry, error) {
	req, err := req.Normalize()
	if err != nil {
		return jl.ConfigEntry{}, err
	}
	return atomic(ctx, s, func(q session) (jl.ConfigEntry, error) {
		if err := q.lockCap(req.Namespace, req.ScopeType, req.ScopeID); err != nil {
			return jl.ConfigEntry{}, err
		}
		now, err := q.now()
		if err != nil {
			return jl.ConfigEntry{}, err
		}
		if req.Namespace != jl.ConfigNamespaceRuntime {
			schema, err := q.getConfigSchema(req.Namespace)
			if err != nil {
				return jl.ConfigEntry{}, err
			}
			if schema != nil {
				if err := jl.ValidateConfigAgainstSchema(req.Config, schema.Schema, req.ScopeType == jl.ConfigScopeGlobal); err != nil {
					return jl.ConfigEntry{}, err
				}
			}
		}
		// An absent row cannot be locked with SELECT FOR UPDATE. Let the
		// unique key arbitrate creates; a failed CAS returns no revision.
		args := []any{string(req.Config), optional(req.UpdatedBy), q.stamp(now), string(req.ScopeType), req.ScopeID, req.Namespace}
		var stmt string
		if req.ExpectedRevision != nil && *req.ExpectedRevision > 0 {
			stmt = "UPDATE " + q.configs + " SET config_json=$1,updated_by=$2,updated_at=$3,revision=revision+1" +
				" WHERE scope_type=$4 AND scope_id=$5 AND namespace=$6 AND revision=$7"
			args = append(args, *req.ExpectedRevision)
		} else {
			stmt = "INSERT INTO " + q.configs + " AS c (config_json,updated_by,updated_at,scope_type,scope_id,namespace)" +
				" VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT(scope_type,scope_id,namespace) DO "
			if req.ExpectedRevision == nil {
				stmt += "UPDATE SET config_json=excluded.config_json,updated_by=excluded.updated_by,updated_at=excluded.updated_at,revision=c.revision+1"
			} else {
				stmt += "NOTHING"
			}
		}
		var nextRev int64
		err = dbError(q.row(stmt+" RETURNING revision", args...).Scan(&nextRev))
		if errors.Is(err, jl.ErrNotFound) {
			return jl.ConfigEntry{}, jl.ErrInvalidTransition
		}
		if err != nil {
			return jl.ConfigEntry{}, err
		}
		if err := q.wake(); err != nil {
			return jl.ConfigEntry{}, err
		}
		return jl.ConfigEntry{
			ScopeType: req.ScopeType,
			ScopeID:   req.ScopeID,
			Namespace: req.Namespace,
			Config:    req.Config,
			Revision:  nextRev,
			UpdatedBy: req.UpdatedBy,
			UpdatedAt: now,
		}, nil
	})
}

// DeleteConfig removes a dynamic config entry and triggers wakeups when a row was deleted.
func (s *Store) DeleteConfig(ctx context.Context, scopeType jl.ConfigScopeType, scopeID, namespace string) (bool, error) {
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
	return atomic(ctx, s, func(q session) (bool, error) {
		if err := q.lockCap(namespace, scopeType, scopeID); err != nil {
			return false, err
		}
		n, err := q.exec(
			"DELETE FROM "+q.configs+" WHERE scope_type=$1 AND scope_id=$2 AND namespace=$3",
			string(scopeType), scopeID, namespace,
		)
		if err != nil {
			return false, err
		}
		if n > 0 {
			if err := q.wake(); err != nil {
				return false, err
			}
		}
		return n > 0, nil
	})
}

// GetConfig returns one dynamic config entry or nil when absent.
func (s *Store) GetConfig(ctx context.Context, scopeType jl.ConfigScopeType, scopeID, namespace string) (*jl.ConfigEntry, error) {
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
	return s.read(ctx).getConfig(scopeType, scopeID, namespace)
}

// ListConfigs returns matching dynamic config entries ordered by (namespace, scope_type, scope_id) ASC.
func (s *Store) ListConfigs(ctx context.Context, filter jl.ConfigFilter) ([]jl.ConfigEntry, error) {
	filter, err := filter.Normalize()
	if err != nil {
		return nil, err
	}
	q := s.read(ctx)
	cfgCol := "config_json"
	if q.pg {
		cfgCol = "config_json::text"
	}
	var args params
	var clauses []string
	if filter.Namespace != "" {
		clauses = append(clauses, "namespace="+args.bind(filter.Namespace))
	}
	if filter.ScopeType != "" {
		clauses = append(clauses, "scope_type="+args.bind(string(filter.ScopeType)))
	}
	if filter.ScopeID != "" {
		clauses = append(clauses, "scope_id="+args.bind(filter.ScopeID))
	}
	stmt := "SELECT scope_type,scope_id,namespace," + cfgCol + ",revision,updated_by,updated_at FROM " + q.configs
	if len(clauses) > 0 {
		stmt += " WHERE " + strings.Join(clauses, " AND ")
	}
	stmt += " ORDER BY namespace" + q.collation + ",scope_type" + q.collation + ",scope_id" + q.collation
	return query(q, scanConfigEntry, stmt, args...)
}

// UpsertConfigSchema creates or updates a custom config schema record.
func (s *Store) UpsertConfigSchema(ctx context.Context, namespace string, schema json.RawMessage, description string) (jl.ConfigSchema, error) {
	if !jl.ValidConfigNamespace(namespace) || namespace == jl.ConfigNamespaceRuntime || jl.RejectSensitiveConfig(description) != nil {
		return jl.ConfigSchema{}, jl.ErrInvalidArgument
	}
	canonical, err := jl.ValidateConfigSchema(schema)
	if err != nil {
		return jl.ConfigSchema{}, err
	}
	return atomic(ctx, s, func(q session) (jl.ConfigSchema, error) {
		now, err := q.now()
		if err != nil {
			return jl.ConfigSchema{}, err
		}
		_, err = q.exec(
			"INSERT INTO "+q.configSchemas+" (namespace,schema_json,description,updated_at) VALUES ($1,$2,$3,$4)"+
				" ON CONFLICT(namespace) DO UPDATE SET schema_json=excluded.schema_json,description=excluded.description,updated_at=excluded.updated_at",
			namespace, string(canonical), optional(description), q.stamp(now),
		)
		if err != nil {
			return jl.ConfigSchema{}, err
		}
		return jl.ConfigSchema{
			Namespace:   namespace,
			Schema:      canonical,
			Description: description,
			UpdatedAt:   now,
		}, nil
	})
}

// GetConfigSchema returns one registered schema or nil when absent.
func (s *Store) GetConfigSchema(ctx context.Context, namespace string) (*jl.ConfigSchema, error) {
	if !jl.ValidConfigNamespace(namespace) {
		return nil, jl.ErrInvalidArgument
	}
	return s.read(ctx).getConfigSchema(namespace)
}

func (q session) getConfigSchema(namespace string) (*jl.ConfigSchema, error) {
	schemaCol := "schema_json"
	if q.pg {
		schemaCol = "schema_json::text"
	}
	row, err := scanConfigSchema(q.row(
		"SELECT namespace,"+schemaCol+",description,updated_at FROM "+q.configSchemas+" WHERE namespace=$1",
		namespace,
	))
	if errors.Is(err, jl.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

// ListConfigSchemas returns all registered custom schemas ordered by namespace ASC.
func (s *Store) ListConfigSchemas(ctx context.Context) ([]jl.ConfigSchema, error) {
	q := s.read(ctx)
	schemaCol := "schema_json"
	if q.pg {
		schemaCol = "schema_json::text"
	}
	return query(
		q,
		scanConfigSchema,
		"SELECT namespace,"+schemaCol+",description,updated_at FROM "+q.configSchemas+" ORDER BY namespace"+q.collation,
	)
}
