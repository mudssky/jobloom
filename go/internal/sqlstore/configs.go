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

// clampGlobalLimit enforces cluster-wide runtime.global_limit caps (queue and global)
// atomically before locking any Job row. When no global_limit is configured, it incurs
// only two primary-key point lookups and acquires zero advisory locks.
func (q session) clampGlobalLimit(queue string, limit int) (int, error) {
	qCfg, err := q.getConfig(jl.ConfigScopeQueue, queue, jl.ConfigNamespaceRuntime)
	if err != nil {
		return 0, err
	}
	if qCfg != nil {
		if capLimit, ok := jl.ExtractRuntimeGlobalLimit(qCfg.Config); ok {
			if q.pg {
				if _, err := q.exec("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", "jobloom:glim:"+q.Namespace()+":q:"+queue); err != nil {
					return 0, err
				}
			}
			var running int
			if err := q.row("SELECT count(*) FROM "+q.jobs+" WHERE queue=$1 AND status='running'", queue).Scan(&running); err != nil {
				return 0, dbError(err)
			}
			rem := capLimit - running
			if rem <= 0 {
				return 0, nil
			}
			if rem < limit {
				limit = rem
			}
		}
	}
	gCfg, err := q.getConfig(jl.ConfigScopeGlobal, jl.ConfigGlobalScopeID, jl.ConfigNamespaceRuntime)
	if err != nil {
		return 0, err
	}
	if gCfg != nil {
		if capLimit, ok := jl.ExtractRuntimeGlobalLimit(gCfg.Config); ok {
			if q.pg {
				if _, err := q.exec("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", "jobloom:glim:"+q.Namespace()+":global"); err != nil {
					return 0, err
				}
			}
			var running int
			if err := q.row("SELECT count(*) FROM "+q.jobs+" WHERE status='running'").Scan(&running); err != nil {
				return 0, dbError(err)
			}
			rem := capLimit - running
			if rem <= 0 {
				return 0, nil
			}
			if rem < limit {
				limit = rem
			}
		}
	}
	return limit, nil
}

// UpsertConfig creates or updates a dynamic config entry with optional optimistic CAS revision checking.
func (s *Store) UpsertConfig(ctx context.Context, req jl.UpsertConfigRequest) (jl.ConfigEntry, error) {
	req, err := req.Normalize()
	if err != nil {
		return jl.ConfigEntry{}, err
	}
	return atomic(ctx, s, func(q session) (jl.ConfigEntry, error) {
		now, err := q.now()
		if err != nil {
			return jl.ConfigEntry{}, err
		}
		var prevRev int64
		var exists bool
		err = q.row(
			"SELECT revision FROM "+q.configs+" WHERE scope_type=$1 AND scope_id=$2 AND namespace=$3"+q.lock(false),
			string(req.ScopeType), req.ScopeID, req.Namespace,
		).Scan(&prevRev)
		if err == nil {
			exists = true
		} else if !errors.Is(dbError(err), jl.ErrNotFound) {
			return jl.ConfigEntry{}, dbError(err)
		}
		if req.ExpectedRevision != nil {
			cur := int64(0)
			if exists {
				cur = prevRev
			}
			if cur != *req.ExpectedRevision {
				return jl.ConfigEntry{}, jl.ErrInvalidTransition
			}
		}
		nextRev := int64(1)
		if exists {
			nextRev = prevRev + 1
			if err := q.change(
				jl.ErrInvalidTransition,
				"UPDATE "+q.configs+" SET config_json=$1,revision=$2,updated_by=$3,updated_at=$4 WHERE scope_type=$5 AND scope_id=$6 AND namespace=$7",
				string(req.Config), nextRev, optional(req.UpdatedBy), q.stamp(now),
				string(req.ScopeType), req.ScopeID, req.Namespace,
			); err != nil {
				return jl.ConfigEntry{}, err
			}
		} else {
			if err := q.change(
				jl.ErrAlreadyExists,
				"INSERT INTO "+q.configs+" (scope_type,scope_id,namespace,config_json,revision,updated_by,updated_at) VALUES ($1,$2,$3,$4,$5,$6,$7)",
				string(req.ScopeType), req.ScopeID, req.Namespace, string(req.Config), nextRev, optional(req.UpdatedBy), q.stamp(now),
			); err != nil {
				return jl.ConfigEntry{}, err
			}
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
	if !jl.ValidConfigNamespace(namespace) {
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
	q := s.read(ctx)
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
