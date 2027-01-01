package jobloom

import "regexp"

// DatabaseNamingConfig isolates the v1 schema in an application's database.
type DatabaseNamingConfig struct {
	Schema      string `json:"schema,omitempty"`
	TablePrefix string `json:"table_prefix"`
}

// DefaultDatabaseNaming returns the canonical namespace with no explicit schema.
func DefaultDatabaseNaming() DatabaseNamingConfig {
	return DatabaseNamingConfig{TablePrefix: "jobloom_"}
}

var sqlIdentifier = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// Normalize validates the entire namespace (including derived index names)
// before SQL generation. SQLite ignores the PostgreSQL-only schema setting.
func (c DatabaseNamingConfig) Normalize(mode BackendMode) (DatabaseNamingConfig, error) {
	if mode == BackendModeSQLite {
		c.Schema = ""
	} else if mode != BackendModePostgres {
		return DatabaseNamingConfig{}, ErrInvalidArgument
	}
	if c.TablePrefix == "" {
		c.TablePrefix = DefaultDatabaseNaming().TablePrefix
	}
	// "idx_" + prefix + "schedule_runs_sched" is a longest physical name.
	if !sqlIdentifier.MatchString(c.TablePrefix) || len(c.TablePrefix)+len("idx_schedule_runs_sched") > 63 ||
		(c.Schema != "" && (!sqlIdentifier.MatchString(c.Schema) || len(c.Schema) > 63)) {
		return DatabaseNamingConfig{}, ErrInvalidArgument
	}
	return c, nil
}

// Table returns a quoted, qualified name for a known logical table only.
func (c DatabaseNamingConfig) Table(mode BackendMode, logical string) (string, error) {
	c, err := c.Normalize(mode)
	if err != nil {
		return "", err
	}
	switch logical {
	case "runs", "jobs", "attempts", "schedules", "schedule_runs", "leader_leases", "cache", "schema_migrations", "workers", "resource_limits", "configs", "config_schemas", "queue_pauses", "run_finishes", "job_steps":
	default:
		return "", ErrInvalidArgument
	}
	name := `"` + c.TablePrefix + logical + `"`
	if c.Schema != "" {
		name = `"` + c.Schema + `".` + name
	}
	return name, nil
}
