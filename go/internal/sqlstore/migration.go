package sqlstore

import (
	"regexp"
	"strings"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/contracts"
)

var (
	tables0001 = []string{"schema_migrations", "jobs", "runs", "attempts", "schedules", "schedule_runs", "leader_leases", "cache"}
	tables0002 = []string{"workers", "resource_limits"}
	tables0003 = []string{"configs", "config_schemas"}
	allTables  = append(append(append([]string(nil), tables0001...), tables0002...), tables0003...)
	identifier = regexp.MustCompile(`\b(idx_|uq_)?jobloom_[a-z0-9_]+\b`)
)

func (s *Store) source0001() string {
	if s.pg {
		return contracts.Postgres
	}
	return contracts.SQLite
}

func (s *Store) source0002() string {
	if s.pg {
		return contracts.Postgres0002
	}
	return contracts.SQLite0002
}

func (s *Store) source0003() string {
	if s.pg {
		return contracts.Postgres0003
	}
	return contracts.SQLite0003
}

// Only tokens from the embedded immutable revisions are substituted. Table
// suffixes go through the same allowlist as ordinary statements. A postgres
// index name has no schema component, even when its table is qualified.
func (s *Store) render(source string) (string, error) {
	var invalid bool
	statement := identifier.ReplaceAllStringFunc(source, func(token string) string {
		if logical, found := strings.CutPrefix(token, "jobloom_"); found {
			name, err := s.cfg.Naming.Table(s.cfg.Mode, logical)
			if err != nil {
				invalid = true
			}
			return name
		}
		idx := strings.Replace(token, "jobloom_", s.cfg.Naming.TablePrefix, 1)
		if len(idx) > 63 {
			invalid = true
		}
		return `"` + idx + `"`
	})
	if invalid {
		return "", jl.ErrInvalidArgument
	}
	// The catalog check is our idempotence guard. Failing on a name
	// collision is safer than adopting an unrelated existing table/index.
	statement = strings.ReplaceAll(statement, " IF NOT EXISTS ", " ")
	return statement, nil
}

func (s *Store) schemaSQL() string {
	if s.cfg.Naming.Schema == "" {
		return ""
	}
	return `CREATE SCHEMA IF NOT EXISTS "` + s.cfg.Naming.Schema + `"`
}

// UpgradeSQL emits a complete, fail-fast bootstrap for an EMPTY namespace
// covering revisions 0001, 0002 and 0003. This deliberately fails on existing tables.
// Use Open(AutoMigrate) to verify or upgrade an existing installation instead
// of blindly stamping it.
func UpgradeSQL(mode jl.BackendMode, naming jl.DatabaseNamingConfig) (string, error) {
	s, err := layout(Config{Mode: mode, Naming: naming})
	if err != nil {
		return "", err
	}
	body1, err := s.render(s.source0001())
	if err != nil {
		return "", err
	}
	body2, err := s.render(s.source0002())
	if err != nil {
		return "", err
	}
	body3, err := s.render(s.source0003())
	if err != nil {
		return "", err
	}
	var sql strings.Builder
	// These literals contain only normalized identifiers and hex digests,
	// never a supplied value or an interpolated connection string.
	sql.WriteString("-- JobLoom 0003. Empty namespace only. Stop on the first error.\n")
	now := "CAST(strftime('%s','now') AS INTEGER)*1000+CAST(substr(strftime('%f','now'),4,3) AS INTEGER)"
	if s.pg {
		sql.WriteString("BEGIN;\nSELECT pg_advisory_xact_lock(hashtextextended('jobloom:migrate:" + s.Namespace() + "',0));\n")
		if schema := s.schemaSQL(); schema != "" {
			sql.WriteString(schema + ";\n")
		}
		now = "clock_timestamp()"
	} else {
		sql.WriteString("BEGIN IMMEDIATE;\n")
	}
	sql.WriteString(body1)
	sql.WriteString("\nINSERT INTO " + s.migrations + " (version,checksum,applied_at) VALUES ('0001','" + checksum(s.source0001()) + "'," + now + ");\n")
	sql.WriteString(body2)
	sql.WriteString("\nINSERT INTO " + s.migrations + " (version,checksum,applied_at) VALUES ('0002','" + checksum(s.source0002()) + "'," + now + ");\n")
	sql.WriteString(body3)
	sql.WriteString("\nINSERT INTO " + s.migrations + " (version,checksum,applied_at) VALUES ('0003','" + checksum(s.source0003()) + "'," + now + ");\nCOMMIT;\n")
	return sql.String(), nil
}

func (q session) applyRevision(version, source string) error {
	ddl, err := q.render(source)
	if err != nil {
		return err
	}
	// Embedded revisions consist of simple statements only, no procedural
	// blocks or semicolons in literals. Native PG accepts one per Exec.
	for _, part := range strings.Split(ddl, ";") {
		if step := strings.TrimSpace(part); step != "" {
			if _, err = q.exec(step); err != nil {
				return err
			}
		}
	}
	now, err := q.now()
	if err != nil {
		return err
	}
	return q.change(jl.ErrInvalidTransition, "INSERT INTO "+q.migrations+"(version,checksum,applied_at) VALUES ($1,$2,$3)", version, checksum(source), q.stamp(now))
}

func (q session) existingTables() (map[string]bool, error) {
	var args params
	names := make([]any, len(allTables))
	for i, logical := range allTables {
		names[i] = q.cfg.Naming.TablePrefix + logical
	}
	in := args.group(names...)
	stmt := "SELECT name FROM sqlite_schema WHERE type='table' AND name IN " + in
	if q.pg {
		schema := args.bind(optional(q.cfg.Naming.Schema))
		stmt = "SELECT tablename FROM pg_catalog.pg_tables WHERE tablename IN " + in + " AND schemaname=COALESCE(" + schema + "::text,current_schema()::text)"
	}
	found, err := query(q, func(r Row) (string, error) {
		var name string
		return name, r.Scan(&name)
	}, stmt, args...)
	if err != nil {
		return nil, err
	}
	out := make(map[string]bool, len(found))
	for _, name := range found {
		out[name] = true
	}
	return out, nil
}

func (q session) prepare(migrate bool) error {
	if q.pg && migrate {
		if _, err := q.exec("SELECT pg_advisory_xact_lock(hashtextextended($1,0))", "jobloom:migrate:"+q.Namespace()); err != nil {
			return err
		}
		if schema := q.schemaSQL(); schema != "" {
			if _, err := q.exec(schema); err != nil {
				return err
			}
		}
	}
	existing, err := q.existingTables()
	if err != nil {
		return err
	}
	sum1, sum2, sum3 := checksum(q.source0001()), checksum(q.source0002()), checksum(q.source0003())
	if len(existing) == 0 {
		if !migrate {
			return jl.ErrInvalidTransition
		}
		if err := q.applyRevision("0001", q.source0001()); err != nil {
			return err
		}
		if err := q.applyRevision("0002", q.source0002()); err != nil {
			return err
		}
		return q.applyRevision("0003", q.source0003())
	}
	if !existing[q.cfg.Naming.TablePrefix+"schema_migrations"] {
		return jl.ErrInvalidTransition
	}
	type applied struct{ version, sum string }
	revs, err := query(q, func(r Row) (applied, error) {
		var a applied
		return a, r.Scan(&a.version, &a.sum)
	}, "SELECT version,checksum FROM "+q.migrations)
	if err != nil {
		return err
	}
	var has1, has2, has3 bool
	for _, r := range revs {
		switch r.version {
		case "0001":
			if r.sum != sum1 || has1 {
				return jl.ErrInvalidTransition
			}
			has1 = true
		case "0002":
			if r.sum != sum2 || has2 {
				return jl.ErrInvalidTransition
			}
			has2 = true
		case "0003":
			if r.sum != sum3 || has3 {
				return jl.ErrInvalidTransition
			}
			has3 = true
		default:
			return jl.ErrInvalidTransition
		}
	}
	if !has1 || (has3 && !has2) {
		return jl.ErrInvalidTransition
	}
	if has3 {
		if len(existing) != len(allTables) {
			return jl.ErrInvalidTransition
		}
		return nil
	}
	if has2 {
		expectedCount := len(tables0001) + len(tables0002)
		if len(existing) != expectedCount {
			return jl.ErrInvalidTransition
		}
		for _, logical := range append(append([]string(nil), tables0001...), tables0002...) {
			if !existing[q.cfg.Naming.TablePrefix+logical] {
				return jl.ErrInvalidTransition
			}
		}
		if !migrate {
			return jl.ErrInvalidTransition
		}
		return q.applyRevision("0003", q.source0003())
	}
	// Existing 0001 installation: verify all baseline tables exist and no 0002/0003
	// tables pre-exist before applying additive revisions 0002 and 0003.
	if len(existing) != len(tables0001) {
		return jl.ErrInvalidTransition
	}
	for _, logical := range tables0001 {
		if !existing[q.cfg.Naming.TablePrefix+logical] {
			return jl.ErrInvalidTransition
		}
	}
	if !migrate {
		return jl.ErrInvalidTransition
	}
	if err := q.applyRevision("0002", q.source0002()); err != nil {
		return err
	}
	return q.applyRevision("0003", q.source0003())
}
