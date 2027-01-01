package sqlstore

import (
	"regexp"
	"strings"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/contracts"
)

var identifier = regexp.MustCompile(`\b(idx_|uq_)?jobloom_[a-z0-9_]+\b`)

type revision struct {
	version, sqlite, postgres string
	tables                    []string
}

// The offline bootstrap, online verifier and CLI must agree on one append-only
// sequence. Checksums always cover the canonical, unrendered SQL.
var revisions = []revision{
	{"0001", contracts.SQLite, contracts.Postgres, []string{
		"schema_migrations", "jobs", "runs", "attempts", "schedules", "schedule_runs", "leader_leases", "cache",
	}},
	{"0002", contracts.SQLite0002, contracts.Postgres0002, []string{"workers", "resource_limits"}},
	{"0003", contracts.SQLite0003, contracts.Postgres0003, []string{"configs", "config_schemas"}},
	{"0004", contracts.SQLite0004, contracts.Postgres0004, []string{"queue_pauses"}},
	{"0005", contracts.SQLite0005, contracts.Postgres0005, []string{"run_finishes"}},
	{"0006", contracts.SQLite0006, contracts.Postgres0006, []string{"job_steps"}},
}

// LatestRevision is the storage revision reported by both CLI upgrade commands.
func LatestRevision() string { return revisions[len(revisions)-1].version }

func (r revision) source(pg bool) string {
	if pg {
		return r.postgres
	}
	return r.sqlite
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
// through the latest revision. This deliberately fails on existing tables.
// Use Open(AutoMigrate) to verify or upgrade an existing installation instead
// of blindly stamping it.
func UpgradeSQL(mode jl.BackendMode, naming jl.DatabaseNamingConfig) (string, error) {
	s, err := layout(Config{Mode: mode, Naming: naming})
	if err != nil {
		return "", err
	}
	var sql strings.Builder
	// These literals contain only normalized identifiers and hex digests,
	// never a supplied value or an interpolated connection string.
	sql.WriteString("-- JobLoom " + LatestRevision() + ". Empty namespace only. Stop on the first error.\n")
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
	for _, rev := range revisions {
		source := rev.source(s.pg)
		body, err := s.render(source)
		if err != nil {
			return "", err
		}
		sql.WriteString(body)
		sql.WriteString("\nINSERT INTO " + s.migrations + " (version,checksum,applied_at) VALUES ('" + rev.version + "','" + checksum(source) + "'," + now + ");\n")
	}
	sql.WriteString("COMMIT;\n")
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
	var names []any
	for _, rev := range revisions {
		for _, logical := range rev.tables {
			names = append(names, q.cfg.Naming.TablePrefix+logical)
		}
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
	installed, err := q.verifiedPrefix(existing)
	if err != nil {
		return err
	}
	if !migrate && installed != len(revisions) {
		return jl.ErrInvalidTransition
	}
	for _, rev := range revisions[installed:] {
		if err := q.applyRevision(rev.version, rev.source(q.pg)); err != nil {
			return err
		}
	}
	return nil
}

// Only an empty namespace or an exact prefix of the migration history can
// be upgraded. Missing baseline tables and precreated future tables both fail.
func (q session) verifiedPrefix(existing map[string]bool) (int, error) {
	if len(existing) == 0 {
		return 0, nil
	}
	prefix := q.cfg.Naming.TablePrefix
	if !existing[prefix+"schema_migrations"] {
		return 0, jl.ErrInvalidTransition
	}
	type applied struct{ version, sum string }
	rows, err := query(q, func(r Row) (applied, error) {
		var a applied
		return a, r.Scan(&a.version, &a.sum)
	}, "SELECT version,checksum FROM "+q.migrations+" ORDER BY version LIMIT $1", len(revisions)+1)
	if err != nil {
		return 0, err
	}
	if len(rows) == 0 || len(rows) > len(revisions) {
		return 0, jl.ErrInvalidTransition
	}
	expected := 0
	for i, row := range rows {
		rev := revisions[i]
		if row.version != rev.version || row.sum != checksum(rev.source(q.pg)) {
			return 0, jl.ErrInvalidTransition
		}
		for _, logical := range rev.tables {
			if !existing[prefix+logical] {
				return 0, jl.ErrInvalidTransition
			}
			expected++
		}
	}
	if expected != len(existing) {
		return 0, jl.ErrInvalidTransition
	}
	return len(rows), nil
}
