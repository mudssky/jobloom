package sqlstore

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	jl "github.com/mudssky/jobloom/go"
)

// Store shares a SQL protocol across native pgx and database/sql SQLite.
// Local cursors are bounded discovery hints, never authority for a claim.
type Store struct {
	scans                                                    claimScans
	db                                                       DB
	cfg                                                      Config
	pg                                                       bool
	jobs, runs, attempts, schedules, executions              string
	leaders, cache, migrations, workers                      string
	resourceLimits, configs, configSchemas, pauses, finishes string
	collation, channel                                       string
}

var (
	_ jl.Backend            = (*Store)(nil)
	_ jl.BatchEnqueuer      = (*Store)(nil)
	_ jl.CacheStore         = (*Store)(nil)
	_ jl.LeaderLock         = (*Store)(nil)
	_ jl.WorkerStore        = (*Store)(nil)
	_ jl.ResourceLimitStore = (*Store)(nil)
	_ jl.ConfigStore        = (*Store)(nil)
	_ jl.DispatchStore      = (*Store)(nil)
	_ jl.RunFinishStore     = (*Store)(nil)
	_ jl.GovernanceStore    = (*Store)(nil)
	_ jl.MaintenanceStore   = (*Store)(nil)

	// ErrBusySnapshot requires rollback of the complete caller-owned transaction.
	ErrBusySnapshot = fmt.Errorf("%w: stale SQLite snapshot; restart the transaction", jl.ErrBackendUnavailable)
	// ErrBusy also covers contention at the SQLite adapter's write entrance.
	ErrBusy = fmt.Errorf("%w: database busy", jl.ErrBackendUnavailable)
)

func layout(cfg Config) (*Store, error) {
	names, err := cfg.Naming.Normalize(cfg.Mode)
	if err != nil || cfg.ReadOnly && (cfg.AutoMigrate || cfg.Notify) {
		return nil, jl.ErrInvalidArgument
	}
	if cfg.HistoryLimit == 0 {
		cfg.HistoryLimit = 100
	}
	if cfg.HistoryLimit < 1 || cfg.HistoryLimit > 1000 {
		return nil, jl.ErrInvalidArgument
	}
	cfg.Naming = names
	s := &Store{cfg: cfg, pg: cfg.Mode == jl.BackendModePostgres}
	for logical, dest := range map[string]*string{
		"jobs": &s.jobs, "runs": &s.runs, "attempts": &s.attempts, "schedules": &s.schedules,
		"schedule_runs": &s.executions, "leader_leases": &s.leaders, "cache": &s.cache, "schema_migrations": &s.migrations,
		"workers": &s.workers, "resource_limits": &s.resourceLimits,
		"configs": &s.configs, "config_schemas": &s.configSchemas, "queue_pauses": &s.pauses, "run_finishes": &s.finishes,
	} {
		*dest, err = names.Table(cfg.Mode, logical)
		if err != nil {
			return nil, err
		}
	}
	if s.pg {
		s.collation = ` COLLATE "C"`
		s.channel = "jlq_" + checksum(s.Namespace())[:32]
	}
	return s, nil
}

// Open verifies storage compatibility before allowing any traffic. Only
// explicit auto-migration is allowed to initialize an empty namespace.
func Open(ctx context.Context, db DB, cfg Config) (*Store, error) {
	s, err := layout(cfg)
	if err != nil || db == nil {
		return nil, jl.ErrInvalidArgument
	}
	s.db = db
	if cfg.AutoMigrate {
		_, err = atomic(ctx, s, func(q session) (struct{}, error) { return struct{}{}, q.prepare(true) })
	} else {
		err = s.read(ctx).prepare(false)
	}
	if err != nil {
		return nil, err
	}
	if s.pg && s.cfg.Naming.Schema == "" {
		// A default search path and an explicit schema naming the same
		// namespace must receive precisely the same committed hints.
		var schema string
		if err := s.read(ctx).row("SELECT current_schema()").Scan(&schema); err != nil {
			return nil, dbError(err)
		}
		s.channel = "jlq_" + checksum(schema + ":" + s.cfg.Naming.TablePrefix)[:32]
	}
	return s, nil
}

// Channel returns the cross-language, namespace-specific PG wake-up channel.
func (s *Store) Channel() string { return s.channel }

// Namespace is the normalized schema/prefix pair used for locks and hints.
func (s *Store) Namespace() string { return s.cfg.Naming.Schema + ":" + s.cfg.Naming.TablePrefix }

// ReadOnly reports whether this handle is restricted to inspection.
func (s *Store) ReadOnly() bool { return s.cfg.ReadOnly }

// Mode identifies the fixed SQL authority used by this handle.
func (s *Store) Mode() jl.BackendMode { return s.cfg.Mode }

// DegradedReason returns no local fallback reason for a SQL store.
func (s *Store) DegradedReason() string { return "" }

// Now samples the authority clock in UTC millisecond precision.
func (s *Store) Now(ctx context.Context) (time.Time, error) { return s.read(ctx).now() }

type session struct {
	*Store
	ctx  context.Context
	conn Conn
	woke *bool
}

func (s *Store) read(ctx context.Context) session { return session{Store: s, ctx: ctx, conn: s.db} }

func (q session) now() (time.Time, error) {
	if err := q.ctx.Err(); err != nil {
		return time.Time{}, err
	}
	if !q.pg {
		return instant(time.Now()), nil
	}
	var ms int64
	err := q.row("SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint").Scan(&ms)
	return time.UnixMilli(ms).UTC(), dbError(err)
}

// Only independently acquired transactions may be replayed. No application
// callbacks run here, and each attempt starts on a new snapshot. An ambiguous
// COMMIT is never retried as an admission.
func atomic[T any](ctx context.Context, s *Store, fn func(session) (T, error)) (T, error) {
	var zero T
	if s.cfg.ReadOnly {
		return zero, jl.ErrForbidden
	}
	start := time.Now()
	for retry := 0; ; retry++ {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		result, err := attempt(ctx, s, fn)
		if err == nil {
			return result, nil
		}
		if s.pg || retry >= 3 || time.Since(start) >= 5*time.Second || !(errors.Is(err, ErrBusy) || errors.Is(err, ErrBusySnapshot)) {
			return zero, err
		}
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-time.After((5 << retry) * time.Millisecond):
		}
	}
}

func attempt[T any](ctx context.Context, s *Store, fn func(session) (T, error)) (T, error) {
	var zero T
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return zero, dbError(err)
	}
	done := false
	rollback := func() error {
		done = true
		cleanup, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		return tx.Rollback(cleanup)
	}
	defer func() {
		if !done {
			_ = rollback()
		}
	}()
	woke := false
	v, err := fn(session{Store: s, ctx: ctx, conn: tx, woke: &woke})
	if err != nil {
		return zero, dbError(err)
	}
	if err = ctx.Err(); err != nil {
		return zero, err
	}
	if err = tx.Commit(ctx); err != nil {
		// Only a confirmed rollback of a busy SQLite commit is replayable.
		if !s.pg && errors.Is(dbError(err), ErrBusy) && rollback() == nil {
			return zero, ErrBusy
		}
		return zero, jl.ErrOutcomeUnknown
	}
	done = true
	if woke && s.cfg.OnWake != nil {
		s.cfg.OnWake()
	}
	return v, nil
}

// Do not surface driver strings: they may include SQL values or credentials.
func dbError(err error) error {
	if err == nil {
		return nil
	}
	var public *jl.CodedError
	if errors.As(err, &public) {
		return err
	}
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return jl.ErrNotFound
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}
	var pg interface{ SQLState() string }
	if errors.As(err, &pg) {
		switch pg.SQLState() {
		case "23505":
			return jl.ErrAlreadyExists
		case "22003", "23514", "23502", "23503", "22021", "22P02", "22P05":
			return jl.ErrInvalidArgument
		case "25006", "42501":
			return jl.ErrForbidden
		}
	}
	var sqlite interface{ Code() int }
	if errors.As(err, &sqlite) {
		switch code := sqlite.Code(); {
		case code == 517:
			return ErrBusySnapshot // SQLITE_BUSY_SNAPSHOT
		case code&255 == 5 || code&255 == 6:
			return ErrBusy
		case code == 1555 || code == 2067:
			return jl.ErrAlreadyExists
		case code&255 == 19:
			return jl.ErrInvalidArgument
		case code&255 == 8:
			return jl.ErrForbidden
		}
	}
	return jl.ErrBackendUnavailable
}

// IsBusy reports SQLite contention for initialization before the first
// migration transaction. A caller-owned snapshot must never be retried here.
func IsBusy(err error) bool { return errors.Is(dbError(err), ErrBusy) }

func (q session) row(stmt string, args ...any) Row { return q.conn.QueryRow(q.ctx, stmt, args...) }
func (q session) exec(stmt string, args ...any) (int64, error) {
	n, err := q.conn.Exec(q.ctx, stmt, args...)
	return n, dbError(err)
}
func (q session) change(mismatch error, stmt string, args ...any) error {
	n, err := q.exec(stmt, args...)
	if err != nil {
		return err
	}
	if n != 1 {
		return mismatch
	}
	return nil
}
func (q session) wake() error {
	if q.woke != nil {
		*q.woke = true
	}
	if !q.pg {
		return nil
	}
	_, err := q.exec("SELECT pg_notify($1,'')", q.channel)
	return err
}

// Serialize changes even before the first row exists. The table OID,
// not the spelling of its schema, seeds the cross-SDK advisory key.
func (q session) guard(table, value string, shared bool) error {
	if !q.pg {
		return nil
	}
	fn := "pg_advisory_xact_lock"
	if shared {
		fn += "_shared"
	}
	_, err := q.exec("SELECT "+fn+"(hashtextextended($1,to_regclass($2)::oid::bigint))", value, table)
	return err
}

func (q session) lock(skip bool) string {
	if !q.pg {
		return ""
	}
	if skip {
		return " FOR UPDATE SKIP LOCKED"
	}
	return " FOR UPDATE"
}

// PG samples the clock in the guarded UPDATE as well as after row locking.
// SQLite already holds the database's write lock when it samples host UTC.
func (q session) live(clockArg string) string {
	if q.pg {
		return "clock_timestamp()"
	}
	return clockArg
}
func (q session) stamp(t time.Time) any {
	if q.pg {
		return instant(t)
	}
	return t.UnixMilli()
}
func (q session) optionalStamp(t *time.Time) any {
	if t == nil {
		return nil
	}
	return q.stamp(*t)
}
func instant(t time.Time) time.Time { return t.UTC().Truncate(time.Millisecond) }
func optional(v string) any {
	if v == "" {
		return nil
	}
	return v
}
func document(v json.RawMessage) any {
	if len(v) == 0 {
		return nil
	}
	return string(v)
}
func validDocument(v json.RawMessage) bool { return utf8.Valid(v) && json.Valid(v) }
func validLabel(s string) bool {
	return strings.TrimSpace(s) != "" && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
func checksum(s string) string {
	digest := sha256.Sum256([]byte(s))
	return hex.EncodeToString(digest[:])
}
func newID(kind string) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return kind + "_" + hex.EncodeToString(b[:])
}

type params []any

func (p *params) bind(v any) string {
	*p = append(*p, v)
	return "$" + strconv.Itoa(len(*p))
}
func (p *params) group(values ...any) string {
	vars := make([]string, len(values))
	for i, v := range values {
		vars[i] = p.bind(v)
	}
	return "(" + strings.Join(vars, ",") + ")"
}
