package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/postgres"
	"github.com/mudssky/jobloom/go/backend/redis"
	"github.com/mudssky/jobloom/go/backend/sqlite"
	"github.com/mudssky/jobloom/go/internal/sqlstore"
)

type store interface {
	jl.Backend
	Close() error
}
type source struct {
	mode   jl.BackendMode
	dsn    string
	naming jl.DatabaseNamingConfig
}

// The direct SDKs parse their own URLs. Strip only the SQLite scheme; a bare
// path is intentionally not guessed from an unrecognized or mistyped URL.
func (a application) source(c command) (source, error) {
	src := source{naming: jl.DatabaseNamingConfig{Schema: c.flags["schema"], TablePrefix: c.flags["prefix"]}}
	src.dsn = c.flags["dsn"]
	if driver := c.flags["driver"]; driver != "" {
		if src.dsn != "" || (driver != "sqlite" && driver != "postgres") {
			return src, jl.ErrInvalidArgument
		}
		src.mode = jl.BackendMode(driver)
		return src, nil
	}
	if src.dsn == "" {
		src.dsn = a.getenv("JOBLOOM_DSN")
	}
	switch {
	case strings.HasPrefix(src.dsn, "postgres://"), strings.HasPrefix(src.dsn, "postgresql://"):
		src.mode = jl.BackendModePostgres
	case strings.HasPrefix(src.dsn, "redis://"), strings.HasPrefix(src.dsn, "rediss://"):
		if src.naming.Schema != "" {
			return src, jl.ErrInvalidArgument
		}
		src.mode = jl.BackendModeRedis
	case strings.HasPrefix(src.dsn, "sqlite:"), strings.HasPrefix(src.dsn, "file:"):
		src.mode = jl.BackendModeSQLite
		if path, ok := strings.CutPrefix(src.dsn, "sqlite:"); ok {
			src.dsn = strings.TrimPrefix(path, "//")
		}
		path, raw, _ := strings.Cut(src.dsn, "?")
		opts, err := url.ParseQuery(raw)
		if err != nil || path == "" || path == "file:" || path == ":memory:" || path == "file::memory:" || opts.Get("mode") == "memory" {
			return src, jl.ErrInvalidArgument
		}
	default:
		return src, jl.ErrInvalidArgument
	}
	return src, nil
}

// Only db upgrade passes migrate=true. Normal CLI views open physically
// read-only connections, never a backend with a fallback policy or a worker.
func (src source) open(ctx context.Context, migrate bool) (store, error) {
	switch src.mode {
	case jl.BackendModeSQLite:
		return sqlite.Open(ctx, sqlite.Config{DSN: src.dsn, Naming: src.naming, ReadOnly: !migrate, AutoMigrate: migrate})
	case jl.BackendModePostgres:
		return postgres.Open(ctx, postgres.Config{DSN: src.dsn, Naming: src.naming, ReadOnly: !migrate, AutoMigrate: migrate})
	case jl.BackendModeRedis:
		if !migrate {
			return redis.Open(ctx, redis.Config{URL: src.dsn, KeyPrefix: src.naming.TablePrefix, ReadOnly: true})
		}
	}
	return nil, jl.ErrInvalidArgument
}

func (a application) upgrade(ctx context.Context, c command) error {
	src, err := a.source(c)
	if err != nil {
		return err
	}
	data := map[string]string{"backend": string(src.mode), "version": sqlstore.LatestRevision()}
	if c.name == "db upgrade-sql" {
		var ddl string
		switch src.mode {
		case jl.BackendModeSQLite:
			ddl, err = sqlite.UpgradeSQL(src.naming)
		case jl.BackendModePostgres:
			ddl, err = postgres.UpgradeSQL(src.naming)
		default:
			return jl.ErrInvalidArgument
		}
		if err != nil {
			return err
		}
		data["sql"] = ddl
	} else {
		backend, err := src.open(ctx, true)
		if err != nil {
			return err
		}
		defer backend.Close()
		data["status"] = "verified"
	}
	return a.result(data)
}

// Borrow the real v1 route and DTO layer even for local command output. A
// new private field on Job or Run cannot accidentally enter CLI JSON.
func direct(b store) http.Handler {
	l := jl.New(jl.WithServiceName("local"), jl.WithBackend(b))
	return jl.ReadOnlyHTTPHandler(b, l.Health)
}

type response struct {
	bytes.Buffer
	status int
	header http.Header
}

func (r *response) Header() http.Header    { return r.header }
func (r *response) WriteHeader(status int) { r.status = status }

func (a application) read(ctx context.Context, c command, path string, query url.Values) error {
	src, err := a.source(c)
	if err != nil {
		return err
	}
	b, err := src.open(ctx, false)
	if err != nil {
		return err
	}
	defer b.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, path, nil)
	if err != nil {
		return jl.ErrInvalidArgument
	}
	req.URL.RawQuery = query.Encode()
	res := response{status: http.StatusOK, header: make(http.Header)}
	direct(b).ServeHTTP(&res, req)
	if res.status != http.StatusOK {
		var problem jl.CodedError
		if err = json.Unmarshal(res.Bytes(), &problem); err != nil {
			return jl.ErrInternal
		}
		return safeError(&problem)
	}
	return a.printJSON(res.Bytes())
}
