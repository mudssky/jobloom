// Command long_worker indexes an immutable document in resumable pages.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/backend/sqlite"
)

const kind = "document.index"

type indexer struct {
	db   *sqlite.Backend
	jobs string
}

func open(ctx context.Context, path string) (*indexer, error) {
	cfg := sqlite.Config{DSN: path, AutoMigrate: true, Naming: jl.DatabaseNamingConfig{TablePrefix: "indexer_"}}
	jobs, err := cfg.Naming.Table(jl.BackendModeSQLite, "jobs")
	if err != nil {
		return nil, err
	}
	db, err := sqlite.Open(ctx, cfg)
	if err != nil {
		return nil, err
	}
	_, err = db.DB().ExecContext(ctx, `CREATE TABLE IF NOT EXISTS document_index(
 job_id TEXT PRIMARY KEY, pages INTEGER NOT NULL, words INTEGER NOT NULL)`)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &indexer{db, jobs}, nil
}

type progress struct {
	Pages int `json:"pages"`
	Words int `json:"words"`
}

func (s *indexer) load(ctx context.Context, id string) (progress, error) {
	var p progress
	err := s.db.DB().QueryRowContext(ctx, "SELECT pages,words FROM document_index WHERE job_id=?", id).Scan(&p.Pages, &p.Words)
	if errors.Is(err, sql.ErrNoRows) {
		return progress{}, nil
	}
	return p, err
}

// Save the summary and cursor together. In SQLite a single write statement
// serializes with takeover/cancellation. An earlier GetJob check would race.
func (s *indexer) save(ctx context.Context, j *jl.Job, p progress) error {
	res, err := s.db.DB().ExecContext(ctx, `INSERT INTO document_index(job_id,pages,words)
 SELECT id,?,? FROM `+s.jobs+`
 WHERE id=? AND status='running' AND active_attempt_id=? AND fencing_token=?
 AND locked_until > CAST(unixepoch('subsec') * 1000 AS INTEGER)
 ON CONFLICT(job_id) DO UPDATE SET pages=excluded.pages,words=excluded.words
 WHERE document_index.pages < excluded.pages`, p.Pages, p.Words, j.ID, j.ActiveAttemptID, j.FencingToken)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err == nil && n != 1 {
		return jl.ErrFencingMismatch
	}
	return err
}

// Every attempt has its own throttle. A crash discards only uncommitted pages.
func (s *indexer) index(ctx context.Context, j *jl.Job) error {
	var pages []string
	if err := json.Unmarshal(j.Payload, &pages); err != nil || len(pages) == 0 {
		return jl.Permanent(errors.New("expected document pages"))
	}
	p, err := s.load(ctx, j.ID)
	if err != nil {
		return err
	}
	next := time.Now().Add(time.Second)
	for p.Pages < len(pages) {
		if err := ctx.Err(); err != nil {
			return err
		}
		p.Words += len(strings.Fields(pages[p.Pages]))
		p.Pages++
		if p.Pages == len(pages) || !time.Now().Before(next) {
			if err := s.save(ctx, j, p); err != nil {
				return err
			}
			next = time.Now().Add(time.Second)
		}
	}
	j.Result, err = json.Marshal(p)
	return err
}

func run(ctx context.Context) error {
	s, err := open(ctx, "documents.db")
	if err != nil {
		return err
	}
	defer s.db.Close()
	loom := jl.New(jl.WithBackend(s.db))
	if err := loom.RegisterJob(kind, s.index); err != nil {
		return err
	}
	out, err := loom.Enqueue(ctx, kind, []string{"The tide is low.", "We walk along the shore."})
	if err != nil {
		return err
	}
	if _, err := loom.RunOnce(ctx, "default", 1); err != nil {
		return err
	}
	job, err := s.db.GetJob(ctx, out.Job.ID)
	if err != nil {
		return err
	}
	if job.Status != jl.JobStatusCompleted {
		return fmt.Errorf("job status: %s", job.Status)
	}
	fmt.Println(string(job.Result))
	return nil
}

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}
