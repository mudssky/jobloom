package sqlite

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/sqlstore"
)

func writerFixture(t *testing.T, path, prefix string) *Backend {
	t.Helper()
	b, err := Open(t.Context(), Config{
		DSN: path, AutoMigrate: true, Naming: jl.DatabaseNamingConfig{TablePrefix: prefix},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func TestWriterIsolationAndCancellation(t *testing.T) {
	file := filepath.Join(t.TempDir(), "jobs.db")
	a := writerFixture(t, file, "a_")
	b := writerFixture(t, "file:"+file+"?mode=rw", "b_")
	other := writerFixture(t, filepath.Join(t.TempDir(), "jobs.db"), "a_")
	key, err := writerKey(t.Context(), a.DB(), "", false)
	if err != nil {
		t.Fatal(err)
	}
	release, err := acquireFile(t.Context(), key, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if release != nil {
			release()
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	req := jl.EnqueueRequest{JobType: "test"}
	if _, err = other.Enqueue(ctx, req); err != nil {
		t.Fatalf("unrelated writer blocked: %v", err)
	}
	if _, err = b.ListJobs(ctx, jl.JobFilter{}); err != nil {
		t.Fatalf("read blocked: %v", err)
	}
	short, cancelShort := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancelShort()
	if _, err = b.Enqueue(short, req); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("same file must wait regardless of pool, DSN or namespace: %v", err)
	}
	if b.DB().Stats().InUse != 0 {
		t.Fatal("cancelled waiter leaked a pooled connection")
	}
	if unlock, err := acquireFile(ctx, key, time.Millisecond); !errors.Is(err, sqlstore.ErrBusy) {
		if unlock != nil {
			unlock()
		}
		t.Fatalf("cancelled waiter released another owner's slot: %v", err)
	}
	release()
	release = nil
	if _, err = b.Enqueue(ctx, req); err != nil {
		t.Fatalf("cancelled waiter leaked the local slot: %v", err)
	}
	writers.Lock()
	_, leaked := writers.files[key]
	writers.Unlock()
	if leaked {
		t.Fatal("idle filename retained in writer registry")
	}
}

func TestPoolWaitDoesNotBlockFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "jobs.db")
	a := writerFixture(t, file, "a_")
	b := writerFixture(t, file, "a_")
	a.DB().SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	held, err := a.DB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	req := jl.EnqueueRequest{JobType: "test"}
	done := make(chan error, 1)
	go func() {
		_, err := a.Enqueue(ctx, req)
		done <- err
	}()
	for a.DB().Stats().WaitCount == 0 {
		select {
		case <-ctx.Done():
			t.Fatal("writer never waited for the exhausted pool")
		case <-time.After(time.Millisecond):
		}
	}
	if _, err = b.Enqueue(ctx, req); err != nil {
		t.Fatalf("an exhausted pool blocked a different pool: %v", err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancelled connection request: %v", err)
	}
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = a.Enqueue(t.Context(), req); err != nil {
		t.Fatalf("writer did not recover after pool cancellation: %v", err)
	}
}
