package storage

// Integration tests: these run against a real PostgreSQL because the things
// worth testing here (SQL correctness, jsonb behaviour, constraint checks,
// advisory locking) are exactly what a mock cannot reproduce.
//
// They are skipped unless FORGEFLOW_TEST_DATABASE_URL is set, e.g.
//
//	FORGEFLOW_TEST_DATABASE_URL=postgres://forgeflow:forgeflow@localhost:5432/forgeflow?sslmode=disable go test ./...
//
// Each test gets its own throwaway database, so tests never see each other's
// rows or your development data.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"forgeflow/internal/jobs"
	"forgeflow/migrations"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// newTestDB creates an empty database, returns a pool connected to it, and
// drops it when the test finishes.
func newTestDB(t testing.TB) *pgxpool.Pool {
	t.Helper()
	adminURL := os.Getenv("FORGEFLOW_TEST_DATABASE_URL")
	if adminURL == "" {
		t.Skip("FORGEFLOW_TEST_DATABASE_URL not set; skipping PostgreSQL integration test")
	}
	ctx := context.Background()

	admin, err := pgx.Connect(ctx, adminURL)
	if err != nil {
		t.Fatalf("connect admin: %v", err)
	}
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	name := "forgeflow_test_" + hex.EncodeToString(b)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}

	// Same server and credentials, different database.
	pcfg, err := pgxpool.ParseConfig(adminURL)
	if err != nil {
		t.Fatal(err)
	}
	pcfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() {
		pool.Close()
		_, _ = admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
		_ = admin.Close(ctx)
	})
	return pool
}

func migratedDB(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool := newTestDB(t)
	if err := Migrate(context.Background(), pool, migrations.FS, quiet); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return pool
}

func TestMigrateIsIdempotent(t *testing.T) {
	pool := migratedDB(t)
	ctx := context.Background()
	if err := Migrate(ctx, pool, migrations.FS, quiet); err != nil {
		t.Fatalf("second migrate: %v", err)
	}
	var n int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM schema_migrations").Scan(&n); err != nil {
		t.Fatal(err)
	}
	migs, err := loadMigrations(migrations.FS)
	if err != nil {
		t.Fatal(err)
	}
	if n != len(migs) {
		t.Errorf("schema_migrations rows = %d, want %d (one per migration file)", n, len(migs))
	}
}

// Several processes migrating at once must not collide. Without the advisory
// lock, two would race to CREATE TABLE jobs and one would fail with
// "relation already exists" (or a duplicate-key error on schema_migrations).
func TestMigrateConcurrently(t *testing.T) {
	pool := newTestDB(t)
	var wg sync.WaitGroup
	errs := make(chan error, 5)
	for range 5 {
		wg.Go(func() { errs <- Migrate(context.Background(), pool, migrations.FS, quiet) })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("concurrent migrate: %v", err)
		}
	}
}

func TestCreateAndGet(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	ctx := context.Background()

	j, err := jobs.New("email.send", json.RawMessage(`{"to":  "a@b.c", "n": 1}`), jobs.DefaultPriority)
	if err != nil {
		t.Fatal(err)
	}
	before := time.Now()
	created, err := store.Create(ctx, j)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if created.ID != j.ID || created.Type != "email.send" || created.Status != jobs.StatusPending {
		t.Errorf("created = %+v", created)
	}
	if created.CreatedAt.IsZero() || created.CreatedAt.Before(before.Add(-5*time.Second)) {
		t.Errorf("created_at not set by database: %v", created.CreatedAt)
	}

	got, err := store.Get(ctx, j.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	// jsonb normalises whitespace (and key order), so compare semantically.
	var want, have map[string]any
	_ = json.Unmarshal(j.Payload, &want)
	_ = json.Unmarshal(got.Payload, &have)
	if have["to"] != want["to"] || have["n"] != want["n"] {
		t.Errorf("payload = %s, want %s", got.Payload, j.Payload)
	}
}

func TestCreateDuplicateIDFails(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	j, _ := jobs.New("noop", nil, jobs.DefaultPriority)
	if _, err := store.Create(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Create(context.Background(), j); err == nil {
		t.Error("second insert with same id should violate the primary key")
	}
}

func TestGetMissing(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	_, err := store.Get(context.Background(), uuid.Must(uuid.NewV7()))
	if !errors.Is(err, jobs.ErrNotFound) {
		t.Errorf("err = %v, want ErrNotFound", err)
	}
}

// The CHECK constraint must reject unknown statuses even if a bug in Go code
// tried to write one: the database is the last line of defence.
func TestStatusConstraint(t *testing.T) {
	pool := migratedDB(t)
	_, err := pool.Exec(context.Background(),
		"INSERT INTO jobs (id, type, status) VALUES ($1, 'noop', 'exploded')", uuid.Must(uuid.NewV7()))
	if err == nil {
		t.Error("expected CHECK constraint violation")
	}
}

func TestListNewestFirstWithPagination(t *testing.T) {
	pool := migratedDB(t)
	store := NewJobStore(pool)
	ctx := context.Background()

	var ids []uuid.UUID
	for range 7 {
		j, _ := jobs.New("noop", nil, jobs.DefaultPriority)
		if _, err := store.Create(ctx, j); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, j.ID)
	}
	// Mark one job as running directly; Phase 2 has no API for that.
	if _, err := pool.Exec(ctx, "UPDATE jobs SET status='running', worker_id='w1', started_at=now(), attempt=1, lease_expires_at=now()+interval '1 minute' WHERE id=$1", ids[3]); err != nil {
		t.Fatal(err)
	}

	// Walk all pages of size 3: expect every id exactly once, newest first.
	var seen []uuid.UUID
	cursor := uuid.Nil
	for page := 0; ; page++ {
		list, err := store.List(ctx, jobs.ListFilter{Before: cursor, Limit: 3})
		if err != nil {
			t.Fatal(err)
		}
		if len(list) == 0 {
			break
		}
		for _, j := range list {
			seen = append(seen, j.ID)
		}
		cursor = list[len(list)-1].ID
		if page > 5 {
			t.Fatal("pagination did not terminate")
		}
	}
	if len(seen) != len(ids) {
		t.Fatalf("saw %d jobs, want %d", len(seen), len(ids))
	}
	for i := range seen {
		if seen[i] != ids[len(ids)-1-i] {
			t.Fatalf("position %d: got %s, want %s (newest first)", i, seen[i], ids[len(ids)-1-i])
		}
	}

	running, err := store.List(ctx, jobs.ListFilter{Status: jobs.StatusRunning, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(running) != 1 || running[0].ID != ids[3] {
		t.Errorf("status filter returned %v", running)
	}
}

func TestListRejectsBadLimit(t *testing.T) {
	store := NewJobStore(migratedDB(t))
	if _, err := store.List(context.Background(), jobs.ListFilter{Limit: 0}); err == nil {
		t.Error("expected error for limit 0")
	}
}
