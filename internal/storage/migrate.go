package storage

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// migrationLockKey is an arbitrary constant that identifies "the ForgeFlow
// migration lock" in pg_advisory_lock. Any process using the same key waits
// for whoever holds it.
const migrationLockKey int64 = 0x466f726765466c6f // "ForgeFlo" in ASCII

type migration struct {
	version int64
	name    string
	sql     string
	// noTx: the file starts with noTransactionMarker. Needed for statements
	// PostgreSQL refuses inside a transaction, chiefly CREATE INDEX
	// CONCURRENTLY, which builds an index without blocking writes.
	noTx bool
}

// noTransactionMarker, as a migration's first line, runs it outside a
// transaction (Phase 12). Such a file must hold exactly one statement
// (PostgreSQL runs a multi-statement string as one implicit transaction)
// and must be safe to re-run, e.g. CREATE INDEX CONCURRENTLY IF NOT EXISTS:
// without the surrounding transaction, a crash between the statement and
// its schema_migrations row would run it again on the next start.
const noTransactionMarker = "-- forgeflow:no-transaction"

// Migrate applies every migration in fsys that has not been applied yet.
// Files must be named NNNN_description.sql; they run in version order, each
// in its own transaction together with its schema_migrations bookkeeping row,
// so a failed migration leaves no partial schema and is retried next run.
//
// Safe to run concurrently from several processes: a session-level advisory
// lock serialises them.
func Migrate(ctx context.Context, pool *pgxpool.Pool, fsys fs.FS, log *slog.Logger) error {
	migs, err := loadMigrations(fsys)
	if err != nil {
		return err
	}

	// Advisory locks belong to a database session (connection), so the lock,
	// the work and the unlock must all use this one connection rather than
	// whatever connection the pool hands out next.
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire connection: %w", err)
	}
	defer conn.Release()

	if err := lockMigrations(ctx, conn, log); err != nil {
		return err
	}
	defer func() {
		// Use a fresh context: ctx may already be cancelled, and we still
		// want to release the lock. (Closing the connection would also
		// release it, as Postgres drops advisory locks when a session ends.)
		_, _ = conn.Exec(context.WithoutCancel(ctx), "SELECT pg_advisory_unlock($1)", migrationLockKey)
	}()

	if _, err := conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    bigint      PRIMARY KEY,
			name       text        NOT NULL,
			applied_at timestamptz NOT NULL DEFAULT now()
		)`); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}

	applied := map[int64]bool{}
	rows, err := conn.Query(ctx, "SELECT version FROM schema_migrations")
	if err != nil {
		return fmt.Errorf("read schema_migrations: %w", err)
	}
	versions, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return fmt.Errorf("read schema_migrations: %w", err)
	}
	for _, v := range versions {
		applied[v] = true
	}

	pending := 0
	for _, m := range migs {
		if applied[m.version] {
			continue
		}
		pending++
		var err error
		if m.noTx {
			if _, err = conn.Exec(ctx, m.sql); err == nil {
				_, err = conn.Exec(ctx, "INSERT INTO schema_migrations (version, name) VALUES ($1, $2)", m.version, m.name)
			}
		} else {
			err = pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, m.sql); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, "INSERT INTO schema_migrations (version, name) VALUES ($1, $2)", m.version, m.name)
				return err
			})
		}
		if err != nil {
			return fmt.Errorf("migration %s: %w", m.name, err)
		}
		log.Info("applied migration", "migration", m.name)
	}
	log.Info("database schema up to date", "applied_now", pending, "total", len(migs))
	return nil
}

func loadMigrations(fsys fs.FS) ([]migration, error) {
	names, err := fs.Glob(fsys, "*.sql")
	if err != nil {
		return nil, err
	}
	seen := map[int64]string{}
	migs := make([]migration, 0, len(names))
	for _, name := range names {
		prefix, _, ok := strings.Cut(path.Base(name), "_")
		version, err := strconv.ParseInt(prefix, 10, 64)
		if !ok || err != nil || version <= 0 {
			return nil, fmt.Errorf("migration %q: name must look like 0001_description.sql", name)
		}
		if prev, dup := seen[version]; dup {
			return nil, fmt.Errorf("migrations %q and %q share version %d", prev, name, version)
		}
		seen[version] = name

		body, err := fs.ReadFile(fsys, name)
		if err != nil {
			return nil, err
		}
		m := migration{version: version, name: name, sql: string(body),
			noTx: strings.HasPrefix(string(body), noTransactionMarker)}
		if m.noTx && statementCount(m.sql) != 1 {
			return nil, fmt.Errorf("migration %q: a %s migration must contain exactly one statement", name, noTransactionMarker)
		}
		migs = append(migs, m)
	}
	sort.Slice(migs, func(i, j int) bool { return migs[i].version < migs[j].version })
	return migs, nil
}

// lockMigrations takes the session-level migration lock, polling with
// pg_try_advisory_lock instead of waiting in pg_advisory_lock.
//
// Why not just wait: CREATE INDEX CONCURRENTLY waits until every
// transaction older than it has finished. A second migrator blocked inside
// pg_advisory_lock is such a transaction, and it waits for the lock the
// first migrator holds while building the index: a deadlock, which
// PostgreSQL detects and aborts (TestMigrateConcurrently caught it). Between
// two try_lock calls the waiting session has no open transaction, so the
// index build can proceed.
func lockMigrations(ctx context.Context, conn *pgxpool.Conn, log *slog.Logger) error {
	for attempt := 0; ; attempt++ {
		var got bool
		if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", migrationLockKey).Scan(&got); err != nil {
			return fmt.Errorf("acquire migration lock: %w", err)
		}
		if got {
			return nil
		}
		if attempt == 0 {
			log.Info("another process is migrating; waiting for it")
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("acquire migration lock: %w", ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// statementCount counts the SQL statements in a migration: semicolons and
// any trailing text, outside -- comments. Rough (a ';' inside a string
// literal counts too), which is enough for the one-statement check: it errs
// towards refusing, never towards accepting two statements.
func statementCount(sql string) int {
	n, pending := 0, false
	for _, line := range strings.Split(sql, "\n") {
		if i := strings.Index(line, "--"); i >= 0 {
			line = line[:i]
		}
		for _, part := range strings.SplitAfter(line, ";") {
			if strings.HasSuffix(part, ";") {
				n++
				pending = false
			} else if strings.TrimSpace(part) != "" {
				pending = true
			}
		}
	}
	if pending {
		n++
	}
	return n
}
