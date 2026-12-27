package main

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// fakePaymentProvider stands in for an external API (Stripe, Adyen, ...)
// that accepts an idempotency key, for the "charge" demo handler. It lives
// in its own table, outside ForgeFlow's schema, because it plays a system
// ForgeFlow does not control: a repeat with a known key returns the
// original charge instead of charging again, exactly as such APIs do.
type fakePaymentProvider struct{ pool *pgxpool.Pool }

func newFakePaymentProvider(ctx context.Context, pool *pgxpool.Pool) (*fakePaymentProvider, error) {
	// IF NOT EXISTS is check-then-create, not atomic: two workers starting
	// together can both pass the check, and one fails with "type already
	// exists" (it did, in this phase's end-to-end run). Serialize with a
	// transaction-scoped advisory lock, as the migration runner does.
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("demo payment provider: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after Commit
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext('forgeflow.demo_charges'))"); err != nil {
		return nil, fmt.Errorf("demo payment provider: %w", err)
	}
	_, err = tx.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS demo_charges (
			id              text        PRIMARY KEY,
			idempotency_key text        NOT NULL UNIQUE,
			job_id          uuid        NOT NULL,
			amount          integer     NOT NULL,
			created_at      timestamptz NOT NULL DEFAULT now()
		)`)
	if err == nil {
		err = tx.Commit(ctx)
	}
	if err != nil {
		return nil, fmt.Errorf("demo payment provider: %w", err)
	}
	return &fakePaymentProvider{pool: pool}, nil
}

// Charge charges amount once per key and returns the charge id.
func (p *fakePaymentProvider) Charge(ctx context.Context, key string, jobID uuid.UUID, amount int) (string, error) {
	var id string
	err := p.pool.QueryRow(ctx, `
		INSERT INTO demo_charges (id, idempotency_key, job_id, amount) VALUES ($1, $2, $3, $4)
		ON CONFLICT (idempotency_key) DO UPDATE SET idempotency_key = demo_charges.idempotency_key
		RETURNING id`, "ch_"+uuid.NewString()[:8], key, jobID, amount).Scan(&id)
	if err != nil {
		return "", fmt.Errorf("payment provider: %w", err)
	}
	return id, nil
}
