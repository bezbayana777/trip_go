// Package commands stores the inbox in the transaction owned by the command usecase.
package commands

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/bezbayana777/trip_go/internal/db"
	"github.com/bezbayana777/trip_go/internal/infra/postgres"
)

// Repository stores processed command identifiers in the current transaction.
type Repository struct{}

// New constructs the transactional command inbox repository.
func New() *Repository { return &Repository{} }

// Exists serializes concurrent deliveries of the same command across processes.
// The lock lasts until commit/rollback. Hash collisions only serialize unrelated commands.
func (r *Repository) Exists(ctx context.Context, commandID uuid.UUID) (bool, error) {
	tx, ok := postgres.TxFromContext(ctx)
	if !ok {
		return false, fmt.Errorf("command lookup requires a transaction")
	}
	ctx, cancel := db.WithQueryTimeout(ctx)
	defer cancel()
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", commandID.String()); err != nil {
		return false, fmt.Errorf("lock command: %w", err)
	}
	var exists bool
	if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM processed_commands WHERE command_id=$1)", commandID).Scan(&exists); err != nil {
		return false, fmt.Errorf("lookup command: %w", err)
	}
	return exists, nil
}

// Insert is called after creation, before the outer transaction commits.
func (r *Repository) Insert(ctx context.Context, commandID, tripID uuid.UUID) error {
	tx, ok := postgres.TxFromContext(ctx)
	if !ok {
		return fmt.Errorf("command insert requires a transaction")
	}
	ctx, cancel := db.WithQueryTimeout(ctx)
	defer cancel()
	if _, err := tx.Exec(ctx, "INSERT INTO processed_commands(command_id,trip_id) VALUES ($1,$2)", commandID, tripID); err != nil {
		return fmt.Errorf("insert processed command: %w", err)
	}
	return nil
}
