package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/bezbayana777/trip_go/internal/db"
)

type txKey struct{}

// TxManager runs repository operations in a shared transaction.
type TxManager struct {
	pool *pgxpool.Pool
}

// NewTxManager constructs the context-bound transaction manager.
func NewTxManager(pool *pgxpool.Pool) *TxManager {
	return &TxManager{pool: pool}
}

// Do commits successful work and rolls back errors or panics, reusing nested transactions.
func (tm *TxManager) Do(ctx context.Context, fn func(ctx context.Context) error) error {
	if _, ok := TxFromContext(ctx); ok {
		return fn(ctx)
	}

	beginCtx, cancelBegin := db.WithQueryTimeout(ctx)
	tx, err := tm.pool.BeginTx(beginCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	cancelBegin()
	if err != nil {
		return fmt.Errorf("failed to begin transaction: %w", err)
	}

	rollback := func() error {
		rollbackCtx, cancelRollback := db.WithQueryTimeout(context.WithoutCancel(ctx))
		defer cancelRollback()
		return tx.Rollback(rollbackCtx)
	}
	defer func() {
		if recovered := recover(); recovered != nil {
			_ = rollback()
			panic(recovered)
		}
	}()

	ctxWithTx := ContextWithTx(ctx, tx)

	if err := fn(ctxWithTx); err != nil {
		if rollbackErr := rollback(); rollbackErr != nil {
			return fmt.Errorf("transaction failed: %w; rollback failed: %v", err, rollbackErr)
		}
		return err
	}

	commitCtx, cancelCommit := db.WithQueryTimeout(ctx)
	defer cancelCommit()
	if err := tx.Commit(commitCtx); err != nil {
		if rollbackErr := rollback(); rollbackErr != nil {
			return fmt.Errorf("failed to commit transaction: %w; rollback failed: %v", err, rollbackErr)
		}
		return fmt.Errorf("failed to commit transaction: %w", err)
	}

	return nil
}

// TxFromContext retrieves the transaction associated with a request.
func TxFromContext(ctx context.Context) (pgx.Tx, bool) {
	tx, ok := ctx.Value(txKey{}).(pgx.Tx)
	return tx, ok
}

// ContextWithTx attaches a transaction to the callback context.
func ContextWithTx(ctx context.Context, tx pgx.Tx) context.Context {
	return context.WithValue(ctx, txKey{}, tx)
}
