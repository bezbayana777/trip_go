package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/bezbayana777/trip_go/internal/db"
)

type txKey struct{}

type TxManager struct {
	pool *pgxpool.Pool
}

func NewTxManager(pool *pgxpool.Pool) *TxManager {
	return &TxManager{pool: pool}
}

func (tm *TxManager) Do(ctx context.Context, fn func(ctx context.Context) error) error {
	if _, ok := TxFromContext(ctx); ok {
		return fn(ctx)
	}

	beginCtx, cancelBegin := db.WithQueryTimeout(ctx)
	tx, err := tm.pool.Begin(beginCtx)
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

func TxFromContext(ctx context.Context) (pgx.Tx, bool) {
	tx, ok := ctx.Value(txKey{}).(pgx.Tx)
	return tx, ok
}

func ContextWithTx(ctx context.Context, tx pgx.Tx) context.Context {
	return context.WithValue(ctx, txKey{}, tx)
}
