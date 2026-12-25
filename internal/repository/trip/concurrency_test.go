//go:build integration

package trip_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	"github.com/bezbayana777/trip_go/internal/infra/postgres"
	"github.com/bezbayana777/trip_go/internal/model"
	repoTrip "github.com/bezbayana777/trip_go/internal/repository/trip"
)

func newTripParams(driver uuid.UUID) model.CreateTripParams {
	return model.CreateTripParams{
		ID: uuid.New(), UserID: uuid.New(), DriverID: driver,
		Status: string(trip.StatusActive), StartedAt: time.Now().UTC(), Price: 100,
	}
}

func runConcurrent(ctx context.Context, operation func(context.Context) error) []error {
	start := make(chan struct{})
	results := make(chan error, 2)
	for range 2 {
		go func() { <-start; results <- operation(ctx) }()
	}
	close(start)
	return []error{<-results, <-results}
}

func requireOneConflict(t *testing.T, results []error, want error) {
	t.Helper()
	var successes, conflicts int
	for _, err := range results {
		switch {
		case err == nil:
			successes++
		case errors.Is(err, want):
			conflicts++
		default:
			t.Fatalf("unexpected concurrent result: %v", err)
		}
	}
	require.Equal(t, 1, successes)
	require.Equal(t, 1, conflicts)
}

func TestConcurrentCreationHasOneTripAndOneHistory(t *testing.T) {
	pool := setupTestDB(t)
	t.Cleanup(pool.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	driver := uuid.New()
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, err := pool.Exec(cleanupCtx, "DELETE FROM trips WHERE driver_id=$1", driver)
		require.NoError(t, err)
	})
	repo, tx := repoTrip.New(pool), postgres.NewTxManager(pool)
	results := runConcurrent(ctx, func(ctx context.Context) error {
		return tx.Do(ctx, func(ctx context.Context) error { return repo.CreateTrip(ctx, newTripParams(driver)) })
	})
	requireOneConflict(t, results, trip.ErrDriverBusy)
	var trips, history int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id=$1", driver).Scan(&trips))
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM trip_status_history h JOIN trips t ON t.id=h.trip_id WHERE t.driver_id=$1", driver).Scan(&history))
	require.Equal(t, 1, trips)
	require.Equal(t, 1, history)
}

func TestConcurrentFinishHasOneTransition(t *testing.T) {
	pool := setupTestDB(t)
	t.Cleanup(pool.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	repo, tx := repoTrip.New(pool), postgres.NewTxManager(pool)
	params := newTripParams(uuid.New())
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, err := pool.Exec(cleanupCtx, "DELETE FROM trips WHERE id=$1", params.ID)
		require.NoError(t, err)
	})
	require.NoError(t, tx.Do(ctx, func(ctx context.Context) error { return repo.CreateTrip(ctx, params) }))
	results := runConcurrent(ctx, func(ctx context.Context) error {
		return tx.Do(ctx, func(ctx context.Context) error {
			current, err := repo.GetTripForUpdate(ctx, params.ID)
			if err != nil {
				return err
			}
			if err = current.Finish(time.Now().UTC()); err != nil {
				return err
			}
			return repo.SaveFinishedTrip(ctx, current)
		})
	})
	requireOneConflict(t, results, trip.ErrTripCompleted)
	var history int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM trip_status_history WHERE trip_id=$1 AND to_status='completed'", params.ID).Scan(&history))
	require.Equal(t, 1, history)
}

func TestTransactionNestingIsolationAndPanicRollback(t *testing.T) {
	base := setupTestDB(t)
	t.Cleanup(base.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	config := base.Config()
	config.ConnConfig.RuntimeParams["default_transaction_isolation"] = "serializable"
	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	tx := postgres.NewTxManager(pool)
	repo := repoTrip.New(pool)
	params := newTripParams(uuid.New())
	require.NoError(t, tx.Do(ctx, func(ctx context.Context) error {
		outer, ok := postgres.TxFromContext(ctx)
		require.True(t, ok)
		var isolation string
		require.NoError(t, outer.QueryRow(ctx, "SHOW transaction_isolation").Scan(&isolation))
		require.Equal(t, "read committed", isolation)
		return tx.Do(ctx, func(nested context.Context) error {
			inner, ok := postgres.TxFromContext(nested)
			require.True(t, ok)
			require.Same(t, outer, inner)
			return nil
		})
	}))
	require.PanicsWithValue(t, "rollback me", func() {
		_ = tx.Do(ctx, func(ctx context.Context) error {
			require.NoError(t, repo.CreateTrip(ctx, params))
			panic("rollback me")
		})
	})
	_, err = repo.GetTrip(ctx, params.ID)
	require.ErrorIs(t, err, trip.ErrTripNotFound)
	var history int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM trip_status_history WHERE trip_id=$1", params.ID).Scan(&history))
	require.Zero(t, history)
}
