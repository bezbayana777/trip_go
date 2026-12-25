// Package trip persists trips and their status history.
package trip

import (
	"context"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/bezbayana777/trip_go/internal/db"
	domaintrip "github.com/bezbayana777/trip_go/internal/domain/trip"
	"github.com/bezbayana777/trip_go/internal/infra/postgres"
	"github.com/bezbayana777/trip_go/internal/model"
)

const statusColumn = "status"

// statement builds fixed, parameterized SQL with PostgreSQL placeholders.
func statement() sq.StatementBuilderType { return sq.StatementBuilder.PlaceholderFormat(sq.Dollar) }

const tripColumns = "id,user_id,driver_id,start_latitude,start_longitude,end_latitude,end_longitude,price,status,started_at,finished_at,last_position_at"

// DB provides the operations shared by a pool and a transaction.
type DB interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Repository stores trips using a pool or the transaction in context.
type Repository struct{ pool *pgxpool.Pool }

// New constructs the component with injected dependencies.
func New(pool *pgxpool.Pool) *Repository { return &Repository{pool: pool} }

// SetLastPositionAt updates the last recorded position timestamp.
func (r *Repository) SetLastPositionAt(ctx context.Context, id uuid.UUID, at *time.Time) error {
	ctx, cancel := db.WithQueryTimeout(ctx)
	defer cancel()
	_, err := r.getDB(ctx).Exec(ctx, `UPDATE trips SET last_position_at=$2 WHERE id=$1`, id, at)
	if err != nil {
		return fmt.Errorf("update trip last position time: %w", err)
	}
	return nil
}

func (r *Repository) getDB(ctx context.Context) DB {
	if tx, ok := postgres.TxFromContext(ctx); ok {
		return tx
	}
	return r.pool
}

// CreateTrip persists a trip and its initial status history.
func (r *Repository) CreateTrip(ctx context.Context, arg model.CreateTripParams) error {
	ctx, cancel := db.WithQueryTimeout(ctx)
	defer cancel()
	query, args, err := statement().Insert("trips").Columns("id", "user_id", "driver_id", "start_latitude", "start_longitude", "end_latitude", "end_longitude", "price", statusColumn, "started_at").Values(arg.ID, arg.UserID, arg.DriverID, arg.StartPoint.Latitude, arg.StartPoint.Longitude, arg.EndPoint.Latitude, arg.EndPoint.Longitude, arg.Price, arg.Status, arg.StartedAt).ToSql()
	if err != nil {
		return fmt.Errorf("build create trip: %w", err)
	}
	_, err = r.getDB(ctx).Exec(ctx, query, args...)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "trips_driver_active_idx" {
			return domaintrip.ErrDriverBusy
		}
		return fmt.Errorf("failed to create trip: %w", err)
	}
	query, args, err = statement().Insert("trip_status_history").Columns("trip_id", "from_status", "to_status").Values(arg.ID, nil, arg.Status).ToSql()
	if err != nil {
		return fmt.Errorf("build trip history: %w", err)
	}
	if _, err = r.getDB(ctx).Exec(ctx, query, args...); err != nil {
		return fmt.Errorf("failed to create trip status history: %w", err)
	}
	return nil
}

// GetTrip loads a trip by its identifier.
func (r *Repository) GetTrip(ctx context.Context, id uuid.UUID) (*domaintrip.Trip, error) {
	ctx, cancel := db.WithQueryTimeout(ctx)
	defer cancel()
	var t domaintrip.Trip
	query, args, err := statement().Select(tripColumns).From("trips").Where(sq.Eq{"id": id}).ToSql()
	if err != nil {
		return nil, fmt.Errorf("build get trip: %w", err)
	}
	err = r.getDB(ctx).QueryRow(ctx, query, args...).Scan(&t.ID, &t.UserID, &t.DriverID, &t.StartPoint.Latitude, &t.StartPoint.Longitude, &t.EndPoint.Latitude, &t.EndPoint.Longitude, &t.Price, &t.Status, &t.StartedAt, &t.FinishedAt, &t.LastPositionAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domaintrip.ErrTripNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get trip: %w", err)
	}
	return &t, nil
}

// GetTripForUpdate locks one trip until the surrounding transaction completes.
func (r *Repository) GetTripForUpdate(ctx context.Context, id uuid.UUID) (*domaintrip.Trip, error) {
	ctx, cancel := db.WithQueryTimeout(ctx)
	defer cancel()
	var t domaintrip.Trip
	query, args, err := statement().Select(tripColumns).From("trips").Where(sq.Eq{"id": id}).Suffix("FOR UPDATE").ToSql()
	if err != nil {
		return nil, fmt.Errorf("build get trip: %w", err)
	}
	err = r.getDB(ctx).QueryRow(ctx, query, args...).Scan(&t.ID, &t.UserID, &t.DriverID, &t.StartPoint.Latitude, &t.StartPoint.Longitude, &t.EndPoint.Latitude, &t.EndPoint.Longitude, &t.Price, &t.Status, &t.StartedAt, &t.FinishedAt, &t.LastPositionAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domaintrip.ErrTripNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to load trip for finish: %w", err)
	}
	if t.Status == domaintrip.StatusCompleted {
		return nil, domaintrip.ErrTripCompleted
	}
	return &t, nil
}

// SaveFinishedTrip persists a completed trip and the status transition.
func (r *Repository) SaveFinishedTrip(ctx context.Context, t *domaintrip.Trip) error {
	ctx, cancel := db.WithQueryTimeout(ctx)
	defer cancel()
	if t.Status != domaintrip.StatusCompleted || t.FinishedAt == nil {
		return fmt.Errorf("invalid completed trip state")
	}
	query, args, err := statement().Update("trips").Set(statusColumn, string(domaintrip.StatusCompleted)).Set("finished_at", *t.FinishedAt).Set("updated_at", *t.FinishedAt).Where(sq.Eq{"id": t.ID, statusColumn: string(domaintrip.StatusActive)}).ToSql()
	if err != nil {
		return fmt.Errorf("build finish trip: %w", err)
	}
	result, err := r.getDB(ctx).Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("failed to finish trip: %w", err)
	}
	if result.RowsAffected() != 1 {
		return domaintrip.ErrTripCompleted
	}
	query, args, err = statement().Insert("trip_status_history").Columns("trip_id", "from_status", "to_status").Values(t.ID, string(domaintrip.StatusActive), string(domaintrip.StatusCompleted)).ToSql()
	if err != nil {
		return fmt.Errorf("build finished trip history: %w", err)
	}
	if _, err = r.getDB(ctx).Exec(ctx, query, args...); err != nil {
		return fmt.Errorf("failed to create trip status history: %w", err)
	}
	return nil
}

// GetActiveDriverTrip finds the active trip assigned to a driver.
func (r *Repository) GetActiveDriverTrip(ctx context.Context, driverID uuid.UUID) (*domaintrip.Trip, error) {
	ctx, cancel := db.WithQueryTimeout(ctx)
	defer cancel()
	var t domaintrip.Trip
	query, args, err := statement().Select(tripColumns).From("trips").Where(sq.Eq{"driver_id": driverID, statusColumn: string(domaintrip.StatusActive)}).Limit(1).ToSql()
	if err != nil {
		return nil, fmt.Errorf("build active trip: %w", err)
	}
	err = r.getDB(ctx).QueryRow(ctx, query, args...).Scan(&t.ID, &t.UserID, &t.DriverID, &t.StartPoint.Latitude, &t.StartPoint.Longitude, &t.EndPoint.Latitude, &t.EndPoint.Longitude, &t.Price, &t.Status, &t.StartedAt, &t.FinishedAt, &t.LastPositionAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domaintrip.ErrTripNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("failed to get active trip: %w", err)
	}
	return &t, nil
}

// CountActiveTrips counts trips whose current status is active.
func (r *Repository) CountActiveTrips(ctx context.Context) (int64, error) {
	ctx, cancel := db.WithQueryTimeout(ctx)
	defer cancel()
	var count int64
	query, args, err := statement().Select("count(*)").From("trips").Where(sq.Eq{statusColumn: string(domaintrip.StatusActive)}).ToSql()
	if err != nil {
		return 0, fmt.Errorf("build count active trips: %w", err)
	}
	if err := r.getDB(ctx).QueryRow(ctx, query, args...).Scan(&count); err != nil {
		return 0, fmt.Errorf("failed to count active trips: %w", err)
	}
	return count, nil
}
