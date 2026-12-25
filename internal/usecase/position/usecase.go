package position

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"

	domain "github.com/bezbayana777/trip_go/internal/domain/position"
)

// Usecase validates positions and coordinates their transactional persistence.
type Usecase struct {
	repo  Repository
	tx    TxManager
	queue Queue
	now   func() time.Time
	saved metric.Int64Counter
}

// New constructs position operations with persistence, a clock and the request queue.
func New(repo Repository, tx TxManager, queue Queue, now func() time.Time, saved ...metric.Int64Counter) *Usecase {
	if now == nil {
		now = time.Now
	}
	uc := &Usecase{repo: repo, tx: tx, queue: queue, now: now}
	if len(saved) > 0 {
		uc.saved = saved[0]
	}
	return uc
}

// Save validates and saves a position before invalidating pending requests.
func (u *Usecase) Save(ctx context.Context, tripID uuid.UUID, p domain.Position) (domain.Position, error) {
	if math.IsNaN(p.Coordinates.Latitude) || math.IsInf(p.Coordinates.Latitude, 0) || p.Coordinates.Latitude < -90 || p.Coordinates.Latitude > 90 {
		return domain.Position{}, fmt.Errorf("latitude: %w", domain.ErrInvalid)
	}
	if math.IsNaN(p.Coordinates.Longitude) || math.IsInf(p.Coordinates.Longitude, 0) || p.Coordinates.Longitude < -180 || p.Coordinates.Longitude > 180 {
		return domain.Position{}, fmt.Errorf("longitude: %w", domain.ErrInvalid)
	}
	if p.RecordedAt.IsZero() || p.RecordedAt.After(u.now().Add(time.Minute)) {
		return domain.Position{}, fmt.Errorf("recorded_at: %w", domain.ErrInvalid)
	}
	var saved domain.Position
	err := u.tx.Do(ctx, func(txctx context.Context) error { var e error; saved, e = u.repo.Save(txctx, tripID, p); return e })
	if err != nil {
		return domain.Position{}, fmt.Errorf("save position: %w", err)
	}
	u.queue.Cancel(tripID)
	if u.saved != nil {
		u.saved.Add(ctx, 1)
	}
	return saved, nil
}

// List loads the recorded route for a trip.
func (u *Usecase) List(ctx context.Context, tripID uuid.UUID) ([]domain.Position, error) {
	positions, err := u.repo.List(ctx, tripID)
	if err != nil {
		return nil, fmt.Errorf("get trip positions: %w", err)
	}
	return positions, nil
}
