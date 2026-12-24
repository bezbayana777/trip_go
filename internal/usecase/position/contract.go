// Package position validates and persists trip route coordinates.
package position

import (
	"context"
	"time"

	"github.com/google/uuid"

	domain "github.com/bezbayana777/trip_go/internal/domain/position"
)

// Repository provides persistence operations required by position usecases.
type Repository interface {
	Save(context.Context, uuid.UUID, domain.Position) (domain.Position, error)
	List(context.Context, uuid.UUID) ([]domain.Position, error)
}

// TxManager runs position updates inside a transaction.
type TxManager interface {
	Do(context.Context, func(context.Context) error) error
}
type (
	// Queue invalidates pending position requests after a new coordinate arrives.
	Queue interface{ Cancel(uuid.UUID) }
	// Clock supplies the current time for position validation.
	Clock interface{ Now() time.Time }
)
