package positions

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/bezbayana777/trip_go/internal/domain/position"
	"github.com/bezbayana777/trip_go/internal/domain/trip"
)

// PositionUsecase provides the position operations wrapped by the notifier.
//
//go:generate go tool mockgen -source=notify.go -destination=mocks_test.go -package=positions
type PositionUsecase interface {
	Save(context.Context, uuid.UUID, domain.Position) (domain.Position, error)
	List(context.Context, uuid.UUID) ([]domain.Position, error)
}

// FinishUsecase provides trip completion for the subscription notifier.
type FinishUsecase interface {
	Execute(context.Context, uuid.UUID) (*trip.Trip, error)
}

// PositionNotifier publishes positions to the hub after successful persistence.
type PositionNotifier struct {
	Next PositionUsecase
	Hub  *Hub
}

// Save saves a position before notifying local subscribers.
func (n *PositionNotifier) Save(ctx context.Context, id uuid.UUID, p domain.Position) (domain.Position, error) {
	saved, err := n.Next.Save(ctx, id, p)
	if err == nil {
		n.Hub.Publish(saved)
	}
	return saved, err
}

// List delegates route lookup to the wrapped usecase.
func (n *PositionNotifier) List(ctx context.Context, id uuid.UUID) ([]domain.Position, error) {
	return n.Next.List(ctx, id)
}

// FinishNotifier closes trip subscriptions after successful completion.
type FinishNotifier struct {
	Next FinishUsecase
	Hub  *Hub
}

// Execute completes a trip and closes its subscriptions after commit.
func (n *FinishNotifier) Execute(ctx context.Context, id uuid.UUID) (*trip.Trip, error) {
	t, err := n.Next.Execute(ctx, id)
	if err == nil {
		n.Hub.Complete(id)
	}
	return t, err
}
