package positions

import (
	"context"

	"github.com/google/uuid"

	domain "github.com/bezbayana777/trip_go/internal/domain/position"
	"github.com/bezbayana777/trip_go/internal/domain/trip"
)

//go:generate go tool mockgen -source=notify.go -destination=mocks_test.go -package=positions
type PositionUsecase interface {
	Save(context.Context, uuid.UUID, domain.Position) (domain.Position, error)
	List(context.Context, uuid.UUID) ([]domain.Position, error)
}
type FinishUsecase interface {
	Execute(context.Context, uuid.UUID) (*trip.Trip, error)
}
type PositionNotifier struct {
	Next PositionUsecase
	Hub  *Hub
}

func (n *PositionNotifier) Save(ctx context.Context, id uuid.UUID, p domain.Position) (domain.Position, error) {
	saved, err := n.Next.Save(ctx, id, p)
	if err == nil {
		n.Hub.Publish(saved)
	}
	return saved, err
}

func (n *PositionNotifier) List(ctx context.Context, id uuid.UUID) ([]domain.Position, error) {
	return n.Next.List(ctx, id)
}

type FinishNotifier struct {
	Next FinishUsecase
	Hub  *Hub
}

func (n *FinishNotifier) Execute(ctx context.Context, id uuid.UUID) (*trip.Trip, error) {
	t, err := n.Next.Execute(ctx, id)
	if err == nil {
		n.Hub.Complete(id)
	}
	return t, err
}
