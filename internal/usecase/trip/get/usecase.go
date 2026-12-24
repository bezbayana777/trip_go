package get

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
)

type (
	// Usecase implements the application operation.
	Usecase struct {
		repo tripRepository
	}
)

// New constructs the component with injected dependencies.
func New(repo tripRepository) *Usecase {
	return &Usecase{repo: repo}
}

// Execute runs the application operation.
func (uc *Usecase) Execute(ctx context.Context, tripID uuid.UUID) (*trip.Trip, error) {
	t, err := uc.repo.GetTrip(ctx, tripID)
	if err != nil {
		return nil, fmt.Errorf("failed to get trip: %w", err)
	}
	return t, nil
}
