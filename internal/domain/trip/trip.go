package trip

import (
	"time"

	"github.com/google/uuid"
)

// Status is the persisted trip lifecycle state.
type Status string

const (
	// StatusActive marks an ongoing trip; StatusCompleted marks a finished trip.
	StatusActive Status = "active"
	// StatusCompleted marks a finished trip.
	StatusCompleted Status = "completed"
)

// Coordinates contains latitude and longitude in degrees.
type Coordinates struct {
	Latitude  float64
	Longitude float64
}

// Trip contains the current state of a ride.
type Trip struct {
	ID         uuid.UUID
	UserID     uuid.UUID
	DriverID   uuid.UUID
	StartPoint Coordinates
	EndPoint   Coordinates
	Price      int64
	// Status is the trip lifecycle state.
	Status         Status
	StartedAt      time.Time
	FinishedAt     *time.Time
	LastPositionAt *time.Time
}

// Finish permits a single transition from active to completed.
func (t *Trip) Finish(at time.Time) error {
	if t.Status != StatusActive {
		return ErrTripCompleted
	}
	t.Status = StatusCompleted
	t.FinishedAt = &at
	return nil
}
