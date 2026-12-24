// Package position defines recorded route points and position errors.
package position

import (
	"time"

	"github.com/google/uuid"

	tripdomain "github.com/bezbayana777/trip_go/internal/domain/trip"
)

var (
	// ErrTripNotFound indicates that the requested trip does not exist.
	ErrTripNotFound = tripdomain.ErrTripNotFound
	// ErrTripCompleted rejects positions for a finished trip.
	ErrTripCompleted = tripdomain.ErrTripCompleted
	// ErrInvalid identifies invalid position input.
	ErrInvalid = tripdomain.ErrInvalidPosition
)

// Coordinates contains latitude and longitude in degrees.
type Coordinates struct {
	Latitude  float64
	Longitude float64
}

// Position represents a recorded point on a trip route.
type Position struct {
	ID          int64
	TripID      uuid.UUID
	Coordinates Coordinates
	RecordedAt  time.Time
}

// StaleTrip identifies a trip whose driver should be asked for a position.
type StaleTrip struct {
	ID       uuid.UUID
	DriverID uuid.UUID
}
