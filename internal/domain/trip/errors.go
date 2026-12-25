// Package trip defines trip lifecycle rules and domain errors.
package trip

import "errors"

var (
	// ErrInvalidRequest identifies invalid trip input.
	ErrInvalidRequest = errors.New("invalid trip request")
	// ErrTripNotFound indicates a missing trip.
	ErrTripNotFound = errors.New("trip not found")
	// ErrTripCompleted indicates an already completed trip.
	ErrTripCompleted = errors.New("trip already completed")
	// ErrDriverBusy indicates that the driver already has an active trip.
	ErrDriverBusy = errors.New("driver already has an active trip")
	// ErrInvalidPosition indicates invalid coordinate input.
	ErrInvalidPosition = errors.New("invalid position")
)
