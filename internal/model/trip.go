// Package model defines validated application input and persistence parameters.
package model

import (
	"math"
	"time"

	"github.com/google/uuid"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
)

// CoordinatesDTO contains coordinate input in degrees.
type CoordinatesDTO struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

// CreateTripDTO contains creation input shared by the transports.
type CreateTripDTO struct {
	UserID     uuid.UUID      `json:"user_id"`
	DriverID   uuid.UUID      `json:"driver_id"`
	StartPoint CoordinatesDTO `json:"start_point"`
	EndPoint   CoordinatesDTO `json:"end_point"`
	Price      int64          `json:"price"`
}

// Validate checks creation input and returns a field-specific error.
func (d CreateTripDTO) Validate() error {
	if d.UserID == uuid.Nil {
		return &trip.ValidationError{Field: "user_id", Reason: "must be a non-empty UUID"}
	}
	if d.DriverID == uuid.Nil {
		return &trip.ValidationError{Field: "driver_id", Reason: "must be a non-empty UUID"}
	}
	if d.Price < 0 {
		return &trip.ValidationError{Field: "price", Reason: "must be non-negative"}
	}
	for _, point := range []struct {
		name string
		p    CoordinatesDTO
	}{{"start_point", d.StartPoint}, {"end_point", d.EndPoint}} {
		if math.IsNaN(point.p.Latitude) || math.IsInf(point.p.Latitude, 0) || point.p.Latitude < -90 || point.p.Latitude > 90 {
			return &trip.ValidationError{Field: point.name + ".latitude", Reason: "must be between -90 and 90"}
		}
		if math.IsNaN(point.p.Longitude) || math.IsInf(point.p.Longitude, 0) || point.p.Longitude < -180 || point.p.Longitude > 180 {
			return &trip.ValidationError{Field: point.name + ".longitude", Reason: "must be between -180 and 180"}
		}
	}
	return nil
}

// CreateTripParams contains validated input and service-generated trip fields.
type CreateTripParams struct {
	ID         uuid.UUID
	UserID     uuid.UUID
	DriverID   uuid.UUID
	StartPoint CoordinatesDTO
	EndPoint   CoordinatesDTO
	Price      int64
	Status     string
	StartedAt  time.Time
}
