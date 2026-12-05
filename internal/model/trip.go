package model

import (
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
)

type CoordinatesDTO struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
}

type CreateTripDTO struct {
	UserID     uuid.UUID      `json:"user_id"`
	DriverID   uuid.UUID      `json:"driver_id"`
	StartPoint CoordinatesDTO `json:"start_point"`
	EndPoint   CoordinatesDTO `json:"end_point"`
	Price      int64          `json:"price"`
}

func (d CreateTripDTO) Validate() error {
	if d.UserID == uuid.Nil || d.DriverID == uuid.Nil || d.Price < 0 {
		return trip.ErrInvalidRequest
	}
	for _, p := range []CoordinatesDTO{d.StartPoint, d.EndPoint} {
		if math.IsNaN(p.Latitude) || math.IsInf(p.Latitude, 0) || p.Latitude < -90 || p.Latitude > 90 || math.IsNaN(p.Longitude) || math.IsInf(p.Longitude, 0) || p.Longitude < -180 || p.Longitude > 180 {
			return fmt.Errorf("coordinates: %w", trip.ErrInvalidRequest)
		}
	}
	return nil
}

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
