// Package transport converts domain models to HTTP contract types.
package transport

import (
	"github.com/bezbayana777/trip_go/internal/domain/trip"
	api "github.com/bezbayana777/trip_go/internal/generated"
)

// Trip converts a domain trip to its HTTP representation.
func Trip(t *trip.Trip) api.Trip {
	result := api.Trip{
		Id: t.ID, UserId: t.UserID, DriverId: t.DriverID,
		StartPoint: api.Coordinates{Latitude: t.StartPoint.Latitude, Longitude: t.StartPoint.Longitude},
		EndPoint:   api.Coordinates{Latitude: t.EndPoint.Latitude, Longitude: t.EndPoint.Longitude},
		Price:      t.Price, Status: api.TripStatus(t.Status), StartedAt: t.StartedAt,
	}
	result.FinishedAt = t.FinishedAt
	result.LastPositionAt = t.LastPositionAt
	return result
}
