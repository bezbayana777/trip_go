// Package convert translates between domain and protobuf representations.
package convert

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	position "github.com/bezbayana777/trip_go/internal/domain/position"
	"github.com/bezbayana777/trip_go/internal/domain/trip"
	pb "github.com/bezbayana777/trip_go/internal/generated/trip/v1"
	"github.com/bezbayana777/trip_go/internal/model"
)

// Timestamp converts a nonzero Go time to a protobuf timestamp.
func Timestamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

// Time converts a protobuf timestamp to UTC and returns the zero time for nil.
func Time(t *timestamppb.Timestamp) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.AsTime()
}

func pointerTime(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return Timestamp(*t)
}

// ID parses a nonempty UUID from transport input.
func ID(value string) (uuid.UUID, error) {
	id, err := uuid.Parse(value)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, trip.ErrInvalidRequest
	}
	return id, nil
}

// Create converts and validates protobuf input for trip creation.
func Create(req *pb.CreateTripRequest) (model.CreateTripDTO, error) {
	if req == nil || req.StartPoint == nil || req.EndPoint == nil {
		return model.CreateTripDTO{}, trip.ErrInvalidRequest
	}
	user, err := ID(req.UserId)
	if err != nil {
		return model.CreateTripDTO{}, err
	}
	driver, err := ID(req.DriverId)
	if err != nil {
		return model.CreateTripDTO{}, err
	}
	dto := model.CreateTripDTO{UserID: user, DriverID: driver, Price: req.Price, StartPoint: model.CoordinatesDTO{Latitude: req.StartPoint.Latitude, Longitude: req.StartPoint.Longitude}, EndPoint: model.CoordinatesDTO{Latitude: req.EndPoint.Latitude, Longitude: req.EndPoint.Longitude}}
	return dto, dto.Validate()
}

// Trip converts a domain trip to its protobuf representation.
func Trip(t *trip.Trip) *pb.Trip {
	if t == nil {
		return nil
	}
	status := pb.TripStatus_TRIP_STATUS_UNSPECIFIED
	switch t.Status {
	case trip.StatusActive:
		status = pb.TripStatus_TRIP_STATUS_ACTIVE
	case trip.StatusCompleted:
		status = pb.TripStatus_TRIP_STATUS_COMPLETED
	}
	return &pb.Trip{Id: t.ID.String(), UserId: t.UserID.String(), DriverId: t.DriverID.String(), Price: t.Price, StartPoint: &pb.Coordinates{Latitude: t.StartPoint.Latitude, Longitude: t.StartPoint.Longitude}, EndPoint: &pb.Coordinates{Latitude: t.EndPoint.Latitude, Longitude: t.EndPoint.Longitude}, Status: status, StartedAt: Timestamp(t.StartedAt), FinishedAt: pointerTime(t.FinishedAt), LastPositionAt: pointerTime(t.LastPositionAt)}
}

// Position converts a domain position to its protobuf representation.
func Position(p position.Position) *pb.Position {
	return &pb.Position{Id: p.ID, TripId: p.TripID.String(), Coordinates: &pb.Coordinates{Latitude: p.Coordinates.Latitude, Longitude: p.Coordinates.Longitude}, RecordedAt: Timestamp(p.RecordedAt)}
}

// PositionInput converts protobuf input for saving a trip position.
func PositionInput(req *pb.AddPositionRequest) (uuid.UUID, position.Position, error) {
	if req == nil || req.Coordinates == nil || req.RecordedAt == nil || req.RecordedAt.CheckValid() != nil {
		return uuid.Nil, position.Position{}, trip.ErrInvalidRequest
	}
	id, err := ID(req.TripId)
	return id, position.Position{Coordinates: position.Coordinates{Latitude: req.Coordinates.Latitude, Longitude: req.Coordinates.Longitude}, RecordedAt: Time(req.RecordedAt)}, err
}
