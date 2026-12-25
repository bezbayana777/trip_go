// Package finish adapts trip completion to gRPC.
package finish

import (
	"context"

	"github.com/google/uuid"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	pb "github.com/bezbayana777/trip_go/internal/generated/trip/v1"
	"github.com/bezbayana777/trip_go/internal/grpc/domainerror"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/convert"
)

// Usecase provides the application operation for completing a trip.
//
//go:generate go tool mockgen -source=handler.go -destination=mocks_test.go -package=finish
type Usecase interface {
	Execute(context.Context, uuid.UUID) (*trip.Trip, error)
}

// Handler adapts the gRPC contract for completing a trip.
type Handler struct{ uc Usecase }

// New constructs the handler with its application usecase.
func New(uc Usecase) *Handler { return &Handler{uc: uc} }

// Handle converts the request, invokes the usecase and maps its response.
func (h *Handler) Handle(ctx context.Context, req *pb.FinishTripRequest) (*pb.Trip, error) {
	id, err := convert.ID(req.GetTripId())
	if err != nil {
		return nil, domainerror.Error(err)
	}
	value, err := h.uc.Execute(ctx, id)
	return convert.Trip(value), domainerror.Error(err)
}
