// Package create adapts trip creation to gRPC.
package create

import (
	"context"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	pb "github.com/bezbayana777/trip_go/internal/generated/trip/v1"
	"github.com/bezbayana777/trip_go/internal/grpc/domainerror"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/convert"
	"github.com/bezbayana777/trip_go/internal/model"
)

// Usecase provides the application operation for creating a trip.
//
//go:generate go tool mockgen -source=handler.go -destination=mocks_test.go -package=create
type Usecase interface {
	Execute(context.Context, model.CreateTripDTO) (*trip.Trip, error)
}

// Handler adapts the gRPC contract for creating a trip.
type Handler struct{ uc Usecase }

// New constructs the handler with its application usecase.
func New(uc Usecase) *Handler { return &Handler{uc: uc} }

// Handle converts the request, invokes the usecase and maps its response.
func (h *Handler) Handle(ctx context.Context, req *pb.CreateTripRequest) (*pb.Trip, error) {
	dto, err := convert.Create(req)
	if err != nil {
		return nil, domainerror.Error(err)
	}
	value, err := h.uc.Execute(ctx, dto)
	return convert.Trip(value), domainerror.Error(err)
}
