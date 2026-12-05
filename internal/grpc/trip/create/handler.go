package create

import (
	"context"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	pb "github.com/bezbayana777/trip_go/internal/generated/trip/v1"
	"github.com/bezbayana777/trip_go/internal/grpc/domainerror"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/convert"
	"github.com/bezbayana777/trip_go/internal/model"
)

//go:generate go tool mockgen -source=handler.go -destination=mocks_test.go -package=create
type Usecase interface {
	Execute(context.Context, model.CreateTripDTO) (*trip.Trip, error)
}
type Handler struct{ uc Usecase }

func New(uc Usecase) *Handler { return &Handler{uc: uc} }
func (h *Handler) Handle(ctx context.Context, req *pb.CreateTripRequest) (*pb.Trip, error) {
	dto, err := convert.Create(req)
	if err != nil {
		return nil, domainerror.Error(err)
	}
	value, err := h.uc.Execute(ctx, dto)
	return convert.Trip(value), domainerror.Error(err)
}
