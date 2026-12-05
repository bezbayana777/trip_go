package finish

import (
	"context"

	"github.com/google/uuid"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	pb "github.com/bezbayana777/trip_go/internal/generated/trip/v1"
	"github.com/bezbayana777/trip_go/internal/grpc/domainerror"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/convert"
)

//go:generate go tool mockgen -source=handler.go -destination=mocks_test.go -package=finish
type Usecase interface {
	Execute(context.Context, uuid.UUID) (*trip.Trip, error)
}
type Handler struct{ uc Usecase }

func New(uc Usecase) *Handler { return &Handler{uc: uc} }
func (h *Handler) Handle(ctx context.Context, req *pb.FinishTripRequest) (*pb.Trip, error) {
	id, err := convert.ID(req.GetTripId())
	if err != nil {
		return nil, domainerror.Error(err)
	}
	value, err := h.uc.Execute(ctx, id)
	return convert.Trip(value), domainerror.Error(err)
}
