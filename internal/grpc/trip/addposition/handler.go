package addposition

import (
	"context"

	"github.com/google/uuid"

	position "github.com/bezbayana777/trip_go/internal/domain/position"
	pb "github.com/bezbayana777/trip_go/internal/generated/trip/v1"
	"github.com/bezbayana777/trip_go/internal/grpc/domainerror"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/convert"
)

//go:generate go tool mockgen -source=handler.go -destination=mocks_test.go -package=addposition
type Usecase interface {
	Save(context.Context, uuid.UUID, position.Position) (position.Position, error)
}
type Handler struct{ uc Usecase }

func New(uc Usecase) *Handler { return &Handler{uc: uc} }
func (h *Handler) Handle(ctx context.Context, req *pb.AddPositionRequest) (*pb.Position, error) {
	id, p, err := convert.PositionInput(req)
	if err != nil {
		return nil, domainerror.Error(err)
	}
	value, err := h.uc.Save(ctx, id, p)
	if err != nil {
		return nil, domainerror.Error(err)
	}
	return convert.Position(value), nil
}
