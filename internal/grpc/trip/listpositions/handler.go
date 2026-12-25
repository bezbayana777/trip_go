// Package listpositions adapts route lookup to gRPC.
package listpositions

import (
	"context"

	"github.com/google/uuid"

	position "github.com/bezbayana777/trip_go/internal/domain/position"
	pb "github.com/bezbayana777/trip_go/internal/generated/trip/v1"
	"github.com/bezbayana777/trip_go/internal/grpc/domainerror"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/convert"
)

// Usecase provides the application operation for retrieving a trip route.
//
//go:generate go tool mockgen -source=handler.go -destination=mocks_test.go -package=listpositions
type Usecase interface {
	List(context.Context, uuid.UUID) ([]position.Position, error)
}

// Handler adapts the gRPC contract for retrieving a trip route.
type Handler struct{ uc Usecase }

// New constructs the handler with its application usecase.
func New(uc Usecase) *Handler { return &Handler{uc: uc} }

// Handle converts the request, invokes the usecase and maps its response.
func (h *Handler) Handle(ctx context.Context, req *pb.ListPositionsRequest) (*pb.ListPositionsResponse, error) {
	id, err := convert.ID(req.GetTripId())
	if err != nil {
		return nil, domainerror.Error(err)
	}
	values, err := h.uc.List(ctx, id)
	if err != nil {
		return nil, domainerror.Error(err)
	}
	result := &pb.ListPositionsResponse{Positions: make([]*pb.Position, 0, len(values))}
	for _, p := range values {
		result.Positions = append(result.Positions, convert.Position(p))
	}
	return result, nil
}
