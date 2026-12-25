// Package watchpositions streams committed trip positions over gRPC.
package watchpositions

import (
	"context"
	"log/slog"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	pb "github.com/bezbayana777/trip_go/internal/generated/trip/v1"
	"github.com/bezbayana777/trip_go/internal/grpc/domainerror"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/convert"
	streams "github.com/bezbayana777/trip_go/internal/stream/positions"
)

// Getter loads a trip to validate a subscription.
//
//go:generate go tool mockgen -source=handler.go -destination=mocks_test.go -package=watchpositions
type Getter interface {
	Execute(context.Context, uuid.UUID) (*trip.Trip, error)
}

// Sender provides the stream operations required by a position subscription.
type Sender interface {
	grpc.ServerStream
	Send(*pb.Position) error
}

// Handler streams positions from a bounded local subscription.
type Handler struct {
	get Getter
	hub *streams.Hub
}

// New constructs the stream handler with trip lookup and the subscription hub.
func New(get Getter, hub *streams.Hub) *Handler { return &Handler{get: get, hub: hub} }

// Handle subscribes to a trip until completion, cancellation or overflow.
func (h *Handler) Handle(req *pb.WatchTripPositionsRequest, stream Sender) error {
	id, err := convert.ID(req.GetTripId())
	if err != nil {
		return domainerror.Error(err)
	}
	// Register before reading status: finish cannot slip between a status check
	// and registration and leave a subscription hanging forever.
	sub := h.hub.Subscribe(id)
	defer sub.Close()
	t, err := h.get.Execute(stream.Context(), id)
	if err != nil {
		return domainerror.Error(err)
	}
	if t.Status == trip.StatusCompleted {
		sub.Close()
	}
	if err := stream.SendHeader(metadata.Pairs("subscription-ready", "true")); err != nil {
		return err
	}
	sent := make(chan error, 1)
	// A blocked Send is released by gRPC when this handler returns and the
	// transport closes the stream. The coordinator can still react to overflow,
	// finish and shutdown; no unbounded sender queue is created.
	go func() { sent <- sendPositions(stream, sub) }()
	select {
	case <-stream.Context().Done():
		return status.FromContextError(stream.Context().Err()).Err()
	case <-sub.Done():
		if sub.Err() != nil {
			return status.Error(codes.ResourceExhausted, "position subscriber is too slow")
		}
		select {
		case err := <-sent:
			return err
		case <-stream.Context().Done():
			return status.FromContextError(stream.Context().Err()).Err()
		}
	case err := <-sent:
		if sub.Err() != nil {
			return status.Error(codes.ResourceExhausted, "position subscriber is too slow")
		}
		return err
	}
}

func sendPositions(stream Sender, sub *streams.Subscription) (err error) {
	defer func() {
		if p := recover(); p != nil {
			slog.ErrorContext(stream.Context(), "position stream sender panic", "panic", p)
			err = status.Error(codes.Internal, "internal server error")
		}
	}()
	for {
		select {
		case <-stream.Context().Done():
			return status.FromContextError(stream.Context().Err()).Err()
		case p, ok := <-sub.Positions():
			if !ok || sub.Err() != nil {
				return nil
			}
			if err := stream.Send(convert.Position(p)); err != nil {
				return err
			}
		}
	}
}
