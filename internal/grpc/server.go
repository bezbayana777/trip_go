package grpc

import (
	"context"
	"log/slog"

	grpcgo "google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	pb "github.com/bezbayana777/trip_go/internal/generated/trip/v1"
	"github.com/bezbayana777/trip_go/internal/grpc/middleware"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/addposition"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/create"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/finish"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/get"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/listpositions"
)

type Server struct {
	pb.UnimplementedTripServiceServer
	create *create.Handler
	get    *get.Handler
	finish *finish.Handler
	add    *addposition.Handler
	list   *listpositions.Handler
}

func New(logger *slog.Logger, c create.Usecase, g get.Usecase, f finish.Usecase, a addposition.Usecase, l listpositions.Usecase) (*grpcgo.Server, error) {
	instrumentation, err := middleware.New(logger)
	if err != nil {
		return nil, err
	}
	server := grpcgo.NewServer(grpcgo.UnaryInterceptor(instrumentation.UnaryServer))
	pb.RegisterTripServiceServer(server, &Server{create: create.New(c), get: get.New(g), finish: finish.New(f), add: addposition.New(a), list: listpositions.New(l)})
	healthServer := health.NewServer()
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthServer.SetServingStatus("tripgo.trip.v1.TripService", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(server, healthServer)
	reflection.Register(server)
	return server, nil
}

func (s *Server) CreateTrip(ctx context.Context, r *pb.CreateTripRequest) (*pb.Trip, error) {
	return s.create.Handle(ctx, r)
}

func (s *Server) GetTrip(ctx context.Context, r *pb.GetTripRequest) (*pb.Trip, error) {
	return s.get.Handle(ctx, r)
}

func (s *Server) FinishTrip(ctx context.Context, r *pb.FinishTripRequest) (*pb.Trip, error) {
	return s.finish.Handle(ctx, r)
}

func (s *Server) AddPosition(ctx context.Context, r *pb.AddPositionRequest) (*pb.Position, error) {
	return s.add.Handle(ctx, r)
}

func (s *Server) ListPositions(ctx context.Context, r *pb.ListPositionsRequest) (*pb.ListPositionsResponse, error) {
	return s.list.Handle(ctx, r)
}
