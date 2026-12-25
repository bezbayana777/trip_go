package grpc

import (
	"context"
	"log/slog"

	grpcgo "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	pb "github.com/bezbayana777/trip_go/internal/generated/trip/v1"
	"github.com/bezbayana777/trip_go/internal/grpc/middleware"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/addposition"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/create"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/finish"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/get"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/listpositions"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/watchpositions"
)

type Server struct {
	pb.UnimplementedTripServiceServer
	create *create.Handler
	get    *get.Handler
	finish *finish.Handler
	add    *addposition.Handler
	list   *listpositions.Handler
	watch  *watchpositions.Handler
}

type ManagedServer struct {
	*grpcgo.Server
	health *health.Server
}

func (s *ManagedServer) ShutdownHealth() { s.health.Shutdown() }

func New(logger *slog.Logger, c create.Usecase, g get.Usecase, f finish.Usecase, a addposition.Usecase, l listpositions.Usecase, watch ...*watchpositions.Handler) (*ManagedServer, error) {
	instrumentation, err := middleware.New(logger)
	if err != nil {
		return nil, err
	}
	server := grpcgo.NewServer(grpcgo.UnaryInterceptor(instrumentation.UnaryServer), grpcgo.StreamInterceptor(instrumentation.StreamServer))
	service := &Server{create: create.New(c), get: get.New(g), finish: finish.New(f), add: addposition.New(a), list: listpositions.New(l)}
	if len(watch) > 0 {
		service.watch = watch[0]
	}
	pb.RegisterTripServiceServer(server, service)
	healthServer := health.NewServer()
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthServer.SetServingStatus("tripgo.trip.v1.TripService", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(server, healthServer)
	reflection.Register(server)
	return &ManagedServer{Server: server, health: healthServer}, nil
}

func (s *Server) WatchTripPositions(req *pb.WatchTripPositionsRequest, stream grpcgo.ServerStreamingServer[pb.Position]) error {
	if s.watch == nil {
		return status.Error(codes.Unimplemented, "position streaming is not configured")
	}
	return s.watch.Handle(req, stream)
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
