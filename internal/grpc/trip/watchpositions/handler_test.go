package watchpositions

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	domain "github.com/bezbayana777/trip_go/internal/domain/position"
	"github.com/bezbayana777/trip_go/internal/domain/trip"
	pb "github.com/bezbayana777/trip_go/internal/generated/trip/v1"
	"github.com/bezbayana777/trip_go/internal/grpc/middleware"
	streams "github.com/bezbayana777/trip_go/internal/stream/positions"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type testService struct {
	pb.UnimplementedTripServiceServer
	handler *Handler
}

func (s *testService) WatchTripPositions(r *pb.WatchTripPositionsRequest, stream grpc.ServerStreamingServer[pb.Position]) error {
	return s.handler.Handle(r, stream)
}

func setup(t *testing.T) (*streams.Hub, pb.TripServiceClient, *MockGetter, func()) {
	t.Helper()
	hub, err := streams.New(4)
	require.NoError(t, err)
	getter := NewMockGetter(gomock.NewController(t))
	instrumentation, err := middleware.New(nil)
	require.NoError(t, err)
	server := grpc.NewServer(grpc.StreamInterceptor(instrumentation.StreamServer))
	listener := bufconn.Listen(1 << 20)
	pb.RegisterTripServiceServer(server, &testService{handler: New(getter, hub)})
	served := make(chan struct{})
	go func() { defer close(served); _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	t.Cleanup(func() { hub.Close(); _ = conn.Close(); server.Stop(); _ = listener.Close(); <-served })
	return hub, pb.NewTripServiceClient(conn), getter, server.GracefulStop
}

func open(ctx context.Context, t *testing.T, c pb.TripServiceClient, id uuid.UUID) grpc.ServerStreamingClient[pb.Position] {
	t.Helper()
	stream, err := c.WatchTripPositions(ctx, &pb.WatchTripPositionsRequest{TripId: id.String()})
	require.NoError(t, err)
	headers, err := stream.Header()
	require.NoError(t, err)
	require.Equal(t, []string{"true"}, headers.Get("subscription-ready"))
	return stream
}

func TestMultipleSubscribersAndFinish(t *testing.T) {
	hub, client, getter, _ := setup(t)
	id := uuid.New()
	getter.EXPECT().Execute(gomock.Any(), id).Return(&trip.Trip{ID: id, Status: trip.StatusActive}, nil).Times(2)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	first, second := open(ctx, t, client, id), open(ctx, t, client, id)
	hub.Publish(domain.Position{ID: 42, TripID: id})
	for _, stream := range []grpc.ServerStreamingClient[pb.Position]{first, second} {
		p, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, int64(42), p.Id)
	}
	hub.Complete(id)
	for _, stream := range []grpc.ServerStreamingClient[pb.Position]{first, second} {
		_, err := stream.Recv()
		require.ErrorIs(t, err, io.EOF)
	}
}

func TestFinishDrainsBufferedPositions(t *testing.T) {
	hub, client, getter, _ := setup(t)
	id := uuid.New()
	getter.EXPECT().Execute(gomock.Any(), id).Return(&trip.Trip{ID: id, Status: trip.StatusActive}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream := open(ctx, t, client, id)
	for i := int64(1); i <= 3; i++ {
		hub.Publish(domain.Position{ID: i, TripID: id})
	}
	hub.Complete(id)
	for i := int64(1); i <= 3; i++ {
		p, err := stream.Recv()
		require.NoError(t, err)
		require.Equal(t, i, p.Id)
	}
	_, err := stream.Recv()
	require.ErrorIs(t, err, io.EOF)
}

func TestDisconnectAndShutdown(t *testing.T) {
	hub, client, getter, graceful := setup(t)
	id := uuid.New()
	getter.EXPECT().Execute(gomock.Any(), id).Return(&trip.Trip{ID: id, Status: trip.StatusActive}, nil).Times(2)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	disconnectedCtx, disconnect := context.WithCancel(ctx)
	first := open(disconnectedCtx, t, client, id)
	disconnect()
	_, err := first.Recv()
	require.Equal(t, codes.Canceled, status.Code(err))
	second := open(ctx, t, client, id)
	hub.Close()
	_, err = second.Recv()
	require.ErrorIs(t, err, io.EOF)
	stopped := make(chan struct{})
	go func() { graceful(); close(stopped) }()
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("GracefulStop retained streaming handlers")
	}
}

func TestClosedTripsAndFinishDuringSubscribe(t *testing.T) {
	hub, client, getter, _ := setup(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, completed := range []bool{false, true} {
		id := uuid.New()
		getter.EXPECT().Execute(gomock.Any(), id).DoAndReturn(func(context.Context, uuid.UUID) (*trip.Trip, error) {
			hub.Complete(id)
			state := trip.StatusActive
			if completed {
				state = trip.StatusCompleted
			}
			return &trip.Trip{ID: id, Status: state}, nil
		})
		stream, err := client.WatchTripPositions(ctx, &pb.WatchTripPositionsRequest{TripId: id.String()})
		require.NoError(t, err)
		_, err = stream.Recv()
		require.ErrorIs(t, err, io.EOF)
	}
}

func TestRealTransportSlowClient(t *testing.T) {
	hub, client, getter, _ := setup(t)
	id := uuid.New()
	getter.EXPECT().Execute(gomock.Any(), id).Return(&trip.Trip{ID: id, Status: trip.StatusActive}, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream := open(ctx, t, client, id)
	// Do not receive until after publishing: either the bounded application queue
	// or gRPC flow control holds the sender back and overflow closes the stream.
	for i := range 100000 {
		hub.Publish(domain.Position{ID: int64(i), TripID: id})
	}
	for {
		_, err := stream.Recv()
		if err != nil {
			require.Equal(t, codes.ResourceExhausted, status.Code(err))
			break
		}
	}
}

func TestSlowSendIsCancelledWithoutLeaking(t *testing.T) {
	ctrl := gomock.NewController(t)
	hub, err := streams.New(1)
	require.NoError(t, err)
	defer hub.Close()
	getter := NewMockGetter(ctrl)
	stream := NewMockSender(ctrl)
	id := uuid.New()
	deadline, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(deadline)
	defer cancel()
	stream.EXPECT().Context().Return(ctx).AnyTimes()
	getter.EXPECT().Execute(gomock.Any(), id).Return(&trip.Trip{ID: id, Status: trip.StatusActive}, nil)
	ready, blocked, exited := make(chan struct{}), make(chan struct{}), make(chan struct{})
	stream.EXPECT().SendHeader(gomock.Any()).DoAndReturn(func(any) error { close(ready); return nil })
	stream.EXPECT().Send(gomock.Any()).DoAndReturn(func(*pb.Position) error { close(blocked); defer close(exited); <-ctx.Done(); return ctx.Err() })
	result := make(chan error, 1)
	go func() {
		err := New(getter, hub).Handle(&pb.WatchTripPositionsRequest{TripId: id.String()}, stream)
		cancel()
		result <- err
	}()
	select {
	case <-ready:
	case <-deadline.Done():
		t.Fatal("not ready")
	}
	hub.Publish(domain.Position{TripID: id})
	select {
	case <-blocked:
	case <-deadline.Done():
		t.Fatal("send not blocked")
	}
	hub.Publish(domain.Position{TripID: id})
	hub.Publish(domain.Position{TripID: id})
	select {
	case err := <-result:
		require.Equal(t, codes.ResourceExhausted, status.Code(err))
	case <-deadline.Done():
		t.Fatal("slow stream did not close")
	}
	<-exited
}
