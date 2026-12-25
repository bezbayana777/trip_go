package push

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pushv1 "github.com/bezbayana777/trip_go/internal/generated/push/v1"
	"github.com/bezbayana777/trip_go/internal/grpc/middleware"
)

//go:generate go tool mockgen -destination=grpc_mocks_test.go -package=push github.com/bezbayana777/trip_go/internal/generated/push/v1 PushServiceClient

// GRPCClient implements the existing worker PushClient contract unchanged.
type GRPCClient struct {
	conn    *grpc.ClientConn
	client  pushv1.PushServiceClient
	timeout time.Duration
}

// NewGRPC creates a reusable gRPC Push connection with instrumentation.
func NewGRPC(addr string, timeout time.Duration, logger *slog.Logger) (*GRPCClient, error) {
	if addr == "" || timeout <= 0 {
		return nil, fmt.Errorf("push address and positive timeout required")
	}
	instrumentation, err := middleware.New(logger)
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(instrumentation.UnaryClient))
	if err != nil {
		return nil, fmt.Errorf("create push connection: %w", err)
	}
	return &GRPCClient{conn: conn, client: pushv1.NewPushServiceClient(conn), timeout: timeout}, nil
}

// Close closes the reusable Push connection.
func (c *GRPCClient) Close() error { return c.conn.Close() }

// RequestPosition sends a bounded request for the driver position.
func (c *GRPCClient) RequestPosition(ctx context.Context, driverID, tripID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	_, err := c.client.SendPush(ctx, &pushv1.SendPushRequest{RequestId: uuid.NewString(), RecipientId: driverID.String(), Kind: pushv1.PushKind_PUSH_KIND_REQUEST_POSITION, Data: map[string]string{"trip_id": tripID.String()}})
	if err != nil {
		return fmt.Errorf("send position push: %w", err)
	}
	return nil
}
