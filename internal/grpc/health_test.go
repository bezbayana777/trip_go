package grpc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func TestShutdownHealth(t *testing.T) {
	server, err := New(nil, nil, nil, nil, nil, nil)
	require.NoError(t, err)
	defer server.Stop()
	for _, name := range []string{"", "tripgo.trip.v1.TripService"} {
		r, err := server.health.Check(context.Background(), &healthpb.HealthCheckRequest{Service: name})
		require.NoError(t, err)
		require.Equal(t, healthpb.HealthCheckResponse_SERVING, r.Status)
	}
	server.ShutdownHealth()
	for _, name := range []string{"", "tripgo.trip.v1.TripService"} {
		r, err := server.health.Check(context.Background(), &healthpb.HealthCheckRequest{Service: name})
		require.NoError(t, err)
		require.Equal(t, healthpb.HealthCheckResponse_NOT_SERVING, r.Status)
	}
}
