package middleware

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestPropagationPanicAndMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	tp := sdktrace.NewTracerProvider()
	oldM, oldT := otel.GetMeterProvider(), otel.GetTracerProvider()
	otel.SetMeterProvider(mp)
	otel.SetTracerProvider(tp)
	defer otel.SetMeterProvider(oldM)
	defer otel.SetTracerProvider(oldT)
	defer func() { _ = mp.Shutdown(context.Background()); _ = tp.Shutdown(context.Background()) }()
	i, err := New(slog.New(slog.NewJSONHandler(io.Discard, nil)))
	require.NoError(t, err)
	ctx, span := tp.Tracer("test").Start(context.Background(), "root")
	defer span.End()
	err = i.UnaryClient(ctx, "/tripgo.push.v1.PushService/SendPush", nil, nil, nil, func(out context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		md, _ := metadata.FromOutgoingContext(out)
		require.NotEmpty(t, md.Get("traceparent"))
		incoming := metadata.NewIncomingContext(context.Background(), md)
		_, err := i.UnaryServer(incoming, nil, &grpc.UnaryServerInfo{FullMethod: "/tripgo.trip.v1.TripService/GetTrip"}, func(ctx context.Context, _ any) (any, error) {
			require.Equal(t, span.SpanContext().TraceID(), trace.SpanContextFromContext(ctx).TraceID())
			panic("private panic")
		})
		return err
	})
	require.Equal(t, codes.Internal, status.Code(err))
	require.NotContains(t, err.Error(), "private")
	var data metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &data))
	names := map[string]bool{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			hist, ok := m.Data.(metricdata.Histogram[float64])
			require.True(t, ok)
			require.Equal(t, "s", m.Unit)
			require.Len(t, hist.DataPoints, 1)
			require.Equal(t, uint64(1), hist.DataPoints[0].Count)
			attrs := hist.DataPoints[0].Attributes
			value, ok := attrs.Value("rpc.grpc.status_code")
			require.True(t, ok)
			require.Equal(t, int64(codes.Internal), value.AsInt64())
			names[m.Name] = true
		}
	}
	require.True(t, names["rpc.server.duration"])
	require.True(t, names["rpc.client.duration"])
}
