package http_test

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	triphttp "github.com/bezbayana777/trip_go/internal/http"
	createHandler "github.com/bezbayana777/trip_go/internal/http/trip/create"
	getHandler "github.com/bezbayana777/trip_go/internal/http/trip/get"
)

func TestCreationRouteIsStableWithOrWithoutTrailingSlash(t *testing.T) {
	ctx := context.Background()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(ctx)) })
	duration, err := provider.Meter("test").Float64Histogram("http.server.request.duration")
	require.NoError(t, err)
	router := triphttp.NewRouter(triphttp.RouterDeps{CreateHandler: createHandler.New(nil), RequestDuration: duration})
	for _, path := range []string{"/api/v1/trips", "/api/v1/trips/"} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, nil))
		require.Equal(t, http.StatusBadRequest, rec.Code)
	}
	var metrics metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &metrics))
	require.Len(t, metrics.ScopeMetrics, 1)
	require.Len(t, metrics.ScopeMetrics[0].Metrics, 1)
	data := metrics.ScopeMetrics[0].Metrics[0].Data.(metricdata.Histogram[float64])
	require.Len(t, data.DataPoints, 1)
	require.Equal(t, uint64(2), data.DataPoints[0].Count)
	route, _ := data.DataPoints[0].Attributes.Value(attribute.Key("http.route"))
	require.Equal(t, "/api/v1/trips", route.AsString())
}

func TestPanicCorrelatesErrorAcrossHTTPLogsMetricsAndTrace(t *testing.T) {
	ctx := context.Background()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, mp.Shutdown(ctx)) })
	meter := mp.Meter("test")
	duration, err := meter.Float64Histogram("http.server.request.duration")
	require.NoError(t, err)
	active, err := meter.Int64UpDownCounter("http.server.active_requests")
	require.NoError(t, err)
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() { require.NoError(t, tp.Shutdown(ctx)) })
	var logs bytes.Buffer
	r := triphttp.NewRouter(triphttp.RouterDeps{
		GetHandler: getHandler.New(panicGet{}), Tracer: tp.Tracer("test"),
		Logger: slog.New(slog.NewJSONHandler(&logs, nil)), RequestDuration: duration, ActiveRequests: active,
	})
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/trips/11111111-1111-4111-8111-111111111111", nil))
	require.Equal(t, 500, rec.Code)
	require.Contains(t, logs.String(), `"status":500`)
	require.Contains(t, logs.String(), "panic recovered")
	spans := exporter.GetSpans()
	require.Len(t, spans, 1)
	require.Equal(t, "GET /api/v1/trips/{tripId}", spans[0].Name)
	require.Equal(t, codes.Error, spans[0].Status.Code)
	require.Contains(t, logs.String(), spans[0].SpanContext.TraceID().String())
	var metrics metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &metrics))
	var recorded, balanced bool
	for _, scope := range metrics.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Histogram[float64]:
				require.Len(t, data.DataPoints, 1)
				p := data.DataPoints[0]
				status, _ := p.Attributes.Value(attribute.Key("http.response.status_code"))
				require.Equal(t, int64(500), status.AsInt64())
				route, _ := p.Attributes.Value(attribute.Key("http.route"))
				require.Equal(t, "/api/v1/trips/{tripId}", route.AsString())
				recorded = p.Count == 1
			case metricdata.Sum[int64]:
				require.Len(t, data.DataPoints, 1)
				balanced = data.DataPoints[0].Value == 0
			}
		}
	}
	require.True(t, recorded)
	require.True(t, balanced)
}
