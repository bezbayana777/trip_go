package telemetry

import (
	"context"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
)

func TestExportersSelectProtocol(t *testing.T) {
	for _, protocol := range []string{httpProtobuf, "grpc"} {
		t.Run(protocol, func(t *testing.T) {
			t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", protocol)
			t.Setenv("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "")
			t.Setenv("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "")
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			traces, metrics, err := newExporters(ctx, "http://localhost:1")
			require.NoError(t, err)
			require.NoError(t, traces.Shutdown(ctx))
			require.NoError(t, metrics.Shutdown(ctx))
		})
	}
	for _, signal := range []string{"TRACES", "METRICS"} {
		t.Run("invalid_"+signal, func(t *testing.T) {
			t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", httpProtobuf)
			t.Setenv("OTEL_EXPORTER_OTLP_"+signal+"_PROTOCOL", "unsupported")
			_, _, err := newExporters(context.Background(), "http://localhost:1")
			require.ErrorContains(t, err, "unsupported OTLP")
		})
	}
}

func TestHTTPSExporterAndEnvironmentSampler(t *testing.T) {
	requests := make(chan string, 10)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		requests <- r.URL.Path
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	certificate := filepath.Join(t.TempDir(), "collector.pem")
	require.NoError(t, os.WriteFile(certificate, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600))
	t.Setenv("OTEL_EXPORTER_OTLP_CERTIFICATE", certificate)
	t.Setenv("OTEL_EXPORTER_OTLP_PROTOCOL", httpProtobuf)
	t.Setenv("OTEL_TRACES_SAMPLER", "always_off")
	oldTrace, oldMetric := otel.GetTracerProvider(), otel.GetMeterProvider()
	defer func() { otel.SetTracerProvider(oldTrace); otel.SetMeterProvider(oldMetric) }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	runtime, err := New(ctx, server.URL)
	require.NoError(t, err)
	runtime.SetActiveTripsProvider(func(context.Context) (int64, error) { return 0, nil })
	_, span := Tracer().Start(ctx, "not sampled")
	require.False(t, span.IsRecording(), "the SDK must honor OTEL_TRACES_SAMPLER")
	span.End()
	runtime.Metrics.TripsCreated.Add(ctx, 1)
	require.NoError(t, runtime.Shutdown(ctx))
	select {
	case path := <-requests:
		require.Equal(t, "/v1/metrics", path)
	default:
		t.Fatal("no metrics delivered to the HTTPS collector")
	}
}
