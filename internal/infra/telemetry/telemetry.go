// Package telemetry configures service logs, traces and metrics.
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.24.0"
	traceapi "go.opentelemetry.io/otel/trace"
)

const httpProtobuf = "http/protobuf"

// Metrics contains the service instruments defined by the telemetry catalog.
type Metrics struct {
	HTTPDuration            metric.Float64Histogram
	HTTPActiveReq           metric.Int64UpDownCounter
	DbDuration              metric.Float64Histogram
	TripsCreated            metric.Int64Counter
	TripsCompleted          metric.Int64Counter
	StaleChecks             metric.Int64Counter
	PositionQueueSize       metric.Int64ObservableGauge
	PositionWorkersActive   metric.Int64ObservableGauge
	PositionRequests        metric.Int64Counter
	PositionRequestDuration metric.Float64Histogram
	PositionsSaved          metric.Int64Counter
}

// GlobalMetrics is retained for compatibility with the later lab integration adapters.
var GlobalMetrics Metrics

var (
	activeTripsProvider       func(ctx context.Context) (int64, error)
	activeTripsMu             sync.RWMutex
	positionQueueSizeProvider func() int64
	positionWorkersProvider   func() int64
	positionMetricsMu         sync.RWMutex
)

// SetPositionPoolProviders registers observable queue and worker measurements.
func SetPositionPoolProviders(queueSize, workers func() int64) {
	positionMetricsMu.Lock()
	positionQueueSizeProvider = queueSize
	positionWorkersProvider = workers
	positionMetricsMu.Unlock()
}

// SetActiveTripsProvider supports the legacy active-trip gauge adapter.
func SetActiveTripsProvider(provider func(context.Context) (int64, error)) {
	activeTripsMu.Lock()
	defer activeTripsMu.Unlock()
	activeTripsProvider = provider
}

// Runtime owns service instrumentation and active-trip observation.
type Runtime struct {
	Metrics     Metrics
	mu          sync.RWMutex
	activeTrips func(context.Context) (int64, error)
	Shutdown    func(context.Context) error
}

// SetActiveTripsProvider supplies the repository callback after the pool is built.
func (r *Runtime) SetActiveTripsProvider(provider func(context.Context) (int64, error)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.activeTrips = provider
}

func (r *Runtime) countActive(ctx context.Context) (int64, error) {
	r.mu.RLock()
	provider := r.activeTrips
	r.mu.RUnlock()
	if provider == nil {
		return 0, errors.New("active trips provider is not configured")
	}
	return provider(ctx)
}

// Init preserves the integration adapter used by the later laboratory exercises.
// New applications should own a Runtime instead of accessing GlobalMetrics.
func Init(ctx context.Context, collectorURL string) (func(context.Context) error, error) {
	runtime, err := New(ctx, collectorURL)
	if err != nil {
		return nil, err
	}
	GlobalMetrics = runtime.Metrics
	runtime.SetActiveTripsProvider(func(ctx context.Context) (int64, error) {
		activeTripsMu.RLock()
		provider := activeTripsProvider
		activeTripsMu.RUnlock()
		if provider == nil {
			return 0, errors.New("active trips provider is not configured")
		}
		return provider(ctx)
	})
	return runtime.Shutdown, nil
}

// New initializes OTLP exporters and returns instrumentation owned by the caller.
func New(ctx context.Context, collectorURL string) (*Runtime, error) {
	runtime := &Runtime{}
	metrics := &runtime.Metrics
	endpoint := collectorURL
	if !strings.Contains(endpoint, "://") {
		endpoint = "http://" + endpoint
	}

	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceNameKey.String("trip-service"),
			semconv.ServiceVersionKey.String(buildVersion()),
			semconv.ServiceNamespaceKey.String("tripgo"),
			semconv.DeploymentEnvironmentKey.String("local"),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create resource: %w", err)
	}

	traceExporter, metricExporter, err := newExporters(ctx, endpoint)
	if err != nil {
		return nil, fmt.Errorf("failed to create trace exporter: %w", err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithResource(res),
		sdktrace.WithBatcher(traceExporter),
	)
	otel.SetTracerProvider(tp)

	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metricExporter)),
	)
	otel.SetMeterProvider(mp)

	meter := otel.Meter("trip-service")

	if metrics.HTTPDuration, err = meter.Float64Histogram("http.server.request.duration", metric.WithUnit("s")); err != nil {
		return nil, fmt.Errorf("failed to create http.server.request.duration: %w", err)
	}
	if metrics.HTTPActiveReq, err = meter.Int64UpDownCounter("http.server.active_requests", metric.WithUnit("{request}")); err != nil {
		return nil, fmt.Errorf("failed to create http.server.active_requests: %w", err)
	}
	if metrics.DbDuration, err = meter.Float64Histogram("db.client.operation.duration", metric.WithUnit("s")); err != nil {
		return nil, fmt.Errorf("failed to create db.client.operation.duration: %w", err)
	}
	if metrics.TripsCreated, err = meter.Int64Counter("tripgo.trips.created", metric.WithUnit("{trip}")); err != nil {
		return nil, fmt.Errorf("failed to create tripgo.trips.created: %w", err)
	}
	if metrics.TripsCompleted, err = meter.Int64Counter("tripgo.trips.completed", metric.WithUnit("{trip}")); err != nil {
		return nil, fmt.Errorf("failed to create tripgo.trips.completed: %w", err)
	}
	if metrics.StaleChecks, err = meter.Int64Counter("tripgo.stale_checks"); err != nil {
		return nil, fmt.Errorf("create tripgo.stale_checks: %w", err)
	}
	if metrics.PositionQueueSize, err = meter.Int64ObservableGauge("tripgo.position_requests.queue.size"); err != nil {
		return nil, fmt.Errorf("create queue size gauge: %w", err)
	}
	if metrics.PositionWorkersActive, err = meter.Int64ObservableGauge("tripgo.position_requests.workers.active"); err != nil {
		return nil, fmt.Errorf("create workers gauge: %w", err)
	}
	if metrics.PositionRequests, err = meter.Int64Counter("tripgo.position_requests"); err != nil {
		return nil, fmt.Errorf("create tripgo.position_requests: %w", err)
	}
	if metrics.PositionRequestDuration, err = meter.Float64Histogram("tripgo.position_requests.duration", metric.WithUnit("s")); err != nil {
		return nil, fmt.Errorf("create request duration: %w", err)
	}
	if metrics.PositionsSaved, err = meter.Int64Counter("tripgo.positions.saved"); err != nil {
		return nil, fmt.Errorf("create tripgo.positions.saved: %w", err)
	}
	if _, err = meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		positionMetricsMu.RLock()
		q, w := positionQueueSizeProvider, positionWorkersProvider
		positionMetricsMu.RUnlock()
		if q != nil && metrics.PositionQueueSize != nil {
			observer.ObserveInt64(metrics.PositionQueueSize, q())
		}
		if w != nil && metrics.PositionWorkersActive != nil {
			observer.ObserveInt64(metrics.PositionWorkersActive, w())
		}
		return nil
	}, metrics.PositionQueueSize, metrics.PositionWorkersActive); err != nil {
		return nil, fmt.Errorf("register position metrics callback: %w", err)
	}

	if err := registerActiveTripsGauge(meter, runtime.countActive); err != nil {
		return nil, err
	}

	runtime.Shutdown = func(ctx context.Context) error { return errors.Join(tp.Shutdown(ctx), mp.Shutdown(ctx)) }
	return runtime, nil
}

func registerActiveTripsGauge(meter metric.Meter, providers ...func(context.Context) (int64, error)) error {
	_, err := meter.Int64ObservableGauge("tripgo.trips.active", metric.WithUnit("{trip}"), metric.WithInt64Callback(func(ctx context.Context, observer metric.Int64Observer) error {
		activeTripsMu.RLock()
		provider := activeTripsProvider
		activeTripsMu.RUnlock()
		if len(providers) > 0 {
			provider = providers[0]
		}
		if provider == nil {
			return errors.New("active trips provider is not configured")
		}
		value, err := provider(ctx)
		if err != nil {
			return err
		}
		observer.Observe(value)
		return nil
	}))
	if err != nil {
		return fmt.Errorf("failed to create tripgo.trips.active gauge: %w", err)
	}
	return nil
}

func buildVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "dev"
	}
	if info.Main.Version != "" && info.Main.Version != "(devel)" {
		return info.Main.Version
	}
	for _, setting := range info.Settings {
		if setting.Key == "vcs.revision" && setting.Value != "" {
			return setting.Value
		}
	}
	return "dev"
}

type (
	queryTelemetryContextKey struct{}
	queryTelemetryData       struct {
		startedAt  time.Time
		operation  string
		collection string
	}
)

type dbQueryTracer struct {
	*otelpgx.Tracer
	duration metric.Float64Histogram
}

// NewDBTracer retains otelpgx spans and records the database histogram with the
// exact attributes used by the service dashboards.
func NewDBTracer(instruments ...metric.Float64Histogram) pgx.QueryTracer {
	base := otelpgx.NewTracer(otelpgx.WithMeterProvider(metricnoop.NewMeterProvider()))
	var duration metric.Float64Histogram
	if len(instruments) > 0 {
		duration = instruments[0]
	} else {
		duration = GlobalMetrics.DbDuration
	}
	return &dbQueryTracer{Tracer: base, duration: duration}
}

func (t *dbQueryTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	ctx = t.Tracer.TraceQueryStart(ctx, conn, data)
	return context.WithValue(ctx, queryTelemetryContextKey{}, queryTelemetryData{startedAt: time.Now(), operation: sqlOperation(data.SQL), collection: sqlCollection(data.SQL)})
}

func (t *dbQueryTracer) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	t.Tracer.TraceQueryEnd(ctx, conn, data)
	query, ok := ctx.Value(queryTelemetryContextKey{}).(queryTelemetryData)
	if !ok || t.duration == nil {
		return
	}
	errorType := ""
	if data.Err != nil && !errors.Is(data.Err, pgx.ErrNoRows) {
		errorType = fmt.Sprintf("%T", data.Err)
	}
	t.duration.Record(ctx, time.Since(query.startedAt).Seconds(), metric.WithAttributes(
		attribute.String("db.operation.name", query.operation),
		attribute.String("db.collection.name", query.collection),
		attribute.String("error.type", errorType),
	))
}

func sqlOperation(sql string) string {
	fields := strings.Fields(sql)
	if len(fields) == 0 {
		return "UNKNOWN"
	}
	return strings.ToUpper(strings.Trim(fields[0], ";"))
}

func sqlCollection(sql string) string {
	fields := strings.Fields(strings.ReplaceAll(sql, "\n", " "))
	for i, field := range fields {
		switch strings.ToUpper(strings.Trim(field, "`\";")) {
		case "FROM", "INTO", "UPDATE", "JOIN":
			if i+1 < len(fields) {
				collection := strings.Trim(fields[i+1], "`\";,()")
				if dot := strings.LastIndexByte(collection, '.'); dot >= 0 {
					collection = collection[dot+1:]
				}
				if collection != "" {
					return collection
				}
			}
		}
	}
	return "unknown"
}

// Tracer returns the service tracer from the configured SDK.
func Tracer() traceapi.Tracer {
	return otel.Tracer("trip-service")
}

// NewJSONLogger creates a structured logger with trace correlation.
func NewJSONLogger(level string) *slog.Logger {
	var logLevel slog.Level
	switch strings.ToLower(level) {
	case "debug":
		logLevel = slog.LevelDebug
	case "warn", "warning":
		logLevel = slog.LevelWarn
	case "error":
		logLevel = slog.LevelError
	default:
		logLevel = slog.LevelInfo
	}
	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: logLevel,
	})
	return slog.New(contextHandler{Handler: handler.WithAttrs([]slog.Attr{slog.String("service", "trip-service")})})
}

// LogWithContext returns trace identifiers for structured logging.
func LogWithContext(ctx context.Context) []any {
	spanCtx := traceapi.SpanContextFromContext(ctx)
	if !spanCtx.IsValid() {
		return nil
	}
	return []any{
		slog.String("trace_id", spanCtx.TraceID().String()),
		slog.String("span_id", spanCtx.SpanID().String()),
	}
}

// contextHandler attaches trace correlation at emission time, including business logs.
type contextHandler struct{ slog.Handler }

func (h contextHandler) Handle(ctx context.Context, r slog.Record) error {
	sc := traceapi.SpanContextFromContext(ctx)
	traceID, spanID := "", ""
	if sc.IsValid() {
		traceID = sc.TraceID().String()
		spanID = sc.SpanID().String()
	}
	hasTrace, hasSpan := false, false
	r.Attrs(func(a slog.Attr) bool {
		hasTrace = hasTrace || a.Key == "trace_id"
		hasSpan = hasSpan || a.Key == "span_id"
		return true
	})
	if !hasTrace {
		r.AddAttrs(slog.String("trace_id", traceID))
	}
	if !hasSpan {
		r.AddAttrs(slog.String("span_id", spanID))
	}
	return h.Handler.Handle(ctx, r)
}

func (h contextHandler) WithAttrs(a []slog.Attr) slog.Handler {
	return contextHandler{h.Handler.WithAttrs(a)}
}

func (h contextHandler) WithGroup(g string) slog.Handler {
	return contextHandler{h.Handler.WithGroup(g)}
}

// newExporters keeps HTTPS enabled and lets each signal select its OTLP transport.
func newExporters(ctx context.Context, endpoint string) (sdktrace.SpanExporter, sdkmetric.Exporter, error) {
	protocol := os.Getenv("OTEL_EXPORTER_OTLP_PROTOCOL")
	if protocol == "" {
		protocol = httpProtobuf
	}
	traceProtocol := os.Getenv("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL")
	if traceProtocol == "" {
		traceProtocol = protocol
	}
	metricProtocol := os.Getenv("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL")
	if metricProtocol == "" {
		metricProtocol = protocol
	}
	var traces sdktrace.SpanExporter
	var err error
	switch traceProtocol {
	case httpProtobuf:
		traces, err = otlptracehttp.New(ctx, otlptracehttp.WithEndpointURL(strings.TrimRight(endpoint, "/")+"/v1/traces"))
	case "grpc":
		traces, err = otlptracegrpc.New(ctx, otlptracegrpc.WithEndpointURL(endpoint))
	default:
		return nil, nil, fmt.Errorf("unsupported OTLP traces protocol %q", traceProtocol)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("create traces exporter: %w", err)
	}
	var metrics sdkmetric.Exporter
	switch metricProtocol {
	case httpProtobuf:
		metrics, err = otlpmetrichttp.New(ctx, otlpmetrichttp.WithEndpointURL(strings.TrimRight(endpoint, "/")+"/v1/metrics"))
	case "grpc":
		metrics, err = otlpmetricgrpc.New(ctx, otlpmetricgrpc.WithEndpointURL(endpoint))
	default:
		err = fmt.Errorf("unsupported OTLP metrics protocol %q", metricProtocol)
	}
	if err != nil {
		_ = traces.Shutdown(ctx)
		return nil, nil, fmt.Errorf("create metrics exporter: %w", err)
	}
	return traces, metrics, nil
}
