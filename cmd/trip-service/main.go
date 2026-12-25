// Package main wires and runs the trip service.
package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"

	tripcommands "github.com/bezbayana777/trip_go/internal/consumer/tripcommands"
	"github.com/bezbayana777/trip_go/internal/db"
	"github.com/bezbayana777/trip_go/internal/gateway/events"
	"github.com/bezbayana777/trip_go/internal/gateway/push"
	grpcDelivery "github.com/bezbayana777/trip_go/internal/grpc"
	"github.com/bezbayana777/trip_go/internal/grpc/trip/watchpositions"
	httpDelivery "github.com/bezbayana777/trip_go/internal/http"
	createhttp "github.com/bezbayana777/trip_go/internal/http/trip/create"
	finishhttp "github.com/bezbayana777/trip_go/internal/http/trip/finish"
	gethttp "github.com/bezbayana777/trip_go/internal/http/trip/get"
	positionhttp "github.com/bezbayana777/trip_go/internal/http/trip/positions"
	"github.com/bezbayana777/trip_go/internal/infra/kafka"
	"github.com/bezbayana777/trip_go/internal/infra/postgres"
	"github.com/bezbayana777/trip_go/internal/infra/telemetry"
	commandrepo "github.com/bezbayana777/trip_go/internal/repository/commands"
	positionrepo "github.com/bezbayana777/trip_go/internal/repository/position"
	triprepo "github.com/bezbayana777/trip_go/internal/repository/trip"
	streampositions "github.com/bezbayana777/trip_go/internal/stream/positions"
	positionuc "github.com/bezbayana777/trip_go/internal/usecase/position"
	commanduc "github.com/bezbayana777/trip_go/internal/usecase/trip/command"
	createuc "github.com/bezbayana777/trip_go/internal/usecase/trip/create"
	finishuc "github.com/bezbayana777/trip_go/internal/usecase/trip/finish"
	getuc "github.com/bezbayana777/trip_go/internal/usecase/trip/get"
	"github.com/bezbayana777/trip_go/internal/worker/positions"
)

func main() {
	ctx := context.Background()
	logger := telemetry.NewJSONLogger(required("LOG_LEVEL"))
	slog.SetDefault(logger)
	instrumentation, err := telemetry.New(ctx, required("OTEL_EXPORTER_OTLP_ENDPOINT"))
	if err != nil {
		logger.Error("telemetry initialization failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	addr := required("HTTP_ADDR")
	shutdownTimeout := durationEnv("SHUTDOWN_TIMEOUT", 10*time.Second)
	checkInterval := durationEnv("POSITION_CHECK_INTERVAL", 30*time.Second)
	staleAfter := durationEnv("POSITION_STALE_AFTER", 60*time.Second)
	pushTimeout := durationEnv("PUSH_REQUEST_TIMEOUT", time.Second)
	workers := intEnv("POSITION_WORKERS", 4)
	queueSize := intEnv("POSITION_QUEUE_SIZE", 100)
	pushTransport := strings.TrimSpace(os.Getenv("PUSH_TRANSPORT"))
	if pushTransport == "" {
		pushTransport = "grpc"
	}
	grpcAddr := required("GRPC_ADDR")
	brokers := strings.Split(required("BROKER_BROKERS"), ",")
	brokerTimeout := durationEnv("BROKER_REQUEST_TIMEOUT", 5*time.Second)
	commandTimeout := durationEnv("COMMAND_PROCESS_TIMEOUT", 15*time.Second)
	if workers < 1 || queueSize < 1 {
		logger.Error("POSITION_WORKERS and POSITION_QUEUE_SIZE must be positive")
		os.Exit(1)
	}

	poolDB, err := db.NewPool(ctx, telemetry.NewDBTracer(instrumentation.Metrics.DbDuration))
	if err != nil {
		logger.Error("database initialization failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	tripRepo := triprepo.New(poolDB)
	instrumentation.SetActiveTripsProvider(tripRepo.CountActiveTrips)
	posRepo := positionrepo.New(poolDB)
	var pushClient interface {
		positions.PushGateway
		Close() error
	}
	switch pushTransport {
	case "grpc":
		pushClient, err = push.NewGRPC(required("PUSH_GRPC_ADDR"), pushTimeout, logger)
	case "http":
		pushClient = push.New(required("PUSH_HTTP_URL"), pushTimeout)
	default:
		logger.Error("PUSH_TRANSPORT must be grpc or http")
		os.Exit(1)
	}
	if err != nil {
		logger.Error("push initialization failed", "error", err)
		os.Exit(1)
	}
	m := instrumentation.Metrics
	workerMetrics := positions.Metrics{StaleChecks: m.StaleChecks, QueueSize: m.PositionQueueSize, ActiveWorkers: m.PositionWorkersActive, PositionRequests: m.PositionRequests, RequestDuration: m.PositionRequestDuration}
	workPool, err := positions.New(ctx, workers, queueSize, pushTimeout, checkInterval, pushClient, logger, workerMetrics, otel.Tracer("trip-service/positions"))
	if err != nil {
		logger.Error("worker pool initialization failed", slog.String("error", err.Error()))
		poolDB.Close()
		os.Exit(1)
	}
	logger.Info("position workers started", "workers", workers)
	scanner, err := positions.NewScanner(posRepo, workPool, staleAfter, checkInterval, logger, nil)
	if err != nil {
		logger.Error("scanner initialization failed", slog.String("error", err.Error()))
		poolDB.Close()
		os.Exit(1)
	}
	scanCtx, stopScanner := context.WithCancel(context.Background())
	scannerDone := make(chan struct{})
	go func() {
		defer close(scannerDone)
		logger.Info("position scanner started")
		defer logger.Info("position scanner stopped")
		scanner.Run(scanCtx)
	}()
	txManager := postgres.NewTxManager(poolDB)
	create := createuc.New(tripRepo, txManager, logger, m.TripsCreated)
	get := getuc.New(tripRepo)
	finish := finishuc.New(tripRepo, txManager, logger, m.TripsCompleted)
	producer, err := kafka.NewProducer(brokers, brokerTimeout)
	if err != nil {
		logger.Error("producer initialization failed", "error", err)
		os.Exit(1)
	}
	publisher, err := kafka.NewPublisher(producer, brokerTimeout)
	if err != nil {
		logger.Error("publisher initialization failed", "error", err)
		os.Exit(1)
	}
	positionHub, err := streampositions.New(intEnv("WATCH_POSITION_BUFFER", 32))
	if err != nil {
		logger.Error("position streams initialization failed", "error", err)
		os.Exit(1)
	}
	completion, err := events.New(&streampositions.FinishNotifier{Next: finish, Hub: positionHub}, publisher, required("TRIP_EVENTS_TOPIC"), logger)
	if err != nil {
		logger.Error("events initialization failed", "error", err)
		os.Exit(1)
	}
	// The inner creator has no side effects until the outer inbox transaction commits.
	commands := commanduc.New(commandrepo.New(), createuc.New(tripRepo, txManager, nil, nil), txManager, m.TripsCreated, logger)
	consumer, err := kafka.NewConsumer(brokers, required("TRIP_COMMANDS_TOPIC"), required("CONSUMER_GROUP"), required("TRIP_COMMANDS_DLQ_TOPIC"), intEnv("CONSUMER_WORKERS", 4), commandTimeout, tripcommands.New(commands), publisher, logger)
	if err != nil {
		logger.Error("consumer initialization failed", "error", err)
		os.Exit(1)
	}
	if err := consumer.SetRetryBackoff(durationEnv("CONSUMER_RETRY_BACKOFF", time.Second)); err != nil {
		logger.Error("invalid consumer backoff", "error", err)
		os.Exit(1)
	}
	consumerCtx, stopConsumer := context.WithCancel(ctx)
	consumerDone := make(chan struct{})
	go func() { defer close(consumerDone); consumer.Run(consumerCtx) }()
	position := &streampositions.PositionNotifier{Next: positionuc.New(posRepo, txManager, workPool, nil, m.PositionsSaved), Hub: positionHub}
	positionHandler := positionhttp.New(position)
	router := httpDelivery.NewRouter(httpDelivery.RouterDeps{Tracer: telemetry.Tracer(), RequestDuration: m.HTTPDuration, ActiveRequests: m.HTTPActiveReq, CreateHandler: createhttp.New(create), GetHandler: gethttp.New(get), FinishHandler: finishhttp.New(completion), DB: poolDB, Logger: logger, PositionSave: positionHandler.Save, PositionList: positionHandler.List, ReadinessTimeout: durationEnv("READINESS_TIMEOUT", 2*time.Second)})
	grpcServer, err := grpcDelivery.New(logger, create, get, completion, position, position, watchpositions.New(get, positionHub))
	if err != nil {
		logger.Error("gRPC initialization failed", "error", err)
		os.Exit(1)
	}
	listener, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		logger.Error("gRPC listen failed", "error", err)
		os.Exit(1)
	}
	server := &http.Server{Addr: addr, Handler: router, ReadTimeout: durationEnv("HTTP_READ_TIMEOUT", 5*time.Second), ReadHeaderTimeout: durationEnv("HTTP_READ_HEADER_TIMEOUT", 5*time.Second), WriteTimeout: durationEnv("HTTP_WRITE_TIMEOUT", 10*time.Second), IdleTimeout: durationEnv("HTTP_IDLE_TIMEOUT", 60*time.Second)}
	serverErr := make(chan error, 2)
	go func() {
		logger.Info("gRPC server starting", "addr", grpcAddr)
		if err := grpcServer.Serve(listener); err != nil {
			serverErr <- err
		}
	}()
	go func() {
		logger.Info("HTTP server starting", slog.String("addr", addr))
		err := server.ListenAndServe()
		if err != nil && err != http.ErrServerClosed {
			serverErr <- err
		}
	}()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	select {
	case sig := <-signals:
		logger.Info("shutdown signal received", slog.String("signal", sig.String()))
	case err := <-serverErr:
		logger.Error("server failed", slog.String("error", err.Error()))
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		shutdownService(shutdownCtx, server, grpcServer, positionHub.Close, stopConsumer, consumerDone, producer, stopScanner, scannerDone, workPool, pushClient, instrumentation.Shutdown, poolDB, logger)
		cancel()
		os.Exit(1) //nolint:gocritic // Cleanup has completed; report the server failure to the caller.
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	shutdownService(shutdownCtx, server, grpcServer, positionHub.Close, stopConsumer, consumerDone, producer, stopScanner, scannerDone, workPool, pushClient, instrumentation.Shutdown, poolDB, logger)
	logger.Info("service stopped")
}

func shutdownService(
	ctx context.Context,
	server *http.Server,
	grpcServer *grpcDelivery.ManagedServer,
	closeStreams func(),
	stopConsumer context.CancelFunc,
	consumerDone <-chan struct{},
	producer *kgo.Client,
	stopScanner context.CancelFunc,
	scannerDone <-chan struct{},
	workers *positions.Pool,
	pushClient interface{ Close() error },
	cleanupTelemetry func(context.Context) error,
	poolDB interface{ Close() },
	logger *slog.Logger,
) {
	grpcServer.ShutdownHealth()
	shutdownFinished := make(chan struct{})
	defer close(shutdownFinished)
	go func() {
		select {
		case <-shutdownFinished:
		case <-ctx.Done():
			logger.Error("service shutdown budget exhausted")
			os.Exit(1)
		}
	}()
	closeStreams()
	done := make(chan struct{})
	go func() { grpcServer.GracefulStop(); close(done) }()
	if err := server.Shutdown(ctx); err != nil {
		logger.Error("HTTP graceful shutdown timed out", slog.String("error", err.Error()))
		_ = server.Close()
	}
	select {
	case <-done:
	case <-ctx.Done():
		logger.Error("gRPC graceful shutdown timed out")
		grpcServer.Stop()
	}
	stopConsumer()
	select {
	case <-consumerDone:
	case <-ctx.Done():
		logger.Error("consumer shutdown timed out")
		os.Exit(1) //nolint:gocritic // Enforce the shutdown deadline even if a consumer cannot stop.
	}
	stopScanner()
	<-scannerDone
	if err := workers.Stop(ctx); err != nil {
		logger.Error("position workers shutdown failed", slog.String("error", err.Error()))
		workers.Close()
	}
	logger.Info("position workers stopped")
	_ = pushClient.Close()
	producer.Close()
	if err := cleanupTelemetry(ctx); err != nil {
		logger.Error("telemetry shutdown failed", slog.String("error", err.Error()))
	}
	poolDB.Close()
}

func required(key string) string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		slog.Error("required environment variable is missing", slog.String("name", key))
		os.Exit(1)
	}
	return v
}

func durationEnv(key string, def time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		slog.Error("invalid duration environment variable", slog.String("name", key), slog.String("value", raw))
		os.Exit(1)
	}
	return d
}

func intEnv(key string, def int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v <= 0 {
		slog.Error("invalid integer environment variable", slog.String("name", key), slog.String("value", raw))
		os.Exit(1)
	}
	return v
}
