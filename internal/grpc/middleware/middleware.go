// Package middleware provides gRPC instrumentation shared by server and client.
package middleware

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type carrier metadata.MD

func (c carrier) Get(key string) string {
	values := metadata.MD(c).Get(key)
	if len(values) == 0 {
		return ""
	}
	return values[0]
}
func (c carrier) Set(key, value string) { metadata.MD(c).Set(key, value) }
func (c carrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for key := range c {
		keys = append(keys, key)
	}
	return keys
}

// TraceContext is explicit so propagation does not depend on global SDK defaults.
var TraceContext = propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})

// Instrumentation holds gRPC metrics and the injected request logger.
type Instrumentation struct {
	server metric.Float64Histogram
	client metric.Float64Histogram
	logger *slog.Logger
}

// New creates gRPC instrumentation using the configured telemetry SDK.
func New(logger *slog.Logger) (*Instrumentation, error) {
	if logger == nil {
		logger = slog.Default()
	}
	meter := otel.Meter("trip-service/grpc")
	server, err := meter.Float64Histogram("rpc.server.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	client, err := meter.Float64Histogram("rpc.client.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	return &Instrumentation{server: server, client: client, logger: logger}, nil
}

// UnaryServer recovers panics inside tracing and metrics so they observe INTERNAL.
func (i *Instrumentation) UnaryServer(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (response any, err error) {
	md, _ := metadata.FromIncomingContext(ctx)
	ctx = TraceContext.Extract(ctx, carrier(md))
	ctx, span := otel.Tracer("trip-service/grpc").Start(ctx, info.FullMethod, trace.WithSpanKind(trace.SpanKindServer))
	defer span.End()
	started := time.Now()
	defer func() {
		if recovered := recover(); recovered != nil {
			i.logger.ErrorContext(ctx, "gRPC panic recovered", "panic", recovered, "stack", string(debug.Stack()))
			err = status.Error(codes.Internal, "internal server error")
		}
		code := status.Code(err)
		attrs := []attribute.KeyValue{attribute.String("rpc.method", info.FullMethod), attribute.Int("rpc.grpc.status_code", int(code))}
		span.SetAttributes(attrs...)
		if err != nil {
			span.RecordError(err)
		}
		i.server.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attrs...))
		sc := span.SpanContext()
		logAttrs := []any{"method", info.FullMethod, "grpc_code", code.String(), "duration", time.Since(started), "trace_id", sc.TraceID().String(), "span_id", sc.SpanID().String()}
		if code == codes.Internal {
			if source := errors.Unwrap(err); source != nil {
				logAttrs = append(logAttrs, "error", source.Error())
			}
		}
		i.logger.Log(ctx, logLevel(code), "gRPC request", logAttrs...)
	}()
	return handler(ctx, req)
}

// UnaryClient instruments outgoing unary RPCs and propagates trace context.
func (i *Instrumentation) UnaryClient(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	ctx, span := otel.Tracer("trip-service/grpc").Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	TraceContext.Inject(ctx, carrier(md))
	ctx = metadata.NewOutgoingContext(ctx, md)
	started := time.Now()
	err := invoker(ctx, method, req, reply, cc, opts...)
	code := status.Code(err)
	attrs := []attribute.KeyValue{attribute.String("rpc.method", method), attribute.Int("rpc.grpc.status_code", int(code))}
	i.client.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attrs...))
	span.SetAttributes(attrs...)
	if err != nil {
		span.RecordError(err)
		i.logger.WarnContext(ctx, "outgoing gRPC call failed", "method", method, "grpc_code", code.String())
	}
	return err
}

func logLevel(code codes.Code) slog.Level {
	if code == codes.Internal || code == codes.Unknown {
		return slog.LevelError
	}
	return slog.LevelInfo
}

type contextStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *contextStream) Context() context.Context { return s.ctx }

// StreamServer instruments server streams and recovers handler panics.
func (i *Instrumentation) StreamServer(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	_, err := i.UnaryServer(stream.Context(), nil, &grpc.UnaryServerInfo{FullMethod: info.FullMethod}, func(ctx context.Context, _ any) (any, error) {
		return nil, handler(srv, &contextStream{ServerStream: stream, ctx: ctx})
	})
	return err
}
