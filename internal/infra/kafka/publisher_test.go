package kafka

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"
)

func TestPublishConsumeTrace(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	old := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(old)
	defer func() { _ = tp.Shutdown(context.Background()) }()
	ctx, root := tp.Tracer("test").Start(context.Background(), "command source")
	ctrl := gomock.NewController(t)
	producer := NewMockProducer(ctrl)
	record := &kgo.Record{Topic: "trip.commands.v1", Key: []byte("driver"), Value: []byte("payload")}
	producer.EXPECT().ProduceSync(gomock.Any(), record).DoAndReturn(func(_ context.Context, records ...*kgo.Record) kgo.ProduceResults {
		headers := map[string]string{}
		for _, h := range records[0].Headers {
			headers[h.Key] = string(h.Value)
		}
		require.NotEmpty(t, headers["traceparent"])
		return kgo.ProduceResults{{Record: records[0]}}
	})
	publisher, err := NewPublisher(producer, time.Second)
	require.NoError(t, err)
	require.NoError(t, publisher.Publish(ctx, record))
	handler := NewMockCommandHandler(ctrl)
	dead := NewMockRecordPublisher(ctrl)
	commit := NewMockCommitter(ctrl)
	handler.EXPECT().Handle(gomock.Any(), record.Key, record.Value).DoAndReturn(func(ctx context.Context, _, _ []byte) (bool, error) {
		require.Equal(t, root.SpanContext().TraceID(), trace.SpanContextFromContext(ctx).TraceID())
		return false, nil
	})
	commit.EXPECT().CommitRecords(gomock.Any(), record).Return(nil)
	processor, err := NewProcessor(handler, dead, commit, "dlq", time.Second, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	require.NoError(t, err)
	require.NoError(t, processor.Process(context.Background(), record))
	root.End()
	spans := exporter.GetSpans()
	require.Len(t, spans, 3)
	require.Equal(t, "publish", spans[0].Name)
	require.Equal(t, "consume", spans[1].Name)
	require.Equal(t, spans[0].SpanContext.SpanID(), spans[1].Parent.SpanID())
}
