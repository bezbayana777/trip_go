package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Producer provides synchronous Kafka record delivery.
//
//go:generate go tool mockgen -source=publisher.go -destination=mocks_test.go -package=kafka
type Producer interface {
	ProduceSync(context.Context, ...*kgo.Record) kgo.ProduceResults
}

// Publisher publishes Kafka records with metrics and trace propagation.
type Publisher struct {
	producer Producer
	timeout  time.Duration
	duration metric.Float64Histogram
}

// NewPublisher constructs an instrumented publisher with a delivery timeout.
func NewPublisher(producer Producer, timeout time.Duration) (*Publisher, error) {
	if timeout <= 0 {
		return nil, fmt.Errorf("positive broker timeout required")
	}
	duration, err := otel.Meter("trip-service/kafka").Float64Histogram("messaging.publish.duration", metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	return &Publisher{producer: producer, timeout: timeout, duration: duration}, nil
}

// NewProducer creates a Kafka producer with the configured brokers and timeout.
func NewProducer(brokers []string, timeout time.Duration) (*kgo.Client, error) {
	return kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordDeliveryTimeout(timeout), kgo.ProduceRequestTimeout(timeout), kgo.RequestRetries(0))
}

// Publish publishes a record and injects its tracing headers.
func (p *Publisher) Publish(ctx context.Context, record *kgo.Record) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	ctx, span := otel.Tracer("trip-service/kafka").Start(ctx, "publish", trace.WithSpanKind(trace.SpanKindProducer), trace.WithAttributes(attribute.String("messaging.destination.name", record.Topic)))
	defer span.End()
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	headers := record.Headers[:0]
	for _, h := range record.Headers {
		if h.Key != "traceparent" && h.Key != "tracestate" {
			headers = append(headers, h)
		}
	}
	record.Headers = headers
	for key, value := range carrier {
		record.Headers = append(record.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
	}
	started := time.Now()
	err := p.producer.ProduceSync(ctx, record).FirstErr()
	p.duration.Record(ctx, time.Since(started).Seconds(), metric.WithAttributes(attribute.String("messaging.destination.name", record.Topic)))
	if err != nil {
		span.RecordError(err)
		return fmt.Errorf("publish to %s: %w", record.Topic, err)
	}
	return nil
}
