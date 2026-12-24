// Package kafka provides instrumented producers and command consumers.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/bezbayana777/trip_go/internal/consumer/tripcommands"
	"github.com/bezbayana777/trip_go/internal/domain/trip"
)

// CommandHandler validates and processes command records.
//
//go:generate go tool mockgen -source=consumer.go -destination=consumer_mocks_test.go -package=kafka
type CommandHandler interface {
	Handle(context.Context, []byte, []byte) (bool, error)
}

// RecordPublisher delivers records to Kafka, including the dead-letter topic.
type RecordPublisher interface {
	Publish(context.Context, *kgo.Record) error
}

// Committer commits the offsets of successfully handled records.
type Committer interface {
	CommitRecords(context.Context, ...*kgo.Record) error
}

// Processor handles one record, routes rejected input to the DLQ and commits its offset.
type Processor struct {
	handler   CommandHandler
	publisher RecordPublisher
	committer Committer
	dlq       string
	logger    *slog.Logger
	timeout   time.Duration
	consumed  metric.Int64Counter
}

// NewProcessor creates a record processor with its dependencies and timeout.
func NewProcessor(h CommandHandler, p RecordPublisher, c Committer, dlq string, timeout time.Duration, logger *slog.Logger) (*Processor, error) {
	counter, err := otel.Meter("trip-service/kafka").Int64Counter("tripgo.commands.consumed", metric.WithUnit("{command}"))
	if err != nil {
		return nil, err
	}
	return &Processor{handler: h, publisher: p, committer: c, dlq: dlq, timeout: timeout, logger: logger, consumed: counter}, nil
}

// Process processes a command or delivers it to the DLQ before committing.
func (p *Processor) Process(ctx context.Context, r *kgo.Record) error {
	carrier := propagation.MapCarrier{}
	for _, h := range r.Headers {
		carrier[h.Key] = string(h.Value)
	}
	ctx = propagation.TraceContext{}.Extract(ctx, carrier)
	ctx, span := otel.Tracer("trip-service/kafka").Start(ctx, "consume", trace.WithSpanKind(trace.SpanKindConsumer), trace.WithAttributes(attribute.String("messaging.destination.name", r.Topic)))
	defer span.End()
	handlingCtx, cancelHandling := context.WithTimeout(ctx, p.timeout)
	duplicate, err := p.handler.Handle(handlingCtx, r.Key, r.Value)
	cancelHandling()
	result := "ok"
	if duplicate {
		result = "duplicate"
	}
	if err != nil {
		span.RecordError(err)
		reason := dlqReason(err)
		p.logger.ErrorContext(ctx, "command sent to DLQ", "reason", reason, "error", err, "topic", r.Topic, "partition", r.Partition, "offset", r.Offset)
		// Preserve key, payload and original headers. Publish makes its own copy of tracing headers.
		dead := &kgo.Record{Topic: p.dlq, Key: append([]byte(nil), r.Key...), Value: append([]byte(nil), r.Value...), Headers: append([]kgo.RecordHeader(nil), r.Headers...)}
		for key, value := range map[string]string{"dlq.reason": reason, "dlq.error": err.Error(), "dlq.original_topic": r.Topic, "dlq.original_partition": strconv.Itoa(int(r.Partition)), "dlq.original_offset": strconv.FormatInt(r.Offset, 10), "dlq.occurred_at": time.Now().UTC().Format(time.RFC3339Nano)} {
			dead.Headers = append(dead.Headers, kgo.RecordHeader{Key: key, Value: []byte(value)})
		}
		if err := p.publisher.Publish(ctx, dead); err != nil {
			return fmt.Errorf("DLQ delivery failed: %w", err)
		}
		result = "dlq"
	}
	p.consumed.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
	commitCtx, cancelCommit := context.WithTimeout(ctx, p.timeout)
	defer cancelCommit()
	if err := p.committer.CommitRecords(commitCtx, r); err != nil {
		return fmt.Errorf("commit command offset: %w", err)
	}
	return nil
}

// Consumer polls Kafka and coordinates concurrent record processing.
type Consumer struct {
	client       *kgo.Client
	processor    *Processor
	parallel     int
	backoff      time.Duration
	logger       *slog.Logger
	registration metric.Registration
}

// NewConsumer creates a consumer with explicit offset commits and bounded concurrency.
func NewConsumer(brokers []string, topic, group, dlq string, parallel int, timeout time.Duration, h CommandHandler, p RecordPublisher, logger *slog.Logger, extra ...kgo.Opt) (*Consumer, error) {
	if parallel < 1 || timeout <= 0 {
		return nil, fmt.Errorf("positive consumer concurrency and timeout required")
	}
	options := make([]kgo.Opt, 0, 8+len(extra))
	options = append(options,
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.RebalanceTimeout(10*timeout),
		kgo.FetchMaxWait(timeout),
	)
	options = append(options, extra...)
	client, err := kgo.NewClient(options...)
	if err != nil {
		return nil, err
	}
	processor, err := NewProcessor(h, p, client, dlq, timeout, logger)
	if err != nil {
		client.Close()
		return nil, err
	}
	meter := otel.Meter("trip-service/kafka")
	gauge, err := meter.Int64ObservableGauge("tripgo.consumer.lag", metric.WithUnit("{message}"))
	if err != nil {
		client.Close()
		return nil, err
	}
	admin := kadm.NewClient(client)
	registration, err := meter.RegisterCallback(func(ctx context.Context, observer metric.Observer) error {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		lags, err := admin.Lag(ctx, group)
		if err != nil {
			return err
		}
		if err := lags.Error(); err != nil {
			return err
		}
		observer.ObserveInt64(gauge, lags[group].Lag.Total())
		return nil
	}, gauge)
	if err != nil {
		client.Close()
		return nil, err
	}
	return &Consumer{client: client, processor: processor, parallel: parallel, backoff: timeout, logger: logger, registration: registration}, nil
}

// Run finishes the current bounded batch before closing the client on cancellation.
func (c *Consumer) Run(ctx context.Context) {
	c.logger.InfoContext(ctx, "command consumer started")
	defer c.logger.InfoContext(ctx, "command consumer stopped")
	defer c.client.Close()
	defer func() { _ = c.registration.Unregister() }()
	for ctx.Err() == nil {
		fetches := c.client.PollRecords(ctx, c.parallel)
		if ctx.Err() != nil {
			c.client.AllowRebalance()
			return
		}
		for _, err := range fetches.Errors() {
			c.logger.WarnContext(ctx, "Kafka fetch failed", "error", err.Err)
		}
		retry := make(chan *kgo.Record, c.parallel)
		var wg sync.WaitGroup
		slots := make(chan struct{}, c.parallel)
		fetches.EachPartition(func(partition kgo.FetchTopicPartition) {
			slots <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-slots }()
				for _, record := range partition.Records {
					if err := c.processor.Process(context.WithoutCancel(ctx), record); err != nil {
						c.logger.ErrorContext(ctx, "command delivery incomplete", "error", err, "topic", record.Topic, "partition", record.Partition, "offset", record.Offset)
						retry <- record
						return
					}
				}
			}()
		})
		wg.Wait()
		close(retry)
		offsets := make(map[string]map[int32]kgo.EpochOffset)
		for record := range retry {
			if offsets[record.Topic] == nil {
				offsets[record.Topic] = make(map[int32]kgo.EpochOffset)
			}
			offsets[record.Topic][record.Partition] = kgo.EpochOffset{Epoch: -1, Offset: record.Offset}
		}
		if len(offsets) > 0 {
			c.client.SetOffsets(offsets)
		}
		c.client.AllowRebalance()
		if len(offsets) > 0 && !waitRetry(ctx, c.backoff) {
			return
		}
	}
}

func dlqReason(err error) string {
	switch {
	case errors.Is(err, tripcommands.ErrDecode):
		return "decode_error"
	case errors.Is(err, trip.ErrInvalidRequest):
		return "invalid_request"
	case errors.Is(err, trip.ErrDriverBusy):
		return "driver_busy"
	default:
		return "processing_failed"
	}
}

// SetRetryBackoff must be called before Run.
func (c *Consumer) SetRetryBackoff(delay time.Duration) error {
	if delay <= 0 {
		return fmt.Errorf("consumer retry backoff must be positive")
	}
	c.backoff = delay
	return nil
}

func waitRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
