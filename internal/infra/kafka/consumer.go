package kafka

import (
	"context"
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
)

//go:generate go tool mockgen -source=consumer.go -destination=consumer_mocks_test.go -package=kafka
type CommandHandler interface {
	Handle(context.Context, []byte, []byte) (bool, error)
}
type RecordPublisher interface {
	Publish(context.Context, *kgo.Record) error
}
type Committer interface {
	CommitRecords(context.Context, ...*kgo.Record) error
}
type Processor struct {
	handler   CommandHandler
	publisher RecordPublisher
	committer Committer
	dlq       string
	logger    *slog.Logger
	timeout   time.Duration
	consumed  metric.Int64Counter
}

func NewProcessor(h CommandHandler, p RecordPublisher, c Committer, dlq string, timeout time.Duration, logger *slog.Logger) (*Processor, error) {
	counter, err := otel.Meter("trip-service/kafka").Int64Counter("tripgo.commands.consumed", metric.WithUnit("{command}"))
	if err != nil {
		return nil, err
	}
	return &Processor{handler: h, publisher: p, committer: c, dlq: dlq, timeout: timeout, logger: logger, consumed: counter}, nil
}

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
		p.logger.ErrorContext(ctx, "command sent to DLQ", "reason", "processing_failed", "error", err, "topic", r.Topic, "partition", r.Partition, "offset", r.Offset)
		// Preserve key, payload and original headers. Publish makes its own copy of tracing headers.
		dead := &kgo.Record{Topic: p.dlq, Key: append([]byte(nil), r.Key...), Value: append([]byte(nil), r.Value...), Headers: append([]kgo.RecordHeader(nil), r.Headers...)}
		for key, value := range map[string]string{"dlq.reason": "processing_failed", "dlq.error": err.Error(), "dlq.original_topic": r.Topic, "dlq.original_partition": strconv.Itoa(int(r.Partition)), "dlq.original_offset": strconv.FormatInt(r.Offset, 10), "dlq.occurred_at": time.Now().UTC().Format(time.RFC3339Nano)} {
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

type Consumer struct {
	client       *kgo.Client
	processor    *Processor
	parallel     int
	logger       *slog.Logger
	registration metric.Registration
}

func NewConsumer(brokers []string, topic, group, dlq string, parallel int, timeout time.Duration, h CommandHandler, p RecordPublisher, logger *slog.Logger, extra ...kgo.Opt) (*Consumer, error) {
	if parallel < 1 || timeout <= 0 {
		return nil, fmt.Errorf("positive consumer concurrency and timeout required")
	}
	options := []kgo.Opt{kgo.SeedBrokers(brokers...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.RebalanceTimeout(10 * timeout), kgo.FetchMaxWait(timeout)}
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
	return &Consumer{client: client, processor: processor, parallel: parallel, logger: logger, registration: registration}, nil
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
						c.logger.ErrorContext(ctx, "command delivery incomplete", "error", err)
						c.client.SetOffsets(map[string]map[int32]kgo.EpochOffset{record.Topic: {record.Partition: {Epoch: -1, Offset: record.Offset}}})
						return
					}
				}
			}()
		})
		wg.Wait()
		c.client.AllowRebalance()
	}
}
