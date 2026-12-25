//go:build integration

package kafka_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/joho/godotenv"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"

	"github.com/bezbayana777/trip_go/internal/consumer/tripcommands"
	"github.com/bezbayana777/trip_go/internal/db"
	"github.com/bezbayana777/trip_go/internal/infra/kafka"
	"github.com/bezbayana777/trip_go/internal/infra/postgres"
	"github.com/bezbayana777/trip_go/internal/infra/telemetry"
	"github.com/bezbayana777/trip_go/internal/repository/commands"
	triprepo "github.com/bezbayana777/trip_go/internal/repository/trip"
	"github.com/bezbayana777/trip_go/internal/usecase/trip/command"
	"github.com/bezbayana777/trip_go/internal/usecase/trip/create"
)

// TestRealCommandInbox uses the course environment, with an isolated group and UUIDs.
func TestRealCommandInbox(t *testing.T) {
	_ = godotenv.Load("../../../.env")
	if os.Getenv("BROKER_BROKERS") == "" || os.Getenv("DATABASE_URL") == "" {
		t.Skip("course broker and database required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	var cleanupTelemetry func(context.Context) error
	if endpoint := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"); endpoint != "" {
		cleanup, err := telemetry.Init(ctx, endpoint)
		require.NoError(t, err)
		cleanupTelemetry = cleanup
	}
	ctx, root := otel.Tracer("trip-service/integration").Start(ctx, "lab04 command demonstration")

	pool, err := db.NewPool(ctx)
	require.NoError(t, err)
	telemetry.SetActiveTripsProvider(triprepo.New(pool).CountActiveTrips)
	defer pool.Close()
	defer func() {
		root.End()
		if cleanupTelemetry != nil {
			flushCtx, cancelFlush := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancelFlush()
			require.NoError(t, cleanupTelemetry(flushCtx))
		}
	}()
	producer, err := kafka.NewProducer(strings.Split(os.Getenv("BROKER_BROKERS"), ","), 3*time.Second)
	require.NoError(t, err)
	defer producer.Close()
	publisher, err := kafka.NewPublisher(producer, 3*time.Second)
	require.NoError(t, err)
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	tx := postgres.NewTxManager(pool)
	uc := command.New(commands.New(), create.New(triprepo.New(pool), tx, nil, nil), tx, nil, logger)
	group := "trip-service-test-" + uuid.NewString()
	topic := "trip.commands.test." + uuid.NewString()
	dlq := topic + ".dlq"
	admin := kadm.NewClient(producer)
	created, err := admin.CreateTopics(ctx, 3, 1, nil, topic, dlq)
	require.NoError(t, err)
	require.NoError(t, created.Error())
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		_, _ = admin.DeleteTopics(cleanupCtx, topic, dlq)
		_, _ = admin.DeleteGroups(cleanupCtx, group)
	}()
	consumer, err := kafka.NewConsumer(strings.Split(os.Getenv("BROKER_BROKERS"), ","), topic, group, dlq, 2, 3*time.Second, tripcommands.New(uc), publisher, logger, kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()))
	require.NoError(t, err)
	runctx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); consumer.Run(runctx) }()
	defer func() {
		stop()
		select {
		case <-done:
		case <-ctx.Done():
			t.Error("consumer did not stop")
		}
	}()
	readyTicker := time.NewTicker(100 * time.Millisecond)
	defer readyTicker.Stop()
	waiting := true
	for waiting {
		select {
		case <-ctx.Done():
			t.Fatal("consumer did not join group")
		case <-readyTicker.C:
		}
		groups, e := admin.DescribeGroups(ctx, group)
		if e == nil {
			g, ok := groups[group]
			if ok && g.State == "Stable" {
				waiting = false
			}
		}
	}
	id, user, driver := uuid.New(), uuid.New(), uuid.New()
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cleanupCancel()
		_, _ = pool.Exec(cleanupCtx, "DELETE FROM trips WHERE driver_id=$1", driver)
	}()
	body, err := json.Marshal(map[string]any{"command_id": id, "user_id": user, "driver_id": driver, "start_point": map[string]float64{"latitude": 59, "longitude": 30}, "end_point": map[string]float64{"latitude": 59, "longitude": 31}, "price": 1450, "issued_at": time.Now().UTC()})
	require.NoError(t, err)
	// Produce twice before waiting: the consumer must create just one trip.
	var lastRecord *kgo.Record
	for range 2 {
		lastRecord = &kgo.Record{Topic: topic, Key: []byte(driver.String()), Value: body}
		require.NoError(t, publisher.Publish(ctx, lastRecord))
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			t.Fatal("command/inbox processing did not finish within deadline")
		case <-ticker.C:
		}
		var count int
		require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM processed_commands WHERE command_id=$1", id).Scan(&count))
		if count != 1 {
			continue
		}
		offsets, err := admin.FetchOffsets(ctx, group)
		if err != nil {
			continue
		}
		offset, ok := offsets.Lookup(topic, lastRecord.Partition)
		if !ok || offset.Err != nil || offset.At < lastRecord.Offset+1 {
			continue
		}
		require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM trips WHERE driver_id=$1", driver).Scan(&count))
		require.Equal(t, 1, count)
		break
	}
	// A malformed message must appear unchanged in DLQ with source coordinates.
	bad := []byte(`{"command_id":"invalid","lab04_test":true}`)
	reader, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(os.Getenv("BROKER_BROKERS"), ",")...), kgo.ConsumeTopics(dlq), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	defer reader.Close()
	require.NoError(t, publisher.Publish(ctx, &kgo.Record{Topic: topic, Key: []byte(driver.String()), Value: bad}))
	for {
		fetches := reader.PollFetches(ctx)
		require.NoError(t, ctx.Err())
		found := false
		fetches.EachRecord(func(r *kgo.Record) {
			if string(r.Key) != driver.String() || string(r.Value) != string(bad) {
				return
			}
			headers := map[string]string{}
			for _, h := range r.Headers {
				headers[h.Key] = string(h.Value)
			}
			for _, key := range []string{"dlq.reason", "dlq.error", "dlq.original_topic", "dlq.original_partition", "dlq.original_offset", "dlq.occurred_at", "traceparent"} {
				require.NotEmpty(t, headers[key])
			}
			require.Equal(t, topic, headers["dlq.original_topic"])
			found = true
		})
		if found {
			break
		}
	}
}
