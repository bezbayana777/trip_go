// Package events publishes trip completion events after commit.
package events

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
)

// Publisher delivers an event record to Kafka.
//
//go:generate go tool mockgen -source=publisher.go -destination=mocks_test.go -package=events
type Publisher interface {
	Publish(context.Context, *kgo.Record) error
}

// Finisher completes a trip through the application usecase.
type Finisher interface {
	Execute(context.Context, uuid.UUID) (*trip.Trip, error)
}

// Completion publishes a completion event after the trip is committed.
type Completion struct {
	next      Finisher
	publisher Publisher
	topic     string
	logger    *slog.Logger
	counter   metric.Int64Counter
}

// TripCompletedEvent represents the trip.completed JSON event contract.
type TripCompletedEvent struct {
	EventID    uuid.UUID `json:"event_id"`
	EventType  string    `json:"event_type"`
	TripID     uuid.UUID `json:"trip_id"`
	UserID     uuid.UUID `json:"user_id"`
	DriverID   uuid.UUID `json:"driver_id"`
	Price      int64     `json:"price"`
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OccurredAt time.Time `json:"occurred_at"`
}

// New constructs the completion decorator and validates its dependencies.
func New(next Finisher, publisher Publisher, topic string, logger *slog.Logger) (*Completion, error) {
	counter, err := otel.Meter("trip-service/events").Int64Counter("tripgo.events.published", metric.WithUnit("{event}"))
	if err != nil {
		return nil, err
	}
	return &Completion{next: next, publisher: publisher, topic: topic, logger: logger, counter: counter}, nil
}

// Record encodes a completion event with its key and contract headers.
func Record(topic string, t *trip.Trip, now time.Time) (*kgo.Record, error) {
	event := TripCompletedEvent{EventID: uuid.New(), EventType: "trip.completed", TripID: t.ID, UserID: t.UserID, DriverID: t.DriverID, Price: t.Price, StartedAt: t.StartedAt.UTC(), FinishedAt: t.FinishedAt.UTC(), OccurredAt: now.UTC()}
	body, err := json.Marshal(event)
	if err != nil {
		return nil, err
	}
	return &kgo.Record{Topic: topic, Key: []byte(t.ID.String()), Value: body, Headers: []kgo.RecordHeader{{Key: "event_type", Value: []byte(event.EventType)}, {Key: "event_id", Value: []byte(event.EventID.String())}, {Key: "content-type", Value: []byte("application/json")}}}, nil
}

// Execute publishes after the database commit. A failed publish cannot undo completion.
func (c *Completion) Execute(ctx context.Context, id uuid.UUID) (*trip.Trip, error) {
	completed, err := c.next.Execute(ctx, id)
	if err != nil {
		return nil, err
	}
	record, err := Record(c.topic, completed, time.Now())
	if err == nil {
		err = c.publisher.Publish(context.WithoutCancel(ctx), record)
	}
	result := "ok"
	if err != nil {
		result = "error"
		c.logger.ErrorContext(ctx, "trip completion event lost", "trip_id", id.String(), "error", err)
	}
	c.counter.Add(ctx, 1, metric.WithAttributes(attribute.String("event_type", "trip.completed"), attribute.String("result", result)))
	return completed, nil
}
