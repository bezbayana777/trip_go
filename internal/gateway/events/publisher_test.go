package events

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/mock/gomock"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
)

func TestCompletion(t *testing.T) {
	for _, failed := range []bool{false, true} {
		t.Run(map[bool]string{false: "publish", true: "broker_down"}[failed], func(t *testing.T) {
			ctrl := gomock.NewController(t)
			next := NewMockFinisher(ctrl)
			publisher := NewMockPublisher(ctrl)
			now := time.Now()
			value := &trip.Trip{ID: uuid.New(), UserID: uuid.New(), DriverID: uuid.New(), Price: 1450, Status: trip.StatusCompleted, StartedAt: now.Add(-time.Minute), FinishedAt: &now}
			next.EXPECT().Execute(gomock.Any(), value.ID).Return(value, nil)
			publisher.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, r *kgo.Record) error {
				require.Equal(t, "trip.events.v1", r.Topic)
				require.Equal(t, value.ID.String(), string(r.Key))
				var event TripCompletedEvent
				require.NoError(t, json.Unmarshal(r.Value, &event))
				require.NotEqual(t, uuid.Nil, event.EventID)
				require.Equal(t, value.Price, event.Price)
				require.True(t, event.FinishedAt.Equal(now))
				headers := map[string]string{}
				for _, h := range r.Headers {
					headers[h.Key] = string(h.Value)
				}
				require.Equal(t, event.EventID.String(), headers["event_id"])
				require.Equal(t, "trip.completed", headers["event_type"])
				require.Equal(t, "application/json", headers["content-type"])
				if failed {
					return errors.New("broker unavailable")
				}
				return nil
			})
			uc, err := New(next, publisher, "trip.events.v1", slog.New(slog.NewJSONHandler(io.Discard, nil)))
			require.NoError(t, err)
			got, err := uc.Execute(context.Background(), value.ID)
			require.NoError(t, err)
			require.Same(t, value, got)
		})
	}
}

func TestPublishSurvivesRequestCancellation(t *testing.T) {
	ctrl := gomock.NewController(t)
	next := NewMockFinisher(ctrl)
	publisher := NewMockPublisher(ctrl)
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
	ctx, cancel := context.WithCancel(trace.ContextWithSpanContext(context.Background(), sc))
	defer cancel()
	now := time.Now()
	value := &trip.Trip{ID: uuid.New(), FinishedAt: &now}
	next.EXPECT().Execute(ctx, value.ID).DoAndReturn(func(context.Context, uuid.UUID) (*trip.Trip, error) { cancel(); return value, nil })
	publisher.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ *kgo.Record) error {
		require.NoError(t, ctx.Err())
		require.Nil(t, ctx.Done())
		require.Equal(t, sc, trace.SpanContextFromContext(ctx))
		return nil
	})
	uc, err := New(next, publisher, "events", slog.New(slog.NewJSONHandler(io.Discard, nil)))
	require.NoError(t, err)
	_, err = uc.Execute(ctx, value.ID)
	require.NoError(t, err)
}
