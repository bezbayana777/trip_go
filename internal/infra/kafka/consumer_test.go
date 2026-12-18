package kafka

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"

	"github.com/bezbayana777/trip_go/internal/consumer/tripcommands"
	"github.com/bezbayana777/trip_go/internal/domain/trip"
)

func TestDLQThenNextMessage(t *testing.T) {
	ctrl := gomock.NewController(t)
	handler := NewMockCommandHandler(ctrl)
	publisher := NewMockRecordPublisher(ctrl)
	committer := NewMockCommitter(ctrl)
	bad := &kgo.Record{Topic: "trip.commands.v1", Partition: 2, Offset: 10, Key: []byte("driver"), Value: []byte("invalid"), Headers: []kgo.RecordHeader{{Key: "custom", Value: []byte("kept")}}}
	good := &kgo.Record{Topic: bad.Topic, Partition: 2, Offset: 11, Key: []byte("driver"), Value: []byte("valid")}
	gomock.InOrder(
		handler.EXPECT().Handle(gomock.Any(), bad.Key, bad.Value).Return(false, errors.New("invalid JSON")),
		publisher.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, r *kgo.Record) error {
			require.Equal(t, "trip.commands.v1.dlq", r.Topic)
			require.Equal(t, bad.Value, r.Value)
			require.Equal(t, bad.Key, r.Key)
			headers := map[string]string{}
			for _, h := range r.Headers {
				headers[h.Key] = string(h.Value)
			}
			require.Equal(t, "kept", headers["custom"])
			require.Equal(t, "2", headers["dlq.original_partition"])
			require.Equal(t, "10", headers["dlq.original_offset"])
			require.Equal(t, bad.Topic, headers["dlq.original_topic"])
			for _, key := range []string{"dlq.reason", "dlq.error", "dlq.occurred_at"} {
				require.NotEmpty(t, headers[key])
			}
			return nil
		}),
		committer.EXPECT().CommitRecords(gomock.Any(), bad).Return(nil),
		handler.EXPECT().Handle(gomock.Any(), good.Key, good.Value).Return(false, nil),
		committer.EXPECT().CommitRecords(gomock.Any(), good).Return(nil),
	)
	p, err := NewProcessor(handler, publisher, committer, "trip.commands.v1.dlq", time.Second, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	require.NoError(t, err)
	require.NoError(t, p.Process(context.Background(), bad))
	require.NoError(t, p.Process(context.Background(), good))
}

func TestDLQReasons(t *testing.T) {
	for _, tc := range []struct {
		err    error
		reason string
	}{{tripcommands.ErrDecode, "decode_error"}, {trip.ErrInvalidRequest, "invalid_request"}, {trip.ErrDriverBusy, "driver_busy"}, {errors.New("database down"), "processing_failed"}} {
		t.Run(tc.reason, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			handler := NewMockCommandHandler(ctrl)
			publisher := NewMockRecordPublisher(ctrl)
			committer := NewMockCommitter(ctrl)
			handler.EXPECT().Handle(gomock.Any(), gomock.Any(), gomock.Any()).Return(false, fmt.Errorf("process: %w", tc.err))
			publisher.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, r *kgo.Record) error {
				for _, h := range r.Headers {
					if h.Key == "dlq.reason" {
						require.Equal(t, tc.reason, string(h.Value))
						return nil
					}
				}
				t.Fatal("missing reason")
				return nil
			})
			committer.EXPECT().CommitRecords(gomock.Any(), gomock.Any()).Return(nil)
			p, err := NewProcessor(handler, publisher, committer, "dlq", time.Second, slog.New(slog.NewJSONHandler(io.Discard, nil)))
			require.NoError(t, err)
			require.NoError(t, p.Process(context.Background(), &kgo.Record{}))
		})
	}
}

func TestRetryBackoffHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.False(t, waitRetry(ctx, time.Hour))
	require.True(t, waitRetry(context.Background(), 0))
}

func TestDLQFailureDoesNotCommit(t *testing.T) {
	ctrl := gomock.NewController(t)
	handler := NewMockCommandHandler(ctrl)
	publisher := NewMockRecordPublisher(ctrl)
	committer := NewMockCommitter(ctrl)
	handler.EXPECT().Handle(gomock.Any(), gomock.Any(), gomock.Any()).Return(false, errors.New("bad message"))
	publisher.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(errors.New("broker down"))
	p, err := NewProcessor(handler, publisher, committer, "dlq", time.Second, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	require.NoError(t, err)
	require.Error(t, p.Process(context.Background(), &kgo.Record{}))
}
