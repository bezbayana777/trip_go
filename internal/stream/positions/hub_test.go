package positions

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"go.uber.org/mock/gomock"

	domain "github.com/bezbayana777/trip_go/internal/domain/position"
	"github.com/bezbayana777/trip_go/internal/domain/trip"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }
func TestSlowSubscriberDoesNotBlockOthers(t *testing.T) {
	h, err := New(1)
	require.NoError(t, err)
	defer h.Close()
	id := uuid.New()
	slow, fast := h.Subscribe(id), h.Subscribe(id)
	h.Publish(domain.Position{ID: 1, TripID: id})
	require.Equal(t, int64(1), (<-fast.Positions()).ID)
	h.Publish(domain.Position{ID: 2, TripID: id})
	require.Equal(t, int64(2), (<-fast.Positions()).ID)
	select {
	case <-slow.Done():
	default:
		t.Fatal("slow subscriber was not closed")
	}
	require.ErrorIs(t, slow.Err(), ErrSlowSubscriber)
	h.Complete(id)
	select {
	case <-fast.Done():
	default:
		t.Fatal("finish did not close subscription")
	}
	require.Empty(t, h.subscribers)
}

func TestShutdownAndConcurrentCancellation(t *testing.T) {
	h, err := New(4)
	require.NoError(t, err)
	id := uuid.New()
	var wg sync.WaitGroup
	for range 100 {
		s := h.Subscribe(id)
		wg.Add(1)
		go func() { defer wg.Done(); h.Publish(domain.Position{TripID: id}); s.Close() }()
	}
	h.Close()
	wg.Wait()
	require.Empty(t, h.subscribers)
	select {
	case <-h.Subscribe(id).Done():
	default:
		t.Fatal("shutdown accepted a live subscription")
	}
}

func TestNotifyOnlyAfterSuccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	h, err := New(2)
	require.NoError(t, err)
	defer h.Close()
	id := uuid.New()
	sub := h.Subscribe(id)
	positions := NewMockPositionUsecase(ctrl)
	finish := NewMockFinishUsecase(ctrl)
	bad := errors.New("rollback")
	value := domain.Position{ID: 1, TripID: id}
	positions.EXPECT().Save(gomock.Any(), id, value).Return(domain.Position{}, bad)
	positions.EXPECT().Save(gomock.Any(), id, value).Return(value, nil)
	n := &PositionNotifier{Next: positions, Hub: h}
	_, err = n.Save(context.Background(), id, value)
	require.ErrorIs(t, err, bad)
	select {
	case <-sub.Positions():
		t.Fatal("rollback published a position")
	default:
	}
	_, err = n.Save(context.Background(), id, value)
	require.NoError(t, err)
	require.Equal(t, value, <-sub.Positions())
	finish.EXPECT().Execute(gomock.Any(), id).Return(nil, bad)
	finish.EXPECT().Execute(gomock.Any(), id).Return(&trip.Trip{ID: id, Status: trip.StatusCompleted}, nil)
	f := &FinishNotifier{Next: finish, Hub: h}
	_, err = f.Execute(context.Background(), id)
	require.ErrorIs(t, err, bad)
	select {
	case <-sub.Done():
		t.Fatal("failed finish closed stream")
	default:
	}
	_, err = f.Execute(context.Background(), id)
	require.NoError(t, err)
	<-sub.Done()
}
