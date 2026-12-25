package command

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	"github.com/bezbayana777/trip_go/internal/model"
)

func TestCommandAtomicityAndDuplicate(t *testing.T) {
	for _, tc := range []struct {
		name            string
		duplicate, fail bool
	}{{"create", false, false}, {"duplicate", true, false}, {"rollback", false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			inbox := NewMockInbox(ctrl)
			creator := NewMockCreator(ctrl)
			tx := NewMockTxManager(ctrl)
			id := uuid.New()
			value := &trip.Trip{ID: uuid.New()}
			type txKey struct{}
			txctx := context.WithValue(context.Background(), txKey{}, true)
			tx.EXPECT().Do(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, fn func(context.Context) error) error { return fn(txctx) })
			inbox.EXPECT().Exists(txctx, id).Return(tc.duplicate, nil)
			if !tc.duplicate {
				creator.EXPECT().Execute(txctx, gomock.Any()).Return(value, nil)
				var err error
				if tc.fail {
					err = errors.New("inbox write failed")
				}
				inbox.EXPECT().Insert(txctx, id, value.ID).Return(err)
			}
			uc := New(inbox, creator, tx, nil, slog.New(slog.NewJSONHandler(io.Discard, nil)))
			duplicate, err := uc.Execute(context.Background(), id, model.CreateTripDTO{})
			if tc.fail {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.duplicate, duplicate)
			}
		})
	}
}
