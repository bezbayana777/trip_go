package tripcommands

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	"github.com/bezbayana777/trip_go/internal/model"
)

func TestCommandAndDuplicate(t *testing.T) {
	for _, duplicate := range []bool{false, true} {
		t.Run(fmt.Sprint(duplicate), func(t *testing.T) {
			uc := NewMockUsecase(gomock.NewController(t))
			id, user, driver := uuid.New(), uuid.New(), uuid.New()
			body := []byte(fmt.Sprintf(`{"command_id":%q,"user_id":%q,"driver_id":%q,"start_point":{"latitude":59,"longitude":30},"end_point":{"latitude":0,"longitude":0},"price":1450,"issued_at":"2026-08-24T12:00:00Z","future_field":true}`, id, user, driver))
			uc.EXPECT().Execute(gomock.Any(), id, gomock.Any()).DoAndReturn(func(_ context.Context, _ uuid.UUID, dto model.CreateTripDTO) (bool, error) {
				require.Equal(t, int64(1450), dto.Price)
				require.Equal(t, driver, dto.DriverID)
				return duplicate, nil
			})
			got, err := New(uc).Handle(context.Background(), []byte(driver.String()), body)
			require.NoError(t, err)
			require.Equal(t, duplicate, got)
		})
	}
}

func TestMalformedCommand(t *testing.T) {
	for _, body := range []string{`invalid`, `null`, `{}`, `{"command_id":"bad"}`, `{"price":-1}`} {
		uc := NewMockUsecase(gomock.NewController(t))
		_, err := New(uc).Handle(context.Background(), nil, []byte(body))
		require.Error(t, err)
	}
}

func TestCommandErrorKinds(t *testing.T) {
	uc := NewMockUsecase(gomock.NewController(t))
	_, err := New(uc).Handle(context.Background(), nil, []byte("not json"))
	require.ErrorIs(t, err, ErrDecode)
	_, err = New(uc).Handle(context.Background(), nil, []byte(`{}`))
	require.ErrorIs(t, err, trip.ErrInvalidRequest)
}
