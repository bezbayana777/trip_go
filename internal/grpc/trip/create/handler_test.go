package create

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	pb "github.com/bezbayana777/trip_go/internal/generated/trip/v1"
)

func TestHandle(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
	}{
		{"success", nil, codes.OK}, {"validation", trip.ErrInvalidRequest, codes.InvalidArgument}, {"not_found", trip.ErrTripNotFound, codes.NotFound}, {"completed", trip.ErrTripCompleted, codes.FailedPrecondition}, {"busy", trip.ErrDriverBusy, codes.AlreadyExists}, {"internal", errors.New("private SQL"), codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockUsecase(gomock.NewController(t))
			value := &trip.Trip{ID: uuid.New(), Status: trip.StatusActive}
			mock.EXPECT().Execute(gomock.Any(), gomock.Any()).Return(value, tc.err)
			got, err := New(mock).Handle(context.Background(), &pb.CreateTripRequest{UserId: uuid.NewString(), DriverId: uuid.NewString(), StartPoint: &pb.Coordinates{}, EndPoint: &pb.Coordinates{}, Price: 100})
			require.Equal(t, tc.code, status.Code(err))
			if tc.err == nil {
				require.NotNil(t, got)
			} else {
				require.NotContains(t, err.Error(), "private SQL")
			}
		})
	}
}

func TestMalformedRequest(t *testing.T) {
	mock := NewMockUsecase(gomock.NewController(t))
	_, err := New(mock).Handle(context.Background(), nil)
	require.Equal(t, codes.InvalidArgument, status.Code(err))
}
