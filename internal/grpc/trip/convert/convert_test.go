package convert

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	pb "github.com/bezbayana777/trip_go/internal/generated/trip/v1"
)

func TestTimesAndNil(t *testing.T) {
	require.Nil(t, Trip(nil))
	require.Nil(t, Timestamp(time.Time{}))
	require.True(t, Time(nil).IsZero())
	now := time.Now().UTC()
	require.True(t, Time(Timestamp(now)).Equal(now))
	out := Trip(&trip.Trip{ID: uuid.New(), StartedAt: now, FinishedAt: &now, LastPositionAt: &now, Status: trip.StatusCompleted})
	require.Equal(t, pb.TripStatus_TRIP_STATUS_COMPLETED, out.Status)
	require.True(t, out.FinishedAt.AsTime().Equal(now))
	require.True(t, out.LastPositionAt.AsTime().Equal(now))
	empty := Trip(&trip.Trip{})
	require.Nil(t, empty.StartedAt)
	require.Nil(t, empty.FinishedAt)
	require.Nil(t, empty.LastPositionAt)
}

func TestCreate(t *testing.T) {
	request := &pb.CreateTripRequest{UserId: uuid.NewString(), DriverId: uuid.NewString(), StartPoint: &pb.Coordinates{Latitude: 59, Longitude: 30}, EndPoint: &pb.Coordinates{}, Price: 1450}
	dto, err := Create(request)
	require.NoError(t, err)
	require.Equal(t, request.UserId, dto.UserID.String())
	require.Equal(t, request.StartPoint.Latitude, dto.StartPoint.Latitude)
	require.Equal(t, request.Price, dto.Price)
	request.StartPoint.Latitude = 91
	_, err = Create(request)
	require.Error(t, err)
	_, _, err = PositionInput(&pb.AddPositionRequest{TripId: uuid.NewString(), Coordinates: &pb.Coordinates{}, RecordedAt: &timestamppb.Timestamp{Seconds: 1 << 62}})
	require.Error(t, err)
}
