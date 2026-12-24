package model_test

import (
	"errors"
	"math"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	"github.com/bezbayana777/trip_go/internal/model"
)

func TestCreationValidationIdentifiesField(t *testing.T) {
	for _, tc := range []struct {
		field  string
		change func(*model.CreateTripDTO)
	}{
		{"user_id", func(d *model.CreateTripDTO) { d.UserID = uuid.Nil }},
		{"driver_id", func(d *model.CreateTripDTO) { d.DriverID = uuid.Nil }},
		{"price", func(d *model.CreateTripDTO) { d.Price = -1 }},
		{"start_point.latitude", func(d *model.CreateTripDTO) { d.StartPoint.Latitude = 90.01 }},
		{"start_point.longitude", func(d *model.CreateTripDTO) { d.StartPoint.Longitude = -180.01 }},
		{"end_point.latitude", func(d *model.CreateTripDTO) { d.EndPoint.Latitude = math.NaN() }},
		{"end_point.longitude", func(d *model.CreateTripDTO) { d.EndPoint.Longitude = math.Inf(1) }},
	} {
		t.Run(tc.field, func(t *testing.T) {
			d := model.CreateTripDTO{UserID: uuid.New(), DriverID: uuid.New()}
			tc.change(&d)
			err := d.Validate()
			require.ErrorIs(t, err, trip.ErrInvalidRequest)
			var validation *trip.ValidationError
			require.True(t, errors.As(err, &validation))
			require.Equal(t, tc.field, validation.Field)
			require.NotEmpty(t, validation.Reason)
		})
	}
}

func TestCreationValidationAcceptsBoundaries(t *testing.T) {
	d := model.CreateTripDTO{
		UserID: uuid.New(), DriverID: uuid.New(),
		StartPoint: model.CoordinatesDTO{Latitude: -90, Longitude: -180},
		EndPoint:   model.CoordinatesDTO{Latitude: 90, Longitude: 180}, Price: 0,
	}
	require.NoError(t, d.Validate())
}
