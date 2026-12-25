package domainerror

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
)

func TestError(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code codes.Code
	}{
		{nil, codes.OK},
		{trip.ErrInvalidPosition, codes.InvalidArgument},
		{trip.ErrTripNotFound, codes.NotFound},
		{trip.ErrTripCompleted, codes.FailedPrecondition},
		{trip.ErrDriverBusy, codes.AlreadyExists},
		{context.Canceled, codes.Canceled},
		{context.DeadlineExceeded, codes.DeadlineExceeded},
		{errors.New("secret database details"), codes.Internal},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			err := tc.err
			if err != nil {
				err = fmt.Errorf("operation: %w", err)
			}
			got := Error(err)
			require.Equal(t, tc.code, status.Code(got))
			if got != nil {
				require.NotContains(t, got.Error(), "secret")
			}
		})
	}
}

func TestInternalCauseIsPreservedOnlyOnServer(t *testing.T) {
	cause := errors.New("private SQL details")
	err := Error(fmt.Errorf("save trip: %w", cause))
	require.ErrorIs(t, err, cause)
	require.Equal(t, codes.Internal, status.Code(err))
	require.Equal(t, "internal server error", status.Convert(err).Message())
	require.NotContains(t, err.Error(), "private")
}
