// Package domainerror translates domain errors at the gRPC transport boundary.
package domainerror

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
)

// Error keeps internal details out of responses. The interceptor logs the original error.
func Error(err error) error {
	if err == nil {
		return nil
	}
	return &mappedError{cause: err, safe: status.Convert(errorStatus(err))}
}

type mappedError struct {
	cause error
	safe  *status.Status
}

func (e *mappedError) Error() string              { return e.safe.Err().Error() }
func (e *mappedError) Unwrap() error              { return e.cause }
func (e *mappedError) GRPCStatus() *status.Status { return e.safe }

func errorStatus(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, trip.ErrInvalidRequest):
		return status.Error(codes.InvalidArgument, "invalid trip request")
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "request cancelled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "deadline exceeded")
	case errors.Is(err, trip.ErrInvalidPosition):
		return status.Error(codes.InvalidArgument, "invalid position")
	case errors.Is(err, trip.ErrTripNotFound):
		return status.Error(codes.NotFound, "trip not found")
	case errors.Is(err, trip.ErrTripCompleted):
		return status.Error(codes.FailedPrecondition, "trip completed")
	case errors.Is(err, trip.ErrDriverBusy):
		return status.Error(codes.AlreadyExists, "driver busy")
	default:
		return status.Error(codes.Internal, "internal server error")
	}
}
