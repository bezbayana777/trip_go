// Package domainerror maps application errors to safe HTTP problem responses.
package domainerror

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	generated "github.com/bezbayana777/trip_go/internal/generated"
)

const invalidRequestCode = "invalid_request"

const invalidRequestType = "https://tripgo.example/problems/invalid-request"

type (
	// ValidationError identifies malformed transport input.
	ValidationError struct{ Field string }
	loggerKey       struct{}
)

// WithLogger supplies the request logger to error mapping without a global logger.
func WithLogger(ctx context.Context, logger *slog.Logger) context.Context {
	return context.WithValue(ctx, loggerKey{}, logger)
}

// ProblemContext logs internal errors using the request logger and maps them to HTTP.
func ProblemContext(ctx context.Context, err error) (int, generated.Problem) {
	code, problem := Problem(err)
	if code >= http.StatusInternalServerError {
		if logger, ok := ctx.Value(loggerKey{}).(*slog.Logger); ok && logger != nil {
			logger.ErrorContext(ctx, "HTTP operation failed", "error", err)
		}
	}
	return code, problem
}

func (e *ValidationError) Error() string { return fmt.Sprintf("invalid field: %s", e.Field) }

const invalidRequestTitle = "Invalid request"

// Problem maps application errors to safe HTTP responses.
func Problem(err error) (int, generated.Problem) {
	var fieldError *trip.ValidationError
	if errors.As(err, &fieldError) {
		return http.StatusBadRequest, generated.Problem{Type: invalidRequestType, Title: invalidRequestTitle, Status: http.StatusBadRequest, Code: invalidRequestCode, Detail: stringPointer(fieldError.Error())}
	}
	if errors.Is(err, trip.ErrInvalidRequest) {
		return http.StatusBadRequest, generated.Problem{Type: invalidRequestType, Title: invalidRequestTitle, Status: http.StatusBadRequest, Code: invalidRequestCode}
	}
	var validation *ValidationError
	if errors.As(err, &validation) {
		return http.StatusBadRequest, generated.Problem{Type: invalidRequestType, Title: invalidRequestTitle, Status: http.StatusBadRequest, Code: invalidRequestCode, Detail: stringPointer("invalid field: " + validation.Field)}
	}
	if errors.Is(err, trip.ErrInvalidPosition) {
		return http.StatusBadRequest, generated.Problem{Type: "https://tripgo.example/problems/invalid-position", Title: "Invalid position", Status: http.StatusBadRequest, Code: invalidRequestCode, Detail: stringPointer("position is invalid")}
	}
	// 1. Ошибки водителя / конфликты (409)
	if errors.Is(err, trip.ErrDriverBusy) {
		return http.StatusConflict, generated.Problem{
			Type:   "https://tripgo.example/problems/driver-busy",
			Title:  "Driver busy",
			Status: http.StatusConflict,
			Code:   "driver_busy",
			Detail: stringPointer("driver already has an active trip"),
		}
	}

	if errors.Is(err, trip.ErrTripCompleted) {
		return http.StatusConflict, generated.Problem{
			Type:   "https://tripgo.example/problems/trip-completed",
			Title:  "Trip completed",
			Status: http.StatusConflict,
			Code:   "trip_completed",
			Detail: stringPointer("trip has already been completed"),
		}
	}

	// 2. Ошибки «не найдено» (404)
	if errors.Is(err, trip.ErrTripNotFound) {
		return http.StatusNotFound, generated.Problem{
			Type:   "https://tripgo.example/problems/trip-not-found",
			Title:  "Trip not found",
			Status: http.StatusNotFound,
			Code:   "trip_not_found",
			Detail: stringPointer("trip does not exist"),
		}
	}

	// 3. Общая внутренняя ошибка по умолчанию (500)
	return http.StatusInternalServerError, generated.Problem{
		Type:   "https://tripgo.example/problems/internal-error",
		Title:  "Internal Server Error",
		Status: http.StatusInternalServerError,
		Code:   "internal_error",
		Detail: stringPointer("an unexpected error occurred"),
	}
}

func stringPointer(s string) *string { return &s }

// ProblemForInternal returns a safe internal-error response.
func ProblemForInternal() generated.Problem {
	_, problem := Problem(errors.New("internal"))
	return problem
}
