// Package finish provides finish components.
package finish

import (
	"context"

	"github.com/google/uuid"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
)

// Usecase specifies the application operation needed by the HTTP handler.
//
//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
type Usecase interface {
	Execute(ctx context.Context, id uuid.UUID) (*trip.Trip, error)
}
