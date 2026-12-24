// Package create provides create components.
package create

import (
	"context"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	"github.com/bezbayana777/trip_go/internal/model"
)

// Usecase specifies the application operation needed by the HTTP handler.
//
//go:generate go tool mockgen -source ${GOFILE} -destination mocks_test.go -package ${GOPACKAGE}_test
type Usecase interface {
	Execute(ctx context.Context, dto model.CreateTripDTO) (*trip.Trip, error)
}
