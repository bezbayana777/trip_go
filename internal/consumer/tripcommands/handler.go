// Package tripcommands decodes and validates Kafka trip commands.
package tripcommands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	"github.com/bezbayana777/trip_go/internal/model"
)

// Usecase processes a command through the transactional inbox.
//
//go:generate go tool mockgen -source=handler.go -destination=mocks_test.go -package=tripcommands
type Usecase interface {
	Execute(context.Context, uuid.UUID, model.CreateTripDTO) (bool, error)
}

// ErrDecode identifies messages that cannot be decoded as commands.
var ErrDecode = errors.New("command decoding failed")

// Handler decodes Kafka commands and validates their required fields.
type Handler struct{ uc Usecase }

// New constructs a command handler with the application usecase.
func New(uc Usecase) *Handler { return &Handler{uc: uc} }

type coordinates struct {
	Latitude  *float64 `json:"latitude"`
	Longitude *float64 `json:"longitude"`
}

// Command represents the JSON payload of a create-trip command.
type Command struct {
	CommandID uuid.UUID    `json:"command_id"`
	UserID    uuid.UUID    `json:"user_id"`
	DriverID  uuid.UUID    `json:"driver_id"`
	Start     *coordinates `json:"start_point"`
	End       *coordinates `json:"end_point"`
	Price     *int64       `json:"price"`
	IssuedAt  time.Time    `json:"issued_at"`
}

// Handle validates the key and payload before invoking the usecase.
func (h *Handler) Handle(ctx context.Context, key, body []byte) (bool, error) {
	var c Command
	if err := json.Unmarshal(body, &c); err != nil {
		return false, fmt.Errorf("decode command: %w: %w", ErrDecode, err)
	}
	if c.CommandID == uuid.Nil || c.IssuedAt.IsZero() || c.Price == nil || c.Start == nil || c.End == nil || c.Start.Latitude == nil || c.Start.Longitude == nil || c.End.Latitude == nil || c.End.Longitude == nil {
		return false, fmt.Errorf("required command field missing: %w", trip.ErrInvalidRequest)
	}
	if string(key) != c.DriverID.String() {
		return false, fmt.Errorf("message key must be driver_id: %w", trip.ErrInvalidRequest)
	}
	dto := model.CreateTripDTO{UserID: c.UserID, DriverID: c.DriverID, Price: *c.Price, StartPoint: model.CoordinatesDTO{Latitude: *c.Start.Latitude, Longitude: *c.Start.Longitude}, EndPoint: model.CoordinatesDTO{Latitude: *c.End.Latitude, Longitude: *c.End.Longitude}}
	if err := dto.Validate(); err != nil {
		return false, err
	}
	return h.uc.Execute(ctx, c.CommandID, dto)
}
