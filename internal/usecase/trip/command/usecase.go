// Package command deduplicates create-trip commands through an inbox.
package command

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/metric"

	"github.com/bezbayana777/trip_go/internal/domain/trip"
	"github.com/bezbayana777/trip_go/internal/model"
)

// Inbox tracks processed command identifiers in the current transaction.
//
//go:generate go tool mockgen -source=usecase.go -destination=mocks_test.go -package=command
type Inbox interface {
	Exists(context.Context, uuid.UUID) (bool, error)
	Insert(context.Context, uuid.UUID, uuid.UUID) error
}

// Creator creates a trip through the shared application operation.
type Creator interface {
	Execute(context.Context, model.CreateTripDTO) (*trip.Trip, error)
}

// TxManager atomically commits a trip and its processed command identifier.
type TxManager interface {
	Do(context.Context, func(context.Context) error) error
}

// Usecase deduplicates commands and creates trips within an inbox transaction.
type Usecase struct {
	inbox   Inbox
	create  Creator
	tx      TxManager
	created metric.Int64Counter
	logger  *slog.Logger
}

// New constructs the command usecase with inbox, creation and transaction dependencies.
func New(inbox Inbox, create Creator, tx TxManager, created metric.Int64Counter, logger *slog.Logger) *Usecase {
	return &Usecase{inbox: inbox, create: create, tx: tx, created: created, logger: logger}
}

// Execute creates a trip once per command and reports duplicate delivery.
func (u *Usecase) Execute(ctx context.Context, id uuid.UUID, dto model.CreateTripDTO) (bool, error) {
	duplicate := false
	var t *trip.Trip
	err := u.tx.Do(ctx, func(ctx context.Context) error {
		var err error
		duplicate, err = u.inbox.Exists(ctx, id)
		if err != nil || duplicate {
			return err
		}
		t, err = u.create.Execute(ctx, dto)
		if err != nil {
			return err
		}
		return u.inbox.Insert(ctx, id, t.ID)
	})
	if err != nil {
		return false, fmt.Errorf("process command: %w", err)
	}
	if !duplicate {
		if u.created != nil {
			u.created.Add(ctx, 1)
		}
		u.logger.InfoContext(ctx, "trip created", "trip_id", t.ID.String())
	}
	return duplicate, nil
}
