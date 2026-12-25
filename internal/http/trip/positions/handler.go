// Package positions adapts position saving and route lookup to HTTP.
package positions

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	domain "github.com/bezbayana777/trip_go/internal/domain/position"
	api "github.com/bezbayana777/trip_go/internal/generated"
	"github.com/bezbayana777/trip_go/internal/http/domainerror"
)

// Usecase provides position saving and route lookup for HTTP.
type Usecase interface {
	Save(context.Context, uuid.UUID, domain.Position) (domain.Position, error)
	List(context.Context, uuid.UUID) ([]domain.Position, error)
}

// Handler adapts position operations to the HTTP contract.
type Handler struct{ uc Usecase }

// New constructs the position handler with its application usecase.
func New(uc Usecase) *Handler { return &Handler{uc: uc} }

func problem(w http.ResponseWriter, r *http.Request, err error) {
	code, p := domainerror.ProblemContext(r.Context(), err)
	p.Instance = &r.URL.Path
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(p)
}

func response(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func output(p domain.Position) api.TripPosition {
	return api.TripPosition{Id: p.ID, TripId: p.TripID, Coordinates: api.Coordinates{Latitude: p.Coordinates.Latitude, Longitude: p.Coordinates.Longitude}, RecordedAt: p.RecordedAt}
}

// Save validates and saves a position received as JSON.
func (h *Handler) Save(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "tripId"))
	if err != nil {
		problem(w, r, &domainerror.ValidationError{Field: "trip_id"})
		return
	}
	var req struct {
		Coordinates *struct {
			Latitude  *float64 `json:"latitude"`
			Longitude *float64 `json:"longitude"`
		} `json:"coordinates"`
		RecordedAt *time.Time `json:"recorded_at"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if dec.Decode(&req) != nil || req.Coordinates == nil || req.Coordinates.Latitude == nil || req.Coordinates.Longitude == nil || req.RecordedAt == nil || dec.Decode(new(any)) != io.EOF {
		problem(w, r, &domainerror.ValidationError{Field: "body"})
		return
	}
	p, err := h.uc.Save(r.Context(), id, domain.Position{Coordinates: domain.Coordinates{Latitude: *req.Coordinates.Latitude, Longitude: *req.Coordinates.Longitude}, RecordedAt: *req.RecordedAt})
	if err != nil {
		problem(w, r, err)
		return
	}
	response(w, http.StatusCreated, output(p))
}

// List returns the trip route as JSON.
func (h *Handler) List(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "tripId"))
	if err != nil {
		problem(w, r, &domainerror.ValidationError{Field: "trip_id"})
		return
	}
	values, err := h.uc.List(r.Context(), id)
	if err != nil {
		problem(w, r, err)
		return
	}
	result := api.TripPositionsResponse{Positions: make([]api.TripPosition, 0, len(values))}
	for _, p := range values {
		result.Positions = append(result.Positions, output(p))
	}
	response(w, http.StatusOK, result)
}
