package create

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"

	api "github.com/bezbayana777/trip_go/internal/generated"
	"github.com/bezbayana777/trip_go/internal/http/domainerror"
	"github.com/bezbayana777/trip_go/internal/http/transport"
	"github.com/bezbayana777/trip_go/internal/model"
)

const startPointField = "start_point"

const (
	bodyField     = "body"
	endPointField = "end_point"
)

// Handler adapts the application operation to HTTP.
type Handler struct {
	uc Usecase
}

// New constructs the component with injected dependencies.
func New(uc Usecase) *Handler {
	return &Handler{uc: uc}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	var raw map[string]json.RawMessage
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(&raw); err != nil || raw == nil {
		writeProblem(w, r, &domainerror.ValidationError{Field: bodyField})
		return
	}
	for key := range raw {
		switch key {
		case "user_id", "driver_id", startPointField, endPointField, "price":
		default:
			writeProblem(w, r, &domainerror.ValidationError{Field: key})
			return
		}
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		writeProblem(w, r, &domainerror.ValidationError{Field: bodyField})
		return
	}
	for _, key := range []string{"user_id", "driver_id", startPointField, endPointField, "price"} {
		if value, ok := raw[key]; !ok || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			writeProblem(w, r, &domainerror.ValidationError{Field: key})
			return
		}
	}
	for _, key := range []string{startPointField, endPointField} {
		var point map[string]json.RawMessage
		if json.Unmarshal(raw[key], &point) != nil {
			writeProblem(w, r, &domainerror.ValidationError{Field: key})
			return
		}
		for _, field := range []string{"latitude", "longitude"} {
			value, ok := point[field]
			if !ok || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
				writeProblem(w, r, &domainerror.ValidationError{Field: key + "." + field})
				return
			}
		}
		for field := range point {
			if field != "latitude" && field != "longitude" {
				writeProblem(w, r, &domainerror.ValidationError{Field: key + "." + field})
				return
			}
		}
	}
	body, _ := json.Marshal(raw)
	var contract api.TripData
	if err := json.Unmarshal(body, &contract); err != nil {
		writeProblem(w, r, &domainerror.ValidationError{Field: bodyField})
		return
	}
	req := model.CreateTripDTO{UserID: contract.UserId, DriverID: contract.DriverId, Price: contract.Price, StartPoint: model.CoordinatesDTO{Latitude: contract.StartPoint.Latitude, Longitude: contract.StartPoint.Longitude}, EndPoint: model.CoordinatesDTO{Latitude: contract.EndPoint.Latitude, Longitude: contract.EndPoint.Longitude}}
	if err := req.Validate(); err != nil {
		writeProblem(w, r, err)
		return
	}

	tripRes, err := h.uc.Execute(ctx, req)
	if err != nil {
		status, problem := domainerror.ProblemContext(r.Context(), err)
		problem.Instance = stringPtr(r.URL.Path)
		w.Header().Set("Content-Type", "application/problem+json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(problem)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Location", "/api/v1/trips/"+tripRes.ID.String())
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(transport.Trip(tripRes))
}

func writeProblem(w http.ResponseWriter, r *http.Request, err error) {
	status, problem := domainerror.ProblemContext(r.Context(), err)
	problem.Instance = stringPtr(r.URL.Path)
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(problem)
}
func stringPtr(s string) *string { return &s }
