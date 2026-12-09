package http_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"

	apiDelivery "github.com/bezbayana777/trip_go/internal/delivery/http"
	api "github.com/bezbayana777/trip_go/internal/generated"
)

func TestInvalidTripIDUsesProblemJSONHandler(t *testing.T) {
	router := chi.NewRouter()
	server := &apiDelivery.Server{}
	api.HandlerWithOptions(server, api.ChiServerOptions{
		BaseRouter:       router,
		ErrorHandlerFunc: server.InvalidPathParameter,
	})
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/trips/not-a-uuid/positions", nil)
	router.ServeHTTP(response, request)
	require.Equal(t, http.StatusBadRequest, response.Code)
	require.Equal(t, "application/problem+json", response.Header().Get("Content-Type"))
	var problem api.Problem
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &problem))
	require.Equal(t, "invalid_request", problem.Code)
}
