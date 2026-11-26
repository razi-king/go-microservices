package app

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

// Handler exposes the Service over HTTP.
type Handler struct {
	svc     *Service
	metrics func() map[string]any
}

func NewHandler(s *Service, metrics func() map[string]any) *Handler {
	return &Handler{svc: s, metrics: metrics}
}

// Routes registers the endpoints.
func (h *Handler) Routes() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/bookings", h.book)
	mux.HandleFunc("GET /api/v1/bookings/{id}", h.get)
	mux.HandleFunc("POST /api/v1/bookings/{id}/cancel", h.cancel)
	mux.HandleFunc("GET /api/v1/flights/{id}/availability", h.availability)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, h.metrics()) })
	return mux
}

func (h *Handler) book(w http.ResponseWriter, r *http.Request) {
	var req BookRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&req); err != nil {
		writeErr(w, ErrInvalid)
		return
	}
	b, err := h.svc.Book(r.Context(), req)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, b)
}

func (h *Handler) get(w http.ResponseWriter, r *http.Request) {
	b, err := h.svc.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, b)
}

func (h *Handler) cancel(w http.ResponseWriter, r *http.Request) {
	b, err := h.svc.Cancel(r.Context(), r.PathValue("id"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, b)
}

func (h *Handler) availability(w http.ResponseWriter, r *http.Request) {
	c, a, err := h.svc.Availability(r.Context(), r.PathValue("id"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"flightId": r.PathValue("id"), "capacity": c, "available": a})
}

// statusFor is the single error → HTTP status table (DRY).
var statusFor = []struct {
	err  error
	code int
}{
	{ErrInvalid, http.StatusBadRequest},
	{ErrNotFound, http.StatusNotFound},
	{ErrUnknownFlight, http.StatusNotFound},
	{ErrSoldOut, http.StatusConflict},
	{ErrAlreadyCancelled, http.StatusConflict},
	{ErrInventoryDown, http.StatusServiceUnavailable}, // 503 + Retry-After: "try again shortly"
}

func writeErr(w http.ResponseWriter, err error) {
	for _, m := range statusFor {
		if errors.Is(err, m.err) {
			if m.code == http.StatusServiceUnavailable {
				w.Header().Set("Retry-After", "2")
			}
			writeJSON(w, m.code, map[string]string{"error": err.Error()})
			return
		}
	}
	writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
