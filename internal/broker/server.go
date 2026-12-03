package broker

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

// NewHandler wires the broker HTTP+JSON routes using Go 1.22+ ServeMux routing.
func NewHandler(store *Store) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	mux.HandleFunc("POST /v1/runs", func(w http.ResponseWriter, r *http.Request) {
		var req CreateRunRequest
		if err := decodeJSON(r.Body, &req); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		resp, err := store.CreateRun(req)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		code := http.StatusOK
		if resp.Created {
			code = http.StatusCreated
		}
		writeJSON(w, code, resp)
	})

	mux.HandleFunc("POST /v1/runs/{id}/lease", func(w http.ResponseWriter, r *http.Request) {
		runID := r.PathValue("id")
		var req LeaseRequest
		if err := decodeJSON(r.Body, &req); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		resp, err := store.Lease(runID, req)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, resp)
	})

	mux.HandleFunc("POST /v1/runs/{id}/complete", func(w http.ResponseWriter, r *http.Request) {
		runID := r.PathValue("id")
		var req CompleteRequest
		if err := decodeJSON(r.Body, &req); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		resp, err := store.Complete(runID, req)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, resp)
	})

	mux.HandleFunc("GET /v1/runs/{id}/summary", func(w http.ResponseWriter, r *http.Request) {
		runID := r.PathValue("id")
		resp, err := store.Summary(runID)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, resp)
	})

	mux.HandleFunc("GET /v1/timings", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, store.TimingsSnapshot())
	})

	mux.HandleFunc("POST /v1/timings", func(w http.ResponseWriter, r *http.Request) {
		var req TimingUpdateRequest
		if err := decodeJSON(r.Body, &req); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		n, err := store.RecordTimings(req.Observations)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, TimingUpdateResponse{Updated: n})
	})

	return mux
}

func decodeJSON(body io.Reader, dst any) error {
	dec := json.NewDecoder(io.LimitReader(body, 16*1024*1024))
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return nil
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrRunNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, ErrInvalidInput):
		writeError(w, http.StatusBadRequest, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}
