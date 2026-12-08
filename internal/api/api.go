// Package api serves Replay's HTTP/JSON API.
//
//	POST /runs                         start a run: {"workflow": "...", "input": ...}
//	GET  /runs                         the latest runs, newest first
//	GET  /runs/{id}                    a run and its history
//	POST /runs/{id}/signals/{name}     send a signal; the body, if any, is its JSON payload
package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"

	"github.com/srivarshini-rent678/replay/internal/store"
)

// listLimit is how many runs GET /runs returns.
const listLimit = 100

// Handler serves the API. workflows are the workflow types that can be started,
// with the version of each that new runs get.
func Handler(st store.Store, workflows map[string]int) http.Handler {
	types := slices.Sorted(maps.Keys(workflows))
	mux := http.NewServeMux()
	mux.HandleFunc("POST /runs", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Workflow string          `json:"workflow"`
			Input    json.RawMessage `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, fmt.Errorf("decode request: %w", err))
			return
		}
		version, ok := workflows[req.Workflow]
		if !ok {
			writeError(w, http.StatusBadRequest, fmt.Errorf("unknown workflow %q; known: %v", req.Workflow, types))
			return
		}
		if len(req.Input) == 0 {
			req.Input = json.RawMessage("null")
		}
		id, err := st.CreateVersionedRun(r.Context(), req.Workflow, version, req.Input)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusCreated, map[string]string{"id": id})
	})
	mux.HandleFunc("GET /runs", func(w http.ResponseWriter, r *http.Request) {
		runs, err := st.ListRuns(r.Context(), listLimit)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, runs)
	})
	mux.HandleFunc("GET /runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		run, err := st.GetRun(r.Context(), r.PathValue("id"))
		if err != nil {
			writeError(w, status(err), err)
			return
		}
		history, err := st.History(r.Context(), run.ID)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, struct {
			store.Run
			History []store.Event `json:"history"`
		}{run, history})
	})
	mux.HandleFunc("POST /runs/{id}/signals/{name}", func(w http.ResponseWriter, r *http.Request) {
		payload, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		if len(payload) > 0 && !json.Valid(payload) {
			writeError(w, http.StatusBadRequest, errors.New("the signal's payload is not valid JSON"))
			return
		}
		if err := st.SendSignal(r.Context(), r.PathValue("id"), r.PathValue("name"), payload); err != nil {
			writeError(w, status(err), err)
			return
		}
		writeJSON(w, http.StatusAccepted, struct{}{})
	})
	return mux
}

// status is the HTTP status for a store error.
func status(err error) int {
	switch {
	case errors.Is(err, store.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, store.ErrFinished):
		return http.StatusConflict
	default:
		return http.StatusInternalServerError
	}
}

func writeError(w http.ResponseWriter, code int, err error) {
	if code == http.StatusInternalServerError {
		slog.Error("api", "err", err)
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}
