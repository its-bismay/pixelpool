// Package api exposes the PixelPool HTTP API.
package api

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

type HealthCheck func(context.Context) error

type BatchHandlers struct {
	Upload  http.Handler
	Cancel  http.Handler
	Results http.Handler
	Events  http.Handler
}

func NewHandler(frontendOrigin string, health HealthCheck, routes BatchHandlers) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/health", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()

		if err := health(ctx); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{
				"status": "unavailable", "database": "unavailable",
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{
			"status": "ok", "database": "ok",
		})
	})
	if routes.Upload != nil {
		mux.Handle("POST /api/batches", routes.Upload)
	}
	if routes.Cancel != nil {
		mux.Handle("POST /api/batches/{id}/cancel", routes.Cancel)
	}
	if routes.Results != nil {
		mux.Handle("GET /api/batches/{id}", routes.Results)
	}
	if routes.Events != nil {
		mux.Handle("GET /api/batches/{id}/events", routes.Events)
	}
	return withCORS(frontendOrigin, mux)
}

func withCORS(allowedOrigin string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Origin")

		origin := r.Header.Get("Origin")
		if origin == "" {
			next.ServeHTTP(w, r)
			return
		}
		if origin != allowedOrigin {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "origin not allowed"})
			return
		}

		w.Header().Set("Access-Control-Allow-Origin", allowedOrigin)
		if r.Method == http.MethodOptions {
			w.Header().Add("Vary", "Access-Control-Request-Method")
			w.Header().Add("Vary", "Access-Control-Request-Headers")
			method := r.Header.Get("Access-Control-Request-Method")
			if method != http.MethodGet && method != http.MethodHead && method != http.MethodPost {
				writeJSON(w, http.StatusForbidden, map[string]string{"error": "method not allowed"})
				return
			}
			for _, header := range strings.Split(r.Header.Get("Access-Control-Request-Headers"), ",") {
				header = strings.TrimSpace(header)
				if header != "" && !strings.EqualFold(header, "Content-Type") {
					writeJSON(w, http.StatusForbidden, map[string]string{"error": "header not allowed"})
					return
				}
			}
			w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
