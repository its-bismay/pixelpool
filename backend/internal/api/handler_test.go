package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const frontend = "http://localhost:5173"

func TestHealthSuccess(t *testing.T) {
	called := false
	handler := NewHandler(frontend, func(ctx context.Context) error {
		called = true
		if _, ok := ctx.Deadline(); !ok {
			t.Error("health check should have a deadline")
		}
		return nil
	}, BatchHandlers{})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal("health response was not valid JSON")
	}
	if !called || rec.Code != http.StatusOK || body["status"] != "ok" || body["database"] != "ok" {
		t.Fatal("expected healthy database and HTTP 200")
	}
	if !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") ||
		rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("health response headers are incorrect")
	}
}

func TestHealthFailure(t *testing.T) {
	handler := NewHandler(frontend, func(context.Context) error {
		return errors.New("internal database credential detail")
	}, BatchHandlers{})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal("health failure response was not valid JSON")
	}
	if rec.Code != http.StatusServiceUnavailable || body["status"] != "unavailable" ||
		body["database"] != "unavailable" {
		t.Fatal("expected unhealthy database and HTTP 503")
	}
	if strings.Contains(rec.Body.String(), "credential detail") {
		t.Fatal("health handler leaked an internal error")
	}
}

func TestCORSOrigins(t *testing.T) {
	for _, tc := range []struct {
		name, origin string
		status       int
		allowOrigin  string
	}{
		{"configured origin", frontend, http.StatusOK, frontend},
		{"local non-browser client", "", http.StatusOK, ""},
		{"foreign origin", "https://untrusted.example", http.StatusForbidden, ""},
		{"different port", "http://localhost:9999", http.StatusForbidden, ""},
		{"null origin", "null", http.StatusForbidden, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			handler := NewHandler(frontend, func(context.Context) error {
				called = true
				return nil
			}, BatchHandlers{})
			req := httptest.NewRequest(http.MethodGet, "/api/health", nil)
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.status || rec.Header().Get("Access-Control-Allow-Origin") != tc.allowOrigin {
				t.Fatal("unexpected CORS response")
			}
			if !strings.Contains(rec.Header().Get("Vary"), "Origin") {
				t.Fatal("CORS response must vary by Origin")
			}
			if tc.status == http.StatusForbidden && called {
				t.Fatal("disallowed origin reached the handler")
			}
		})
	}
}

func TestPreflight(t *testing.T) {
	for _, tc := range []struct {
		name, origin, method, headers string
		status                        int
	}{
		{"allowed GET", frontend, "GET", "", http.StatusNoContent},
		{"allowed POST", frontend, "POST", "content-type", http.StatusNoContent},
		{"foreign origin", "https://untrusted.example", "GET", "", http.StatusForbidden},
		{"unsupported method", frontend, "DELETE", "", http.StatusForbidden},
		{"unsupported header", frontend, "POST", "Content-Type, X-Unknown", http.StatusForbidden},
		{"missing requested method", frontend, "", "", http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := NewHandler(frontend, func(context.Context) error {
				t.Error("preflight must not check the database")
				return nil
			}, BatchHandlers{})
			req := httptest.NewRequest(http.MethodOptions, "/api/health", nil)
			req.Header.Set("Origin", tc.origin)
			req.Header.Set("Access-Control-Request-Method", tc.method)
			req.Header.Set("Access-Control-Request-Headers", tc.headers)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d", rec.Code, tc.status)
			}
			if tc.status == http.StatusNoContent && (rec.Header().Get("Access-Control-Allow-Origin") != frontend ||
				!strings.Contains(rec.Header().Get("Access-Control-Allow-Methods"), tc.method)) {
				t.Fatal("successful preflight lacks CORS headers")
			}
		})
	}
}

func TestRouteAndMethod(t *testing.T) {
	handler := NewHandler(frontend, func(context.Context) error {
		t.Error("invalid route or method reached health handler")
		return nil
	}, BatchHandlers{})
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{http.MethodPost, "/api/health", http.StatusMethodNotAllowed},
		{http.MethodGet, "/api/unknown", http.StatusNotFound},
	} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != tc.status {
			t.Fatalf("status = %d, want %d", rec.Code, tc.status)
		}
	}
}
