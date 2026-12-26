package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPutRetriesWithRewoundBody(t *testing.T) {
	data := []byte("retryable image content")
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(body, data) || r.ContentLength != int64(len(data)) ||
			r.Header.Get("Content-Type") != "image/png" || r.URL.Path != "/bucket/image-key" || r.Method != http.MethodPut {
			t.Error("R2 PUT body or metadata changed during retry")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if n < 3 {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "<Error><Code>ServiceUnavailable</Code></Error>")
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	store := newR2(server.URL, "fake-access", "fake-secret", "bucket", server.Client())
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := store.Put(ctx, "image-key", bytes.NewReader(data), int64(len(data)), "image/png"); err != nil {
		t.Fatal("retryable PUT failed")
	}
	if attempts.Load() != 3 {
		t.Fatalf("PUT attempts = %d, want 3", attempts.Load())
	}
}

func TestPutPermanentErrorIsSanitized(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code><Message>private details</Message></Error>")
	}))
	defer server.Close()
	store := newR2(server.URL, "fake-access", "fake-secret", "bucket", server.Client())
	data := []byte("data")
	err := store.Put(context.Background(), "key", bytes.NewReader(data), int64(len(data)), "image/jpeg")
	if !errors.Is(err, ErrPut) || strings.Contains(err.Error(), "private details") || attempts.Load() != 1 {
		t.Fatal("permanent failure should not retry or expose details")
	}
}

func TestRetryLimit(t *testing.T) {
	var attempts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "<Error><Code>ServiceUnavailable</Code></Error>")
	}))
	defer server.Close()
	store := newR2(server.URL, "fake-access", "fake-secret", "bucket", server.Client())
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err := store.Delete(ctx, "key")
	if !errors.Is(err, ErrDelete) || attempts.Load() != 3 {
		t.Fatalf("expected bounded retries, got %d", attempts.Load())
	}
}

func TestOpenDeleteAndPresign(t *testing.T) {
	var deleted atomic.Bool
	data := []byte("sample object")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/bucket/batches/image/original" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch r.Method {
		case http.MethodGet:
			if deleted.Load() {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, "<Error><Code>NoSuchKey</Code></Error>")
				return
			}
			w.Header().Set("Content-Length", fmt.Sprint(len(data)))
			_, _ = w.Write(data)
		case http.MethodDelete:
			deleted.Store(true)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer server.Close()
	store := newR2(server.URL, "fake-access", "fake-secret", "bucket", server.Client())
	ctx := context.Background()
	key := "batches/image/original"
	body, err := store.Open(ctx, key)
	if err != nil {
		t.Fatal("open failed")
	}
	got, err := io.ReadAll(body)
	body.Close()
	if err != nil || !bytes.Equal(got, data) {
		t.Fatal("download bytes mismatch")
	}
	signed, err := store.PresignGet(ctx, key, 2*time.Minute)
	if err != nil {
		t.Fatal("presign failed")
	}
	parsed, err := url.Parse(signed)
	if err != nil || parsed.Query().Get("X-Amz-Signature") == "" || parsed.Query().Get("X-Amz-Expires") != "120" {
		t.Fatal("presigned URL is missing signature or valid expiry")
	}
	for range 2 {
		if err := store.Delete(ctx, key); err != nil {
			t.Fatal("delete must be idempotent")
		}
	}
	if _, err := store.Open(ctx, key); !errors.Is(err, ErrObjectNotFound) {
		t.Fatal("missing object should return ErrObjectNotFound")
	}
}

func TestInvalidStorageInputs(t *testing.T) {
	store := newR2("http://127.0.0.1:1", "fake-access", "fake-secret", "bucket", &http.Client{})
	if err := store.Put(context.Background(), "key", nil, 1, "image/jpeg"); !errors.Is(err, ErrPut) {
		t.Fatal("nil body accepted")
	}
	if _, err := store.PresignGet(context.Background(), "key", 0); !errors.Is(err, ErrPresign) {
		t.Fatal("invalid expiry accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := store.Put(ctx, "key", bytes.NewReader([]byte("a")), 1, "image/png"); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled put did not return context error")
	}
}

func TestPresignedDownloadDisposition(t *testing.T) {
	store := newR2("http://127.0.0.1:1", "fake-access", "fake-secret", "bucket", &http.Client{})
	signed, err := store.PresignDownload(context.Background(), "key", "写真-320.jpg", 10*time.Minute)
	if err != nil {
		t.Fatal("could not sign attachment URL")
	}
	parsed, err := url.Parse(signed)
	if err != nil {
		t.Fatal("invalid signed URL")
	}
	query := parsed.Query()
	kind, params, err := mime.ParseMediaType(query.Get("response-content-disposition"))
	if err != nil || kind != "attachment" || params["filename"] != "写真-320.jpg" || query.Get("X-Amz-Expires") != "600" || query.Get("X-Amz-Signature") == "" {
		t.Fatal("invalid signed disposition or expiry")
	}
}
