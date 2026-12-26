package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/db"
)

const resultBatchID = "11111111-1111-4111-8111-111111111111"

type resultReader struct {
	snapshot db.BatchSnapshot
	err      error
}

func (r resultReader) GetBatch(context.Context, string) (db.BatchSnapshot, error) {
	return r.snapshot, r.err
}

type testSigner struct {
	calls       []string
	err         error
	downloadErr error
}

func (s *testSigner) PresignGet(_ context.Context, key string, ttl time.Duration) (string, error) {
	if ttl != 10*time.Minute {
		return "", errors.New("unexpected TTL")
	}
	s.calls = append(s.calls, key)
	return "https://example.invalid/preview", s.err
}
func (s *testSigner) PresignDownload(_ context.Context, key, name string, ttl time.Duration) (string, error) {
	if ttl != 10*time.Minute {
		return "", errors.New("unexpected TTL")
	}
	s.calls = append(s.calls, key+":"+name)
	return "https://example.invalid/download", s.downloadErr
}
func TestResultsOnlySignsCompletedImages(t *testing.T) {
	errorText := "invalid or corrupted image"
	output := db.StoredOutput{ID: "output", Width: 320, Key: "private/object/key", SizeBytes: 100}
	r := resultReader{snapshot: db.BatchSnapshot{Progress: db.BatchProgress{BatchID: resultBatchID, Status: "failed", Total: 3, Done: 1, Failed: 1, Cancelled: 1, Processed: 2, ProgressPercent: 66, Terminal: true}, Images: []db.ImageSnapshot{
		{ID: "one", OriginalName: "../photo.png", Status: "done", Outputs: []db.StoredOutput{output}},
		{ID: "two", OriginalName: "bad.png", Status: "failed", Error: &errorText, Outputs: []db.StoredOutput{output}},
		{ID: "three", OriginalName: "cancel.png", Status: "cancelled"},
	}}}
	s := &testSigner{}
	h := NewHandler("http://localhost:5173", nil, BatchHandlers{Results: NewResultsHandler(r, s)})
	req := httptest.NewRequest(http.MethodGet, "/api/batches/"+resultBatchID, nil)
	req.Header.Set("Origin", "http://localhost:5173")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var result BatchResult
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &result) != nil || len(result.Images) != 3 || !result.Terminal || result.Processed != 2 {
		t.Fatal("incorrect batch response")
	}
	if result.Images[1].Error == nil || *result.Images[1].Error != errorText || len(result.Images[1].Outputs) != 0 || result.Images[1].Outputs == nil || result.Images[2].Outputs == nil {
		t.Fatal("missing image errors or empty outputs")
	}
	if len(result.Images[0].Outputs) != 1 || len(s.calls) != 2 || s.calls[1] != "private/object/key:photo-320.jpg" {
		t.Fatal("signed unexpected output")
	}
	o := result.Images[0].Outputs[0]
	if o.Filename != "photo-320.jpg" || o.Width != 320 || o.SizeBytes != 100 || o.PreviewURL == o.DownloadURL || time.Until(o.ExpiresAt) < 9*time.Minute {
		t.Fatal("incorrect signed result metadata")
	}
	if strings.Contains(rec.Body.String(), "private/object/key") || rec.Header().Get("Cache-Control") != "no-store" || rec.Header().Get("Access-Control-Allow-Origin") != "http://localhost:5173" {
		t.Fatal("private data or incorrect headers")
	}
}
func TestResultsErrors(t *testing.T) {
	for _, tc := range []struct {
		name, id                  string
		err, signErr, downloadErr error
		code                      int
	}{
		{"invalid", "bad", nil, nil, nil, 400}, {"missing", resultBatchID, db.ErrBatchNotFound, nil, nil, 404}, {"database", resultBatchID, errors.New("secret details"), nil, nil, 503}, {"preview", resultBatchID, nil, errors.New("secret details"), nil, 502}, {"download", resultBatchID, nil, nil, errors.New("secret details"), 502},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := resultReader{err: tc.err, snapshot: db.BatchSnapshot{Images: []db.ImageSnapshot{{Status: "done", Outputs: []db.StoredOutput{{Key: "private", Width: 320}}}}}}
			h := NewHandler("", nil, BatchHandlers{Results: NewResultsHandler(r, &testSigner{err: tc.signErr, downloadErr: tc.downloadErr})})
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest("GET", "/api/batches/"+tc.id, nil))
			if rec.Code != tc.code || strings.Contains(rec.Body.String(), "secret details") {
				t.Fatalf("unexpected HTTP %d", rec.Code)
			}
		})
	}
}
func TestOutputFilename(t *testing.T) {
	for _, tc := range []struct{ original, want string }{{"../photo.png", "photo-320.jpg"}, {`C:\folder\my photo.png`, "my photo-320.jpg"}, {"\nname?.jpg", "_name_-320.jpg"}, {".jpg", "image-320.jpg"}, {"写真.png", "写真-320.jpg"}} {
		if got := outputFilename(tc.original, 320); got != tc.want {
			t.Errorf("filename %q, want %q", got, tc.want)
		}
	}
	if got := outputFilename(strings.Repeat("界", 100)+".png", 320); len(got) > 158 {
		t.Fatal("filename not bounded")
	}
}
