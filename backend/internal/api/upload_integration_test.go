package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/config"
	"github.com/its-bismay/pixelpool/backend/internal/db"
	"github.com/its-bismay/pixelpool/backend/internal/storage"
)

// recordingR2 records only the unique keys created by this test. Cleanup
// never lists or deletes objects belonging to other batches.
type recordingR2 struct {
	*storage.R2
	mu   sync.Mutex
	keys []string
}

func (r *recordingR2) Put(ctx context.Context, key string, body io.ReadSeeker, size int64, contentType string) error {
	r.mu.Lock()
	r.keys = append(r.keys, key)
	r.mu.Unlock()
	return r.R2.Put(ctx, key, body, size, contentType)
}

func (r *recordingR2) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.keys...)
}

// Run explicitly with PIXELPOOL_INTEGRATION=1 go test -race -v ./internal/api.
func TestLiveUploadAPI(t *testing.T) {
	if os.Getenv("PIXELPOOL_INTEGRATION") != "1" {
		t.Skip("set PIXELPOOL_INTEGRATION=1 to test live Neon and R2 uploads")
	}

	cfg, err := config.Load("../../.env")
	if err != nil {
		t.Fatal("could not load integration configuration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	pool, err := db.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		t.Fatal("could not connect to Neon")
	}
	t.Cleanup(pool.Close)
	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	repo := db.NewUploadRepository(pool)
	r2 := &recordingR2{R2: storage.NewR2(cfg.R2AccountID, cfg.R2AccessKeyID, cfg.R2SecretAccessKey, cfg.R2Bucket)}

	// Even on failure, delete only test-owned objects and their batch rows,
	// retaining metadata if object deletion fails.
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		batches := map[string]bool{}
		for _, key := range r2.snapshot() {
			parts := strings.Split(key, "/")
			if len(parts) != 5 || parts[0] != "batches" || parts[2] != "images" {
				t.Error("unexpected test object key; cleanup skipped")
				continue
			}
			batchID := parts[1]
			if _, ok := batches[batchID]; !ok {
				batches[batchID] = true
			}
			if err := r2.Delete(cleanup, key); err != nil {
				batches[batchID] = false
				t.Error("could not delete test object")
			}
		}
		for batchID, ok := range batches {
			if !ok {
				continue
			}
			if _, err := pool.Exec(cleanup, "DELETE FROM batches WHERE id=$1", batchID); err != nil {
				t.Error("could not delete test batch")
				continue
			}
			var count int
			if err := pool.QueryRow(cleanup, "SELECT count(*) FROM batches WHERE id=$1", batchID).Scan(&count); err != nil || count != 0 {
				t.Error("test batch cleanup verification failed")
			}
		}
		t.Log("test-created objects and batch records cleaned up")
	})

	server := httptest.NewServer(NewHandler(cfg.FrontendOrigin, func(ctx context.Context) error {
		return db.Health(ctx, pool)
	}, BatchHandlers{Upload: NewUploadHandler(repo, r2, cfg.Workers, nil)}))
	defer server.Close()
	client := &http.Client{Timeout: 90 * time.Second}

	pngData, jpegData := fixtureImage(t, false), fixtureImage(t, true)
	t.Run("streamed multipart upload", func(t *testing.T) {
		status, body := postStreamed(t, ctx, client, server.URL,
			inputPart{"files", "phase3-original.png", pngData},
			inputPart{"files", "phase3-original.jpg", jpegData},
		)
		var upload UploadResponse
		if status != 201 || json.Unmarshal(body, &upload) != nil || upload.Total != 2 || upload.Status != "queued" {
			t.Fatalf("live POST /api/batches failed with HTTP %d", status)
		}
		var batchStatus string
		var total, workers, done, failed int
		if err := pool.QueryRow(ctx,
			"SELECT status,total,workers,done,failed FROM batches WHERE id=$1", upload.BatchID,
		).Scan(&batchStatus, &total, &workers, &done, &failed); err != nil ||
			batchStatus != "queued" || total != 2 || workers != cfg.Workers || done != 0 || failed != 0 {
			t.Fatal("queued batch metadata was not persisted correctly")
		}

		rows, err := pool.Query(ctx, "SELECT id::text,original_name,original_key,status FROM images WHERE batch_id=$1", upload.BatchID)
		if err != nil {
			t.Fatal("could not read stored image metadata")
		}
		type rowData struct{ id, name, key, status string }
		var images []rowData
		for rows.Next() {
			var img rowData
			if err := rows.Scan(&img.id, &img.name, &img.key, &img.status); err != nil {
				rows.Close()
				t.Fatal("could not read image row")
			}
			images = append(images, img)
		}
		rows.Close()
		if rows.Err() != nil || len(images) != 2 {
			t.Fatal("expected exactly two image rows")
		}
		expected := map[string][]byte{"phase3-original.png": pngData, "phase3-original.jpg": jpegData}
		for _, img := range images {
			want, ok := expected[img.name]
			if !ok || img.status != "queued" || img.key != "batches/"+upload.BatchID+"/images/"+img.id+"/original" {
				t.Fatal("incorrect image metadata or storage key")
			}
			object, err := r2.Open(ctx, img.key)
			if err != nil {
				t.Fatal("live R2 GET failed")
			}
			got, err := io.ReadAll(io.LimitReader(object, int64(len(want))+1))
			object.Close()
			if err != nil || !bytes.Equal(got, want) {
				t.Fatal("original R2 bytes did not match")
			}

			signed, err := r2.PresignGet(ctx, img.key, 2*time.Minute)
			if err != nil {
				t.Fatal("live presign failed")
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, signed, nil)
			if err != nil {
				t.Fatal("could not construct presigned request")
			}
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal("live presigned download failed")
			}
			got, err = io.ReadAll(io.LimitReader(resp.Body, int64(len(want))+1))
			resp.Body.Close()
			if err != nil || resp.StatusCode != 200 || !bytes.Equal(got, want) {
				t.Fatal("presigned download did not match")
			}
		}
		keys, claimed, err := repo.AbortUpload(ctx, upload.BatchID)
		if err != nil || claimed || len(keys) != 0 {
			t.Fatal("queued batch must not be eligible for upload rollback")
		}
		t.Log("HTTP 201, queued Neon rows, streamed R2 originals and signed downloads verified")
	})

	t.Run("invalid second image rollback", func(t *testing.T) {
		before := len(r2.snapshot())
		status, _ := postStreamed(t, ctx, client, server.URL,
			inputPart{"files", "phase3-rollback.png", pngData},
			inputPart{"files", "bad.png", []byte("invalid image")},
		)
		if status != 415 {
			t.Fatalf("expected HTTP 415, got %d", status)
		}
		keys := r2.snapshot()
		if len(keys) != before+1 {
			t.Fatal("expected exactly one uploaded object before failure")
		}
		key := keys[before]
		batchID := strings.Split(key, "/")[1]
		obj, err := r2.Open(ctx, key)
		if obj != nil {
			obj.Close()
		}
		if !errors.Is(err, storage.ErrObjectNotFound) {
			t.Fatal("previously uploaded object was not deleted")
		}
		var count int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM batches WHERE id=$1", batchID).Scan(&count); err != nil || count != 0 {
			t.Fatal("aborted batch metadata was not removed")
		}
		t.Log("HTTP 415 and real R2/Neon compensation verified")
	})
}

// Stream multipart bytes through an io.Pipe rather than constructing a batch
// buffer, so the live integration test exercises chunked request bodies.
func postStreamed(t *testing.T, ctx context.Context, client *http.Client, baseURL string, parts ...inputPart) (int, []byte) {
	t.Helper()
	reader, writer := io.Pipe()
	multipartWriter := multipart.NewWriter(writer)
	defer reader.Close()
	go func() {
		var err error
		defer func() { _ = writer.CloseWithError(err) }()
		for _, part := range parts {
			var dest io.Writer
			dest, err = multipartWriter.CreateFormFile(part.field, part.name)
			if err != nil {
				return
			}
			_, err = dest.Write(part.data)
			if err != nil {
				return
			}
		}
		err = multipartWriter.Close()
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/api/batches", reader)
	if err != nil {
		t.Fatal("could not build streamed upload request")
	}
	req.Header.Set("Content-Type", multipartWriter.FormDataContentType())
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal("live upload request failed")
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		t.Fatal("could not read upload response")
	}
	return resp.StatusCode, body
}
