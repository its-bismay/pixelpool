package worker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/draw"
	"image/jpeg"
	"image/png"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/api"
	"github.com/its-bismay/pixelpool/backend/internal/config"
	"github.com/its-bismay/pixelpool/backend/internal/db"
	"github.com/its-bismay/pixelpool/backend/internal/imaging"
	"github.com/its-bismay/pixelpool/backend/internal/progress"
	"github.com/its-bismay/pixelpool/backend/internal/storage"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Limit the live worker to the fixture's batch so existing user batches
// sharing Neon are never processed or cancelled by integration tests.
type fixtureRepository struct {
	*db.ProcessingRepository
	pool    *pgxpool.Pool
	batchID string
}

func (r fixtureRepository) ListWork(ctx context.Context, limit int) ([]db.Job, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT batch_id::text,id::text,original_key,status IN ('failed','cancelled') AS cleanup
		FROM images WHERE batch_id=$1 AND (status='queued' OR
		(cleanup_pending AND status IN ('failed','cancelled')))
		ORDER BY cleanup,created_at,id LIMIT $2
	`, r.batchID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []db.Job
	for rows.Next() {
		var j db.Job
		if err := rows.Scan(&j.BatchID, &j.ImageID, &j.OriginalKey, &j.CleanupOnly); err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

type fixtureStorage struct {
	*storage.R2
	mu   sync.Mutex
	keys map[string]struct{}
}

func (r *fixtureStorage) Put(ctx context.Context, key string, body io.ReadSeeker, size int64, contentType string) error {
	r.mu.Lock()
	r.keys[key] = struct{}{}
	r.mu.Unlock()
	return r.R2.Put(ctx, key, body, size, contentType)
}

func TestLiveWorkerR2AndNeon(t *testing.T) {
	if os.Getenv("PIXELPOOL_INTEGRATION") != "1" {
		t.Skip("set PIXELPOOL_INTEGRATION=1 to test live worker processing")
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
	uploadRepo := db.NewUploadRepository(pool)
	processRepo := db.NewProcessingRepository(pool)
	store := &fixtureStorage{R2: storage.NewR2(cfg.R2AccountID, cfg.R2AccessKeyID, cfg.R2SecretAccessKey, cfg.R2Bucket), keys: make(map[string]struct{})}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 90*time.Second)
		defer stop()
		store.mu.Lock()
		keys := make([]string, 0, len(store.keys))
		for key := range store.keys {
			keys = append(keys, key)
		}
		store.mu.Unlock()
		batches := map[string]bool{}
		for _, key := range keys {
			parts := strings.Split(key, "/")
			if len(parts) < 5 || parts[0] != "batches" || parts[2] != "images" {
				t.Error("invalid cleanup key")
				continue
			}
			id := parts[1]
			if _, ok := batches[id]; !ok {
				batches[id] = true
			}
			if err := store.Delete(cleanup, key); err != nil {
				batches[id] = false
				t.Error("could not remove live test object")
			}
		}
		for id, ok := range batches {
			if ok {
				if _, err := pool.Exec(cleanup, "DELETE FROM batches WHERE id=$1", id); err != nil {
					t.Error("could not remove live test batch")
				}
			}
		}
		t.Log("test-owned R2 objects and Neon rows cleaned up")
	})

	uploadHandler := api.NewUploadHandler(uploadRepo, store, cfg.Workers, nil)
	handler := api.NewHandler(cfg.FrontendOrigin, func(ctx context.Context) error { return db.Health(ctx, pool) }, api.BatchHandlers{Upload: uploadHandler})
	makePNG := func(width, height int) []byte {
		img := image.NewNRGBA(image.Rect(0, 0, width, height))
		draw.Draw(img, img.Bounds(), image.NewUniform(color.NRGBA{R: 180, G: 80, B: 40, A: 128}), image.Point{}, draw.Src)
		var buf bytes.Buffer
		if err := png.Encode(&buf, img); err != nil {
			t.Fatal("fixture encode failed")
		}
		return buf.Bytes()
	}
	upload := func(files map[string][]byte) string {
		t.Helper()
		var buf bytes.Buffer
		writer := multipart.NewWriter(&buf)
		for name, data := range files {
			part, err := writer.CreateFormFile("files", name)
			if err != nil {
				t.Fatal("could not create fixture part")
			}
			if _, err := part.Write(data); err != nil {
				t.Fatal("could not write fixture part")
			}
		}
		if err := writer.Close(); err != nil {
			t.Fatal("could not close multipart fixture")
		}
		req := httptest.NewRequest(http.MethodPost, "/api/batches", &buf).WithContext(ctx)
		req.Header.Set("Content-Type", writer.FormDataContentType())
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		var response api.UploadResponse
		if rec.Code != 201 || json.Unmarshal(rec.Body.Bytes(), &response) != nil || response.Total != len(files) {
			t.Fatalf("fixture upload failed with HTTP %d", rec.Code)
		}
		return response.BatchID
	}

	await := func(t *testing.T, condition func() bool) {
		t.Helper()
		deadline := time.Now().Add(65 * time.Second)
		for time.Now().Before(deadline) && ctx.Err() == nil {
			if condition() {
				return
			}
			time.Sleep(300 * time.Millisecond)
		}
		t.Fatal("live worker condition did not complete")
	}
	status := func(id string) (string, int, int) {
		var state string
		var done, failed int
		if err := pool.QueryRow(ctx, "SELECT status,done,failed FROM batches WHERE id=$1", id).Scan(&state, &done, &failed); err != nil {
			return "", -1, -1
		}
		return state, done, failed
	}

	t.Run("shutdown restart and real resizing", func(t *testing.T) {
		batchID := upload(map[string][]byte{"large.png": makePNG(800, 450), "small.png": makePNG(100, 50)})
		repo := fixtureRepository{ProcessingRepository: processRepo, pool: pool, batchID: batchID}
		resultsRepo := db.NewResultsRepository(pool)
		hub := progress.NewHub(ctx, resultsRepo, 200*time.Millisecond)
		defer hub.Stop()
		server := httptest.NewServer(api.NewHandler(cfg.FrontendOrigin, nil, api.BatchHandlers{
			Events:  api.NewEventsHandler(hub, api.SSEOptions{}),
			Results: api.NewResultsHandler(resultsRepo, store),
		}))
		defer server.Close()
		client := &http.Client{Timeout: 110 * time.Second}
		readResults := func() api.BatchResult {
			t.Helper()
			resp, err := client.Get(server.URL + "/api/batches/" + batchID)
			if err != nil {
				t.Fatal("live results request failed")
			}
			defer resp.Body.Close()
			var result api.BatchResult
			if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&result) != nil {
				t.Fatalf("live results HTTP %d", resp.StatusCode)
			}
			return result
		}
		initial := readResults()
		if initial.Status != "queued" || initial.Queued != 2 || initial.Processed != 0 || len(initial.Images) != 2 {
			t.Fatal("incorrect queued result snapshot")
		}
		for _, img := range initial.Images {
			if img.Status != "queued" || img.Outputs == nil || len(img.Outputs) != 0 {
				t.Fatal("queued image exposed outputs")
			}
		}
		stream, err := client.Get(server.URL + "/api/batches/" + batchID + "/events")
		if err != nil {
			t.Fatal("live SSE connection failed")
		}
		defer stream.Body.Close()
		if stream.StatusCode != 200 || !strings.HasPrefix(stream.Header.Get("Content-Type"), "text/event-stream") {
			t.Fatal("live SSE headers incorrect")
		}
		scanner := bufio.NewScanner(stream.Body)
		nextProgress := func() db.BatchProgress {
			t.Helper()
			for scanner.Scan() {
				if data, ok := strings.CutPrefix(scanner.Text(), "data: "); ok {
					var state db.BatchProgress
					if json.Unmarshal([]byte(data), &state) != nil || state.BatchID != batchID {
						t.Fatal("invalid live progress snapshot")
					}
					return state
				}
			}
			t.Fatal("live SSE stream ended unexpectedly")
			return db.BatchProgress{}
		}
		if state := nextProgress(); state.Status != "queued" || state.Queued != 2 {
			t.Fatal("incorrect initial live event")
		}
		started := make(chan struct{}, 2)
		firstPool, err := Start(ctx, repo, store, Options{Workers: 2, PollInterval: 100 * time.Millisecond, Process: func(ctx context.Context, _ io.Reader) ([]imaging.Output, error) {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		}})
		if err != nil {
			t.Fatal(err)
		}
		defer firstPool.Stop()
		for range 2 {
			select {
			case <-started:
			case <-time.After(20 * time.Second):
				t.Fatal("live image was not claimed")
			}
		}
		for {
			state := nextProgress()
			if state.Status == "processing" && state.Processing == 2 {
				if state.Processed != 0 || state.ProcessingStartedAt == nil {
					t.Fatal("incorrect processing event")
				}
				break
			}
		}
		firstPool.Stop()
		var queued int
		if err := pool.QueryRow(ctx, "SELECT count(*) FROM images WHERE batch_id=$1 AND status='queued'", batchID).Scan(&queued); err != nil || queued != 2 {
			t.Fatal("graceful shutdown did not requeue both live jobs")
		}

		secondPool, err := Start(ctx, repo, store, Options{Workers: 2, PollInterval: 150 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		defer secondPool.Stop()
		await(t, func() bool { s, _, _ := status(batchID); return s == "done" || s == "failed" })
		if state, done, failed := status(batchID); state != "done" || done != 2 || failed != 0 {
			t.Fatal("restarted live batch did not finish successfully")
		}

		rows, err := pool.Query(ctx, `
			SELECT i.original_name,o.width,o.r2_key,o.size_bytes
			FROM images i JOIN outputs o ON o.image_id=i.id WHERE i.batch_id=$1
		`, batchID)
		if err != nil {
			t.Fatal("cannot query live output metadata")
		}
		type result struct {
			name, key string
			width     int
			size      int64
		}
		var results []result
		for rows.Next() {
			var v result
			if err := rows.Scan(&v.name, &v.width, &v.key, &v.size); err != nil {
				rows.Close()
				t.Fatal("cannot scan output metadata")
			}
			results = append(results, v)
		}
		rows.Close()
		if rows.Err() != nil || len(results) != 4 {
			t.Fatal("expected four unique output rows")
		}
		widths := map[string]map[int]int{"large.png": {800: 450, 640: 360, 320: 180}, "small.png": {100: 50}}
		for _, v := range results {
			wantHeight, ok := widths[v.name][v.width]
			if !ok {
				t.Fatal("unexpected output width or duplicate")
			}
			delete(widths[v.name], v.width)
			body, err := store.Open(ctx, v.key)
			if err != nil {
				t.Fatal("live output download failed")
			}
			data, err := io.ReadAll(io.LimitReader(body, v.size+1))
			body.Close()
			if err != nil || int64(len(data)) != v.size {
				t.Fatal("output size metadata mismatch")
			}
			img, err := jpeg.Decode(bytes.NewReader(data))
			if err != nil || img.Bounds().Dx() != v.width || img.Bounds().Dy() != wantHeight {
				t.Fatal("live output has incorrect JPEG dimensions")
			}
		}
		for {
			state := nextProgress()
			if state.Terminal {
				if state.Status != "done" || state.Done != 2 || state.Processed != 2 || state.ProgressPercent != 100 || state.Queued != 0 || state.Processing != 0 || state.ProcessingMS <= 0 {
					t.Fatal("incorrect terminal progress event")
				}
				break
			}
		}
		for scanner.Scan() {
			if strings.HasPrefix(scanner.Text(), "data: ") {
				t.Fatal("unexpected event after terminal snapshot")
			}
		}
		if scanner.Err() != nil {
			t.Fatal("terminal stream did not close cleanly")
		}
		final := readResults()
		if final.Status != "done" || !final.Terminal || len(final.Images) != 2 {
			t.Fatal("invalid terminal batch response")
		}
		count := 0
		for _, img := range final.Images {
			if img.Status != "done" || img.Error != nil {
				t.Fatal("incorrect completed image result")
			}
			for _, output := range img.Outputs {
				count++
				if output.Width <= 0 || output.SizeBytes <= 0 || time.Until(output.ExpiresAt) < 8*time.Minute {
					t.Fatal("invalid output metadata")
				}
				for _, attachment := range []bool{false, true} {
					url := output.PreviewURL
					if attachment {
						url = output.DownloadURL
					}
					req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
					if err != nil {
						t.Fatal("invalid signed URL")
					}
					resp, err := client.Do(req)
					if err != nil {
						t.Fatal("live signed GET failed")
					}
					data, err := io.ReadAll(io.LimitReader(resp.Body, output.SizeBytes+1))
					resp.Body.Close()
					if err != nil || resp.StatusCode != 200 || int64(len(data)) != output.SizeBytes {
						t.Fatalf("live signed GET HTTP %d or size mismatch", resp.StatusCode)
					}
					decoded, err := jpeg.Decode(bytes.NewReader(data))
					if err != nil || decoded.Bounds().Dx() != output.Width {
						t.Fatal("signed JPEG width mismatch")
					}
					if attachment {
						kind, params, err := mime.ParseMediaType(resp.Header.Get("Content-Disposition"))
						if err != nil || kind != "attachment" || params["filename"] != output.Filename {
							t.Fatal("R2 download response did not provide requested attachment filename")
						}
					}
				}
			}
		}
		if count != 4 {
			t.Fatal("incorrect number of signed result outputs")
		}
		t.Log("2 interrupted live jobs requeued; restart completed 2 images and 4 JPEGs; SSE and all 8 signed preview/download requests verified")
	})

	t.Run("live cancel endpoint", func(t *testing.T) {
		batchID := upload(map[string][]byte{"cancel.png": makePNG(64, 64)})
		repo := fixtureRepository{ProcessingRepository: processRepo, pool: pool, batchID: batchID}
		started := make(chan struct{}, 1)
		observed := make(chan struct{}, 1)
		p, err := Start(ctx, repo, store, Options{Workers: 1, PollInterval: 100 * time.Millisecond, Process: func(ctx context.Context, _ io.Reader) ([]imaging.Output, error) {
			started <- struct{}{}
			<-ctx.Done()
			observed <- struct{}{}
			return nil, ctx.Err()
		}})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Stop()
		select {
		case <-started:
		case <-time.After(20 * time.Second):
			t.Fatal("cancel fixture was not claimed")
		}
		cancelHandler := api.NewHandler(cfg.FrontendOrigin, func(ctx context.Context) error { return db.Health(ctx, pool) }, api.BatchHandlers{Cancel: api.NewCancelHandler(p)})
		rec := httptest.NewRecorder()
		cancelHandler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/batches/"+batchID+"/cancel", nil).WithContext(ctx))
		if rec.Code != 200 {
			t.Fatalf("live cancellation HTTP %d", rec.Code)
		}
		select {
		case <-observed:
		case <-time.After(10 * time.Second):
			t.Fatal("worker context was not cancelled")
		}
		await(t, func() bool {
			var state string
			var pending bool
			err := pool.QueryRow(ctx, "SELECT status,cleanup_pending FROM images WHERE batch_id=$1", batchID).Scan(&state, &pending)
			return err == nil && state == "cancelled" && !pending
		})
		if state, done, failed := status(batchID); state != "cancelled" || done != 0 || failed != 0 {
			t.Fatal("cancelled batch counters incorrect")
		}
		t.Log("live cancellation endpoint committed cancelled state and stopped active worker")
	})
}
