package worker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"mime"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/api"
	"github.com/its-bismay/pixelpool/backend/internal/config"
	"github.com/its-bismay/pixelpool/backend/internal/db"
	"github.com/its-bismay/pixelpool/backend/internal/progress"
	"github.com/its-bismay/pixelpool/backend/internal/storage"
)

// This intentionally expensive test is separately opt-in. Stop any regular
// PixelPool server sharing the database before running it.
func TestLiveBatch100(t *testing.T) {
	if os.Getenv("PIXELPOOL_BATCH100") != "1" {
		t.Skip("set PIXELPOOL_BATCH100=1 for the 100-image cloud test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	cfg, err := config.Load("../../.env")
	if err != nil {
		t.Fatal("could not load backend configuration")
	}
	// Avoid a local server competing for our fixture's queue.
	probe := &http.Client{Timeout: 2 * time.Second}
	if resp, err := probe.Get("http://" + net.JoinHostPort("127.0.0.1", strconv.Itoa(cfg.Port)) + "/api/health"); err == nil {
		resp.Body.Close()
		t.Fatal("stop the normal backend before running this isolated integration test")
	}
	pool, err := db.Open(ctx, cfg.DatabaseURL)
	if err != nil {
		t.Fatal("could not connect to Neon")
	}
	t.Cleanup(pool.Close)
	if err := db.Migrate(ctx, pool); err != nil {
		t.Fatal("migration check failed")
	}
	store := &fixtureStorage{R2: storage.NewR2(cfg.R2AccountID, cfg.R2AccessKeyID, cfg.R2SecretAccessKey, cfg.R2Bucket), keys: map[string]struct{}{}}
	var batchID string
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 4*time.Minute)
		defer stop()
		// Every key was recorded before PUT, even when PUT failed.
		store.mu.Lock()
		keys := make([]string, 0, len(store.keys))
		for key := range store.keys {
			keys = append(keys, key)
		}
		store.mu.Unlock()
		batches := map[string]bool{}
		if batchID != "" {
			batches[batchID] = true
		}
		for _, key := range keys {
			id, ok := batch100FixtureKey(key)
			if !ok || (batchID != "" && id != batchID) {
				t.Error("unexpected fixture key")
				return
			}
			batches[id] = true
		}
		work := make(chan string, len(keys))
		for _, key := range keys {
			work <- key
		}
		close(work)
		var wg sync.WaitGroup
		var mu sync.Mutex
		for range 8 {
			wg.Go(func() {
				for key := range work {
					if err := store.Delete(cleanup, key); err != nil {
						mu.Lock()
						batches[strings.Split(key, "/")[1]] = false
						mu.Unlock()
						t.Error("could not delete fixture object")
					}
				}
			})
		}
		wg.Wait()
		for id, ok := range batches {
			if !ok {
				continue
			}
			if _, err := pool.Exec(cleanup, "DELETE FROM batches WHERE id=$1", id); err != nil {
				t.Error("could not delete fixture batch")
				continue
			}
			var n int
			if err := pool.QueryRow(cleanup, "SELECT count(*) FROM batches WHERE id=$1", id).Scan(&n); err != nil || n != 0 {
				t.Error("fixture row cleanup verification failed")
			}
		}
		t.Logf("cleanup attempted for %d test-owned R2 keys", len(keys))
	})
	const total = 100
	const workers = 4
	results := db.NewResultsRepository(pool)
	hub := progress.NewHub(ctx, results, time.Second)
	defer hub.Stop()
	server := httptest.NewServer(api.NewHandler(cfg.FrontendOrigin, func(ctx context.Context) error { return db.Health(ctx, pool) }, api.BatchHandlers{
		Upload: api.NewUploadHandler(db.NewUploadRepository(pool), store, workers, nil), Results: api.NewResultsHandler(results, store), Events: api.NewEventsHandler(hub, api.SSEOptions{}),
	}))
	defer server.Close()
	client := &http.Client{Timeout: 10 * time.Minute}
	// A deterministic mix of actual PNG and JPEG files, 1280x720 (three outputs each).
	img := image.NewNRGBA(image.Rect(0, 0, 1280, 720))
	for y := range 720 {
		for x := range 1280 {
			img.SetNRGBA(x, y, color.NRGBA{R: uint8(x / 5), G: uint8(y / 3), B: uint8((x + y) / 8), A: 255})
		}
	}
	var jpg, pngbuf bytes.Buffer
	if jpeg.Encode(&jpg, img, &jpeg.Options{Quality: 85}) != nil || png.Encode(&pngbuf, img) != nil {
		t.Fatal("fixture encoding failed")
	}
	pipe, writer := io.Pipe()
	multi := multipart.NewWriter(writer)
	defer pipe.Close()
	go func() {
		var e error
		defer func() { _ = writer.CloseWithError(e) }()
		for i := range total {
			ext, data := "jpg", jpg.Bytes()
			if i%2 == 0 {
				ext, data = "png", pngbuf.Bytes()
			}
			var dest io.Writer
			dest, e = multi.CreateFormFile("files", fmt.Sprintf("fixture-%03d.%s", i, ext))
			if e != nil {
				return
			}
			_, e = dest.Write(data)
			if e != nil {
				return
			}
		}
		e = multi.Close()
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/batches", pipe)
	if err != nil {
		t.Fatal("could not create upload")
	}
	req.Header.Set("Content-Type", multi.FormDataContentType())
	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal("100-image upload failed")
	}
	var uploaded api.UploadResponse
	decodeErr := json.NewDecoder(resp.Body).Decode(&uploaded)
	resp.Body.Close()
	if resp.StatusCode != 201 || decodeErr != nil || uploaded.Total != total || uploaded.Status != "queued" {
		t.Fatalf("100-image upload HTTP %d", resp.StatusCode)
	}
	batchID = uploaded.BatchID
	t.Logf("uploaded %d images in %.2fs", total, time.Since(start).Seconds())
	sreq, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/batches/"+batchID+"/events", nil)
	stream, err := client.Do(sreq)
	if err != nil {
		t.Fatal("SSE request failed")
	}
	defer stream.Body.Close()
	if stream.StatusCode != 200 {
		t.Fatal("SSE failed")
	}
	scanner := bufio.NewScanner(stream.Body)
	next := func() db.BatchProgress {
		t.Helper()
		for scanner.Scan() {
			if data, ok := strings.CutPrefix(scanner.Text(), "data: "); ok {
				var p db.BatchProgress
				if json.Unmarshal([]byte(data), &p) != nil || p.BatchID != batchID {
					t.Fatal("invalid progress event")
				}
				return p
			}
		}
		t.Fatal("SSE ended before terminal event")
		return db.BatchProgress{}
	}
	if p := next(); p.Status != "queued" || p.Queued != total {
		t.Fatal("initial SSE snapshot incorrect")
	}
	scoped := fixtureRepository{ProcessingRepository: db.NewProcessingRepository(pool), pool: pool, batchID: batchID}
	processingStart := time.Now()
	p, err := Start(ctx, scoped, store, Options{Workers: workers, PollInterval: time.Second})
	if err != nil {
		t.Fatal("could not start workers")
	}
	defer p.Stop()
	last := 0
	var final db.BatchProgress
	for {
		state := next()
		if state.Processed < last || state.Total != total || state.Processing > workers {
			t.Fatal("invalid progress counters")
		}
		if state.Processed/10 > last/10 || state.Terminal {
			t.Logf("progress %d/%d (failed %d)", state.Processed, total, state.Failed)
		}
		last = state.Processed
		if state.Terminal {
			final = state
			break
		}
	}
	if final.Status != "done" || final.Done != total || final.Failed != 0 || final.ProgressPercent != 100 || final.Queued != 0 || final.Processing != 0 {
		t.Fatal("100-image batch did not complete successfully")
	}
	t.Logf("processed %d images with %d workers in %.2fs (database processing_ms=%d)", total, workers, time.Since(processingStart).Seconds(), final.ProcessingMS)
	for scanner.Scan() {
		if strings.HasPrefix(scanner.Text(), "data: ") {
			t.Fatal("extra event after terminal")
		}
	}
	if scanner.Err() != nil {
		t.Fatal("SSE did not close cleanly")
	}
	rreq, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/batches/"+batchID, nil)
	resp, err = client.Do(rreq)
	if err != nil {
		t.Fatal("results request failed")
	}
	var data api.BatchResult
	decodeErr = json.NewDecoder(resp.Body).Decode(&data)
	resp.Body.Close()
	if resp.StatusCode != 200 || decodeErr != nil || !data.Terminal || len(data.Images) != total {
		t.Fatal("missing results")
	}
	seen := map[string]bool{}
	outputCount := 0
	for i, item := range data.Images {
		if item.Status != "done" || item.Error != nil || len(item.Outputs) != 3 {
			t.Fatal("image did not produce three results")
		}
		widths := map[int]bool{1280: true, 640: true, 320: true}
		for _, out := range item.Outputs {
			if seen[out.ID] || !widths[out.Width] || out.SizeBytes <= 0 || out.PreviewURL == "" || out.DownloadURL == "" || time.Until(out.ExpiresAt) <= 0 {
				t.Fatal("invalid output metadata")
			}
			seen[out.ID] = true
			delete(widths, out.Width)
			outputCount++
			// Sample the first and last result images at every width. Every output
			// was uploaded and recorded; these six GETs verify actual JPEG bytes.
			if i != 0 && i != total-1 {
				continue
			}
			for _, attachment := range []bool{false, true} {
				url := out.PreviewURL
				if attachment {
					url = out.DownloadURL
				}
				get, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
				downloaded, err := client.Do(get)
				if err != nil {
					t.Fatal("signed GET failed")
				}
				b, e := io.ReadAll(io.LimitReader(downloaded.Body, out.SizeBytes+1))
				downloaded.Body.Close()
				if e != nil || downloaded.StatusCode != 200 || int64(len(b)) != out.SizeBytes {
					t.Fatal("signed response size/status mismatch")
				}
				j, e := jpeg.Decode(bytes.NewReader(b))
				if e != nil || j.Bounds().Dx() != out.Width || j.Bounds().Dy() != out.Width*720/1280 {
					t.Fatal("incorrect JPEG dimensions")
				}
				if attachment {
					kind, params, e := mime.ParseMediaType(downloaded.Header.Get("Content-Disposition"))
					if e != nil || kind != "attachment" || params["filename"] != out.Filename {
						t.Fatal("download name mismatch")
					}
				}
			}
		}
	}
	if outputCount != 300 {
		t.Fatal("expected 300 unique output rows")
	}
	t.Logf("verified %d image results, %d unique output records, and 12 signed GETs; elapsed %.2fs (including upload and verification, excluding cleanup)", total, outputCount, time.Since(start).Seconds())
}

// Both original and deterministic generated-output paths belong to the fixture.
func batch100FixtureKey(key string) (string, bool) {
	parts := strings.Split(key, "/")
	if len(parts) < 5 || parts[0] != "batches" || parts[1] == "" || parts[2] != "images" || parts[3] == "" {
		return "", false
	}
	if len(parts) == 5 && parts[4] == "original" {
		return parts[1], true
	}
	if len(parts) == 6 && parts[4] == "outputs" && (parts[5] == "1.jpg" || parts[5] == "2.jpg" || parts[5] == "3.jpg") {
		return parts[1], true
	}
	return "", false
}

func TestBatch100FixtureKey(t *testing.T) {
	for _, key := range []string{"batches/b/images/i/original", "batches/b/images/i/outputs/1.jpg", "batches/b/images/i/outputs/2.jpg", "batches/b/images/i/outputs/3.jpg"} {
		if id, ok := batch100FixtureKey(key); !ok || id != "b" {
			t.Errorf("valid fixture key rejected: %s", key)
		}
	}
	for _, key := range []string{"other/b/images/i/original", "batches/b/images/i/outputs/4.jpg", "batches/b/images/i/other", "batches/b/images/i/outputs/1.jpg/extra", "batches//images/i/original"} {
		if _, ok := batch100FixtureKey(key); ok {
			t.Errorf("invalid fixture key accepted: %s", key)
		}
	}
}
