package db

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/config"
)

func TestLiveProcessingTransitions(t *testing.T) {
	if os.Getenv("PIXELPOOL_INTEGRATION") != "1" {
		t.Skip("set PIXELPOOL_INTEGRATION=1 to test processing transitions")
	}
	cfg, err := config.Load("../../.env")
	if err != nil {
		t.Fatal("could not load integration configuration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	pool, err := Open(ctx, cfg.DatabaseURL)
	if err != nil {
		t.Fatal("could not connect to Neon")
	}
	t.Cleanup(pool.Close)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	repo := NewProcessingRepository(pool)
	uploads := NewUploadRepository(pool)

	newID := func() string {
		var id string
		if err := pool.QueryRow(ctx, "SELECT gen_random_uuid()::text").Scan(&id); err != nil {
			t.Fatal("could not generate fixture id")
		}
		return id
	}
	makeBatch := func(total int) (string, []Job) {
		id := newID()
		if err := uploads.CreateUploadingBatch(ctx, id, 4); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 20*time.Second)
			defer stop()
			if _, err := pool.Exec(cleanup, "DELETE FROM batches WHERE id=$1", id); err != nil {
				t.Error("fixture cleanup failed")
			}
		})
		var jobs []Job
		for range total {
			imageID := newID()
			key := "phase4-fixture/" + id + "/" + imageID
			if err := uploads.AddUploadingImage(ctx, id, imageID, "fixture.png", key); err != nil {
				t.Fatal(err)
			}
			jobs = append(jobs, Job{BatchID: id, ImageID: imageID, OriginalKey: key})
		}
		if err := uploads.QueueUpload(ctx, id, total); err != nil {
			t.Fatal(err)
		}
		return id, jobs
	}
	batch, jobs := makeBatch(3)
	another, otherJobs := makeBatch(1)
	if claimed, err := repo.Claim(ctx, otherJobs[0]); err != nil || !claimed {
		t.Fatal("could not claim isolated fixture")
	}

	var claims atomic.Int32
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			claimed, err := repo.Claim(ctx, jobs[0])
			if err != nil {
				t.Error("concurrent claim failed")
			}
			if claimed {
				claims.Add(1)
			}
		})
	}
	wg.Wait()
	if claims.Load() != 1 {
		t.Fatalf("concurrent claims = %d, want 1", claims.Load())
	}
	outputs := []OutputRecord{{Width: 320, Key: "phase4-fixture/" + batch + "/result.jpg", SizeBytes: 100}}
	for range 2 {
		if status, err := repo.Finish(ctx, jobs[0], outputs, ""); err != nil || status != "done" {
			t.Fatal("idempotent completion failed")
		}
	}
	var done, failed, count int
	var status string
	if err := pool.QueryRow(ctx, "SELECT status,done,failed FROM batches WHERE id=$1", batch).Scan(&status, &done, &failed); err != nil || status != "processing" || done != 1 || failed != 0 {
		t.Fatal("duplicate completion changed counters")
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM outputs WHERE image_id=$1", jobs[0].ImageID).Scan(&count); err != nil || count != 1 {
		t.Fatal("duplicate completion created extra output rows")
	}
	t.Log("concurrent job claiming and exact-once database completion verified")

	if claimed, err := repo.Claim(ctx, jobs[1]); err != nil || !claimed {
		t.Fatal("second claim failed")
	}
	// Scope the actual recovery implementation to our fixture, avoiding
	// disruption to any user-created batches sharing the database.
	if err := repo.recover(ctx, batch); err != nil {
		t.Fatal(err)
	}
	available, err := repo.listWork(ctx, 10, batch)
	if err != nil || len(available) != 2 {
		t.Fatal("recovery must requeue only unfinished images")
	}
	if err := pool.QueryRow(ctx, "SELECT status FROM batches WHERE id=$1", another).Scan(&status); err != nil || status != "processing" {
		t.Fatal("scoped recovery touched the unrelated fixture")
	}
	var pending bool
	if err := pool.QueryRow(ctx, "SELECT status,cleanup_pending FROM images WHERE id=$1", jobs[1].ImageID).Scan(&status, &pending); err != nil || status != "queued" || !pending {
		t.Fatal("interrupted image was not recoverable")
	}
	if claimed, err := repo.Claim(ctx, jobs[1]); err != nil || !claimed {
		t.Fatal("recovered image cannot be reclaimed")
	}
	if status, err := repo.Finish(ctx, jobs[1], nil, "test failure"); err != nil || status != "failed" {
		t.Fatal("failed image transition failed")
	}
	if err := repo.ClearCleanup(ctx, jobs[1]); err != nil {
		t.Fatal(err)
	}
	t.Log("scoped restart recovery and failed-image cleanup state verified")

	if claimed, err := repo.Claim(ctx, jobs[2]); err != nil || !claimed {
		t.Fatal("third claim failed")
	}
	cancelled, err := repo.CancelBatch(ctx, batch)
	if err != nil || cancelled.Status != "cancelled" || cancelled.Done != 1 || cancelled.Failed != 1 {
		t.Fatal("batch cancellation was not atomic")
	}
	if status, err := repo.Finish(ctx, jobs[2], outputs, ""); err != nil || status != "cancelled" {
		t.Fatal("late completion overwrote cancellation")
	}
	if status, err := repo.Requeue(ctx, jobs[2]); err != nil || status != "cancelled" {
		t.Fatal("cancelled image was requeued")
	}
	if _, err := repo.CancelBatch(ctx, batch); err != nil {
		t.Fatal("repeat cancellation failed")
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM outputs WHERE image_id=$1", jobs[2].ImageID).Scan(&count); err != nil || count != 0 {
		t.Fatal("cancelled image published outputs")
	}
	if err := repo.ClearCleanup(ctx, jobs[2]); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.CancelBatch(ctx, newID()); !errors.Is(err, ErrBatchNotFound) {
		t.Fatal("unknown batch was not detected")
	}
	results := NewResultsRepository(pool)
	snapshot, err := results.GetBatch(ctx, batch)
	if err != nil || snapshot.Progress.Status != "cancelled" || !snapshot.Progress.Terminal || snapshot.Progress.Done != 1 || snapshot.Progress.Failed != 1 || snapshot.Progress.Cancelled != 1 || snapshot.Progress.Processed != 2 || snapshot.Progress.ProgressPercent != 66 || len(snapshot.Images) != 3 {
		t.Fatal("cancelled batch result counters incorrect")
	}
	for _, image := range snapshot.Images {
		switch image.Status {
		case "done":
			if len(image.Outputs) != 1 {
				t.Fatal("completed output missing")
			}
		case "failed":
			if image.Error == nil || *image.Error != "test failure" || len(image.Outputs) != 0 {
				t.Fatal("failed result incorrect")
			}
		case "cancelled":
			if len(image.Outputs) != 0 {
				t.Fatal("cancelled output exposed")
			}
		default:
			t.Fatal("unexpected image state")
		}
	}
	progress, err := results.GetProgress(ctx, batch)
	if err != nil || progress.Status != snapshot.Progress.Status || progress.Processed != 2 || progress.ProcessingMS != snapshot.Progress.ProcessingMS {
		t.Fatal("progress and results disagree")
	}
	t.Log("cancellation preserves completed counters, prevents late writes and exposes consistent results")

	// Verify recovery of upload-cleanup metadata left by a previous process.
	abandoned := newID()
	if err := uploads.CreateUploadingBatch(ctx, abandoned, 4); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 20*time.Second)
		defer stop()
		if _, err := pool.Exec(cleanup, "DELETE FROM batches WHERE id=$1", abandoned); err != nil {
			t.Error("abandoned fixture cleanup failed")
		}
	})
	empty, err := results.GetBatch(ctx, abandoned)
	if err != nil || empty.Progress.Status != "uploading" || len(empty.Images) != 0 || empty.Images == nil {
		t.Fatal("empty uploading batch snapshot invalid")
	}
	key := "phase4-fixture/" + abandoned + "/original"
	if err := uploads.AddUploadingImage(ctx, abandoned, newID(), "fixture.png", key); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		keys, claimed, err := uploads.AbortUpload(ctx, abandoned)
		if err != nil || !claimed || len(keys) != 1 || keys[0] != key {
			t.Fatal("interrupted upload cleanup is not retryable")
		}
	}
	if err := uploads.DeleteAbortedUpload(ctx, abandoned); err != nil {
		t.Fatal(err)
	}
	t.Log("interrupted upload cleanup can be resumed safely")
}
