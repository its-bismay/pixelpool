package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/db"
	"github.com/its-bismay/pixelpool/backend/internal/imaging"
)

type memImage struct {
	job             db.Job
	status, failure string
	pending         bool
	outputs         []db.OutputRecord
	claims          int
}

type memRepo struct {
	mu                                        sync.Mutex
	images                                    map[string]*memImage
	batches                                   map[string]*db.BatchState
	finishBefore, finishAfter, requeueFailure bool
}

func newMemRepo() *memRepo {
	return &memRepo{images: make(map[string]*memImage), batches: make(map[string]*db.BatchState)}
}

func (r *memRepo) add(batch, id string) db.Job {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.batches[batch] == nil {
		r.batches[batch] = &db.BatchState{BatchID: batch, Status: "queued"}
	}
	r.batches[batch].Total++
	job := db.Job{BatchID: batch, ImageID: id, OriginalKey: "original/" + id}
	r.images[id] = &memImage{job: job, status: "queued"}
	return job
}

func (r *memRepo) ListWork(ctx context.Context, limit int) ([]db.Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var jobs []db.Job
	for _, img := range r.images {
		batch := r.batches[img.job.BatchID]
		if img.status == "queued" && (batch.Status == "queued" || batch.Status == "processing") {
			jobs = append(jobs, img.job)
		} else if img.pending && (img.status == "failed" || img.status == "cancelled") {
			j := img.job
			j.CleanupOnly = true
			jobs = append(jobs, j)
		}
	}
	sort.Slice(jobs, func(i, j int) bool {
		if jobs[i].CleanupOnly != jobs[j].CleanupOnly {
			return !jobs[i].CleanupOnly
		}
		return jobs[i].ImageID < jobs[j].ImageID
	})
	if len(jobs) > limit {
		jobs = jobs[:limit]
	}
	return jobs, nil
}
func (r *memRepo) Claim(ctx context.Context, j db.Job) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	img := r.images[j.ImageID]
	b := r.batches[j.BatchID]
	if img.status != "queued" || (b.Status != "queued" && b.Status != "processing") {
		return false, nil
	}
	img.status = "processing"
	img.pending = true
	img.claims++
	b.Status = "processing"
	return true, nil
}
func (r *memRepo) Finish(_ context.Context, j db.Job, outputs []db.OutputRecord, failure string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	img := r.images[j.ImageID]
	b := r.batches[j.BatchID]
	if img.status != "processing" {
		return img.status, nil
	}
	if r.finishBefore {
		r.finishBefore = false
		return "", errors.New("simulated commit failure")
	}
	if failure == "" {
		img.status = "done"
		img.outputs = append([]db.OutputRecord(nil), outputs...)
		img.pending = false
		b.Done++
	} else {
		img.status = "failed"
		img.failure = failure
		img.outputs = nil
		b.Failed++
	}
	if b.Done+b.Failed == b.Total {
		b.Status = "done"
		if b.Failed > 0 {
			b.Status = "failed"
		}
	}
	if r.finishAfter {
		r.finishAfter = false
		return "", errors.New("simulated lost commit response")
	}
	return img.status, nil
}
func (r *memRepo) Requeue(_ context.Context, j db.Job) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	img := r.images[j.ImageID]
	if r.requeueFailure {
		r.requeueFailure = false
		return "", errors.New("temporary database failure")
	}
	if img.status == "processing" {
		img.status = "queued"
	}
	return img.status, nil
}
func (r *memRepo) CancelBatch(_ context.Context, id string) (db.BatchState, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	// PostgreSQL returns UUIDs in canonical lowercase form.
	id = strings.ToLower(id)
	b := r.batches[id]
	if b == nil {
		return db.BatchState{}, db.ErrBatchNotFound
	}
	if b.Status == "cancelled" {
		return *b, nil
	}
	if b.Status != "queued" && b.Status != "processing" {
		return *b, db.ErrBatchNotCancellable
	}
	b.Status = "cancelled"
	for _, img := range r.images {
		if img.job.BatchID == id && (img.status == "queued" || img.status == "processing") {
			img.status = "cancelled"
			img.outputs = nil
		}
	}
	return *b, nil
}
func (r *memRepo) ClearCleanup(_ context.Context, j db.Job) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.images[j.ImageID].pending = false
	return nil
}
func (r *memRepo) snapshot(id string) memImage {
	r.mu.Lock()
	defer r.mu.Unlock()
	return *r.images[id]
}
func (r *memRepo) batch(id string) db.BatchState {
	r.mu.Lock()
	defer r.mu.Unlock()
	return *r.batches[id]
}

type memStore struct {
	mu             sync.Mutex
	objects        map[string][]byte
	puts           map[string]int
	failKey        string
	failDeleteOnce bool
}

func newMemStore() *memStore {
	return &memStore{objects: make(map[string][]byte), puts: make(map[string]int)}
}
func (s *memStore) add(job db.Job, content string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[job.OriginalKey] = []byte(content)
}
func (s *memStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.objects[key]
	if !ok {
		return nil, errors.New("missing object")
	}
	return io.NopCloser(bytes.NewReader(bytes.Clone(data))), nil
}
func (s *memStore) Put(ctx context.Context, key string, r io.ReadSeeker, size int64, contentType string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	data, err := io.ReadAll(r)
	if err != nil || int64(len(data)) != size || contentType != "image/jpeg" {
		return errors.New("invalid put")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[key] = data
	s.puts[key]++
	if key == s.failKey {
		return errors.New("PUT response lost")
	}
	return nil
}
func (s *memStore) Delete(ctx context.Context, key string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failDeleteOnce {
		s.failDeleteOnce = false
		return errors.New("temporary delete error")
	}
	delete(s.objects, key)
	return nil
}
func (s *memStore) exists(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.objects[key]
	return ok
}
func (s *memStore) putCount(key string) int { s.mu.Lock(); defer s.mu.Unlock(); return s.puts[key] }

func successfulOutputs() []imaging.Output {
	return []imaging.Output{{Width: 1280, Height: 720, Data: []byte("large")}, {Width: 640, Height: 360, Data: []byte("medium")}, {Width: 320, Height: 180, Data: []byte("small")}}
}
func simpleProcessor(context.Context, io.Reader) ([]imaging.Output, error) {
	return successfulOutputs(), nil
}
func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not reached before deadline")
}
func startTestPool(t *testing.T, r *memRepo, s *memStore, n int, timeout time.Duration, process Processor) *Pool {
	t.Helper()
	p, err := Start(context.Background(), r, s, Options{Workers: n, JobTimeout: timeout, PollInterval: 5 * time.Millisecond, Process: process})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Stop)
	return p
}
func TestSharedPoolProcesses100Images(t *testing.T) {
	r, s := newMemRepo(), newMemStore()
	var jobs []db.Job
	for i := 0; i < 100; i++ {
		batch := "batch-a"
		if i >= 50 {
			batch = "batch-b"
		}
		j := r.add(batch, fmt.Sprintf("image-%03d", i))
		s.add(j, "original")
		jobs = append(jobs, j)
	}
	var active, maximum atomic.Int32
	process := func(ctx context.Context, _ io.Reader) ([]imaging.Output, error) {
		n := active.Add(1)
		defer active.Add(-1)
		for old := maximum.Load(); n > old && !maximum.CompareAndSwap(old, n); old = maximum.Load() {
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(3 * time.Millisecond):
		}
		return successfulOutputs(), nil
	}
	startTestPool(t, r, s, 4, time.Second, process)
	waitFor(t, func() bool { return r.batch("batch-a").Status == "done" && r.batch("batch-b").Status == "done" })
	if maximum.Load() != 4 {
		t.Fatalf("peak active workers = %d, want 4", maximum.Load())
	}
	for _, j := range jobs {
		img := r.snapshot(j.ImageID)
		if img.claims != 1 || len(img.outputs) != 3 || img.pending {
			t.Fatal("image not completed exactly once")
		}
		for i := 1; i <= 3; i++ {
			if s.putCount(outputKey(j, i)) != 1 {
				t.Fatal("unexpected duplicate output write")
			}
		}
	}
	if r.batch("batch-a").Done != 50 || r.batch("batch-b").Done != 50 {
		t.Fatal("incorrect batch progress")
	}
}

func TestFailuresAndPanicsAreIsolated(t *testing.T) {
	r, s := newMemRepo(), newMemStore()
	for _, id := range []string{"bad", "panic", "success"} {
		s.add(r.add("batch", id), id)
	}
	process := func(_ context.Context, body io.Reader) ([]imaging.Output, error) {
		data, _ := io.ReadAll(body)
		switch string(data) {
		case "bad":
			return nil, imaging.ErrInvalidImage
		case "panic":
			panic("private panic details")
		}
		return successfulOutputs(), nil
	}
	startTestPool(t, r, s, 2, time.Second, process)
	waitFor(t, func() bool {
		return r.batch("batch").Status == "failed" && !r.snapshot("bad").pending && !r.snapshot("panic").pending
	})
	b := r.batch("batch")
	if b.Done != 1 || b.Failed != 2 || r.snapshot("success").status != "done" {
		t.Fatal("one image failure stopped other images")
	}
	if r.snapshot("panic").failure != "image processing panicked" || r.snapshot("bad").failure != imaging.ErrInvalidImage.Error() {
		t.Fatal("incorrect failure message")
	}
}

func TestPerImageTimeout(t *testing.T) {
	r, s := newMemRepo(), newMemStore()
	j := r.add("batch", "timed")
	s.add(j, "input")
	startTestPool(t, r, s, 1, 25*time.Millisecond, func(ctx context.Context, _ io.Reader) ([]imaging.Output, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	waitFor(t, func() bool { return r.snapshot(j.ImageID).status == "failed" && !r.snapshot(j.ImageID).pending })
	if r.snapshot(j.ImageID).failure != "image processing timed out" || r.batch("batch").Failed != 1 {
		t.Fatal("per-image deadline not persisted as failure")
	}
}

func TestPartialOutputCleanupRetries(t *testing.T) {
	r, s := newMemRepo(), newMemStore()
	j := r.add("batch", "broken")
	s.add(j, "input")
	s.failKey = outputKey(j, 2)
	s.failDeleteOnce = true
	startTestPool(t, r, s, 1, time.Second, simpleProcessor)
	waitFor(t, func() bool { return r.snapshot(j.ImageID).status == "failed" && !r.snapshot(j.ImageID).pending })
	for i := 1; i <= 3; i++ {
		if s.exists(outputKey(j, i)) {
			t.Fatal("partial output was not removed")
		}
	}
	if len(r.snapshot(j.ImageID).outputs) != 0 {
		t.Fatal("partial metadata was recorded")
	}
}

func TestCancelRunningAndQueuedImages(t *testing.T) {
	r, s := newMemRepo(), newMemStore()
	for i := 0; i < 6; i++ {
		j := r.add("batch", fmt.Sprintf("image-%d", i))
		s.add(j, "input")
	}
	started := make(chan struct{}, 1)
	cancelled := make(chan struct{}, 1)
	p := startTestPool(t, r, s, 1, time.Second, func(ctx context.Context, _ io.Reader) ([]imaging.Output, error) {
		started <- struct{}{}
		<-ctx.Done()
		cancelled <- struct{}{}
		return nil, ctx.Err()
	})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("worker never started")
	}
	state, err := p.CancelBatch(context.Background(), "BATCH")
	if err != nil || state.Status != "cancelled" || state.Done != 0 || state.Failed != 0 {
		t.Fatal("batch cancellation failed")
	}
	select {
	case <-cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("active context not cancelled")
	}
	waitFor(t, func() bool {
		for i := 0; i < 6; i++ {
			img := r.snapshot(fmt.Sprintf("image-%d", i))
			if img.status != "cancelled" || img.pending {
				return false
			}
		}
		return true
	})
	state, err = p.CancelBatch(context.Background(), "batch")
	if err != nil || state.Status != "cancelled" {
		t.Fatal("cancellation must be idempotent")
	}
	for i := 1; i < 6; i++ {
		if r.snapshot(fmt.Sprintf("image-%d", i)).claims != 0 {
			t.Fatal("queued cancelled image was processed")
		}
	}
}

func TestShutdownRequeuesAndRestartOverwrites(t *testing.T) {
	r, s := newMemRepo(), newMemStore()
	j := r.add("batch", "restart")
	s.add(j, "input")
	// Simulate a partial output preceding an interrupted attempt.
	s.objects[outputKey(j, 1)] = []byte("stale")
	started := make(chan struct{}, 1)
	p := startTestPool(t, r, s, 1, time.Second, func(ctx context.Context, _ io.Reader) ([]imaging.Output, error) {
		started <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("worker never started")
	}
	p.Stop()
	if r.snapshot(j.ImageID).status != "queued" || r.batch("batch").Failed != 0 {
		t.Fatal("shutdown must requeue in-flight work")
	}
	startTestPool(t, r, s, 1, time.Second, simpleProcessor)
	waitFor(t, func() bool { return r.batch("batch").Status == "done" })
	img := r.snapshot(j.ImageID)
	if img.claims != 2 || len(img.outputs) != 3 || r.batch("batch").Done != 1 {
		t.Fatal("recovered image was not completed exactly once")
	}
	s.mu.Lock()
	got := string(s.objects[outputKey(j, 1)])
	s.mu.Unlock()
	if got != "large" {
		t.Fatal("deterministic output key was not overwritten")
	}
}

func TestAmbiguousCompletion(t *testing.T) {
	for _, after := range []bool{false, true} {
		name := "before commit"
		if after {
			name = "after commit"
		}
		t.Run(name, func(t *testing.T) {
			r, s := newMemRepo(), newMemStore()
			j := r.add("batch", "image")
			s.add(j, "input")
			r.finishBefore = !after
			r.finishAfter = after
			r.requeueFailure = !after
			startTestPool(t, r, s, 1, time.Second, simpleProcessor)
			waitFor(t, func() bool { return r.batch("batch").Status == "done" })
			if r.batch("batch").Done != 1 || len(r.snapshot(j.ImageID).outputs) != 3 {
				t.Fatal("ambiguous commit duplicated counts or outputs")
			}
			want := 2
			if after {
				want = 1
			}
			if r.snapshot(j.ImageID).claims != want {
				t.Fatal("unexpected number of claims")
			}
			for i := 1; i <= 3; i++ {
				if !s.exists(outputKey(j, i)) || s.putCount(outputKey(j, i)) != want {
					t.Fatal("wrong deterministic output recovery")
				}
			}
		})
	}
}

func TestInvalidWorkerCount(t *testing.T) {
	for _, n := range []int{0, -1, 101} {
		if _, err := Start(context.Background(), newMemRepo(), newMemStore(), Options{Workers: n}); err == nil {
			t.Fatal("invalid worker count accepted")
		}
	}
}

func TestOutputKeysDoNotUseFilename(t *testing.T) {
	job := db.Job{BatchID: "batch-id", ImageID: "image-id", OriginalKey: "untrusted-name.jpg"}
	for i := 1; i <= 3; i++ {
		if strings.Contains(outputKey(job, i), "untrusted") {
			t.Fatal("key contains original filename")
		}
	}
}
