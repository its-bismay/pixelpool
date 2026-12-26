// Package worker processes a durable PostgreSQL queue using one bounded,
// shared pool of goroutines across every batch.
package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"strconv"
	"sync"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/db"
	"github.com/its-bismay/pixelpool/backend/internal/imaging"
)

const (
	defaultJobTimeout = 60 * time.Second
	defaultPoll       = 2 * time.Second
	repositoryTimeout = 10 * time.Second
	cleanupTimeout    = 30 * time.Second
)

type Repository interface {
	ListWork(ctx context.Context, limit int) ([]db.Job, error)
	Claim(ctx context.Context, job db.Job) (bool, error)
	Finish(ctx context.Context, job db.Job, outputs []db.OutputRecord, failure string) (string, error)
	Requeue(ctx context.Context, job db.Job) (string, error)
	CancelBatch(ctx context.Context, id string) (db.BatchState, error)
	ClearCleanup(ctx context.Context, job db.Job) error
}

type ObjectStore interface {
	Open(ctx context.Context, key string) (io.ReadCloser, error)
	Put(ctx context.Context, key string, body io.ReadSeeker, size int64, contentType string) error
	Delete(ctx context.Context, key string) error
}

type Processor func(context.Context, io.Reader) ([]imaging.Output, error)

type Options struct {
	Workers      int
	JobTimeout   time.Duration
	PollInterval time.Duration
	Process      Processor
}

type activeJob struct {
	batchID string
	cancel  context.CancelFunc
}

type Pool struct {
	repo    Repository
	store   ObjectStore
	process Processor
	workers int
	timeout time.Duration
	poll    time.Duration
	ctx     context.Context
	cancel  context.CancelFunc
	jobs    chan db.Job
	wake    chan struct{}
	wg      sync.WaitGroup

	mu        sync.Mutex
	scheduled map[string]struct{}
	active    map[string]activeJob
	pending   map[string]db.Job
	retryAt   map[string]time.Time
}

func Start(ctx context.Context, repo Repository, store ObjectStore, options Options) (*Pool, error) {
	if options.Workers < 1 || options.Workers > 100 {
		return nil, errors.New("worker count must be between 1 and 100")
	}
	if options.JobTimeout <= 0 {
		options.JobTimeout = defaultJobTimeout
	}
	if options.PollInterval <= 0 {
		options.PollInterval = defaultPoll
	}
	if options.Process == nil {
		options.Process = imaging.Process
	}
	workerCtx, cancel := context.WithCancel(ctx)
	p := &Pool{
		repo: repo, store: store, process: options.Process, workers: options.Workers,
		timeout: options.JobTimeout, poll: options.PollInterval,
		ctx: workerCtx, cancel: cancel,
		jobs: make(chan db.Job, options.Workers*2), wake: make(chan struct{}, 1),
		scheduled: make(map[string]struct{}), active: make(map[string]activeJob),
		pending: make(map[string]db.Job), retryAt: make(map[string]time.Time),
	}
	for range p.workers {
		p.wg.Go(p.workerLoop)
	}
	p.wg.Go(p.dispatchLoop)
	return p, nil
}

// Notify is coalesced and non-blocking. Database polling is the fallback when
// an in-process notification is lost, including after interrupted uploads.
func (p *Pool) Notify() {
	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// Stop cancels active work and waits for the dispatcher and every worker.
// Interrupted processing is requeued using a fresh database context.
func (p *Pool) Stop() {
	p.cancel()
	p.wg.Wait()
}

// CancelBatch commits the database cancellation before signalling in-flight
// contexts. The database transaction is authoritative even during a race.
func (p *Pool) CancelBatch(ctx context.Context, id string) (db.BatchState, error) {
	state, err := p.repo.CancelBatch(ctx, id)
	if err != nil {
		return state, err
	}
	var cancels []context.CancelFunc
	p.mu.Lock()
	for _, job := range p.active {
		if job.batchID == state.BatchID {
			cancels = append(cancels, job.cancel)
		}
	}
	p.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	p.Notify()
	return state, nil
}

func (p *Pool) dispatchLoop() {
	ticker := time.NewTicker(p.poll)
	defer ticker.Stop()
	for {
		if p.ctx.Err() != nil {
			return
		}
		p.retryPending()
		p.dispatch()
		select {
		case <-p.ctx.Done():
			return
		case <-ticker.C:
		case <-p.wake:
		}
	}
}

func (p *Pool) dispatch() {
	if len(p.jobs) >= cap(p.jobs) || p.ctx.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(p.ctx, repositoryTimeout)
	jobs, err := p.repo.ListWork(ctx, cap(p.jobs)+p.workers)
	cancel()
	if err != nil {
		if p.ctx.Err() == nil {
			log.Print("could not list image jobs; polling will retry")
		}
		return
	}
	for _, job := range jobs {
		p.mu.Lock()
		_, scheduled := p.scheduled[job.ImageID]
		_, pending := p.pending[job.ImageID]
		cooldown := p.retryAt[job.ImageID]
		if scheduled || pending || time.Now().Before(cooldown) {
			p.mu.Unlock()
			continue
		}
		delete(p.retryAt, job.ImageID)
		p.scheduled[job.ImageID] = struct{}{}
		p.mu.Unlock()
		select {
		case p.jobs <- job:
		case <-p.ctx.Done():
			p.release(job)
			return
		default:
			p.release(job)
			return
		}
	}
}

func (p *Pool) workerLoop() {
	for {
		select {
		case <-p.ctx.Done():
			return
		case job := <-p.jobs:
			if p.ctx.Err() != nil {
				p.release(job)
				return
			}
			p.run(job)
		}
	}
}

func (p *Pool) release(job db.Job) {
	p.mu.Lock()
	delete(p.scheduled, job.ImageID)
	delete(p.active, job.ImageID)
	p.mu.Unlock()
	p.Notify()
}

func (p *Pool) run(job db.Job) {
	defer p.release(job)
	defer func() {
		if recover() != nil {
			// A panic in a dependency must not terminate the worker goroutine.
			// If completion was uncertain, requeue rather than delete outputs.
			log.Print("worker dependency panicked; attempting job requeue")
			p.requeue(job)
		}
	}()
	if job.CleanupOnly {
		p.cleanupOutputs(job)
		return
	}

	ctx, cancel := context.WithTimeout(p.ctx, p.timeout)
	defer cancel()
	// Register before claiming so a concurrent cancellation cannot miss a
	// successfully claimed image between its DB transition and registration.
	p.mu.Lock()
	p.active[job.ImageID] = activeJob{batchID: job.BatchID, cancel: cancel}
	p.mu.Unlock()

	claimed, err := p.repo.Claim(ctx, job)
	if err != nil {
		p.requeue(job)
		return
	}
	if !claimed {
		return
	}

	outputs, failure := p.perform(ctx, job)
	if p.ctx.Err() != nil {
		// Shutdown is not an image failure. A restarted process can retry it.
		p.requeue(job)
		return
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		failure = "image processing timed out"
	} else if ctx.Err() != nil {
		failure = "image processing cancelled"
	}

	// Persist the terminal outcome even when the per-image context expired.
	// Cancellation and completion are serialized inside the repository.
	finishCtx, finishCancel := context.WithTimeout(context.Background(), repositoryTimeout)
	status, err := p.repo.Finish(finishCtx, job, outputs, failure)
	finishCancel()
	if err != nil {
		// Never delete objects after an uncertain commit. A retry will either
		// observe the terminal result or overwrite deterministic output keys.
		p.requeue(job)
		return
	}
	if status == "failed" || status == "cancelled" {
		p.cleanupOutputs(job)
	}
}

// perform recovers panics from decoders or storage for this image alone.
func (p *Pool) perform(ctx context.Context, job db.Job) (records []db.OutputRecord, failure string) {
	defer func() {
		if recover() != nil {
			records, failure = nil, "image processing panicked"
		}
	}()
	body, err := p.store.Open(ctx, job.OriginalKey)
	if err != nil {
		return nil, "could not download original image"
	}
	defer body.Close()
	outputs, err := p.process(ctx, body)
	if err != nil {
		return nil, processingError(err)
	}
	if len(outputs) == 0 || len(outputs) > 3 {
		return nil, "invalid image processing output"
	}
	widths := make(map[int]bool, len(outputs))
	for _, output := range outputs {
		if output.Width < 1 || output.Width > 1280 || output.Height < 1 || len(output.Data) == 0 || widths[output.Width] {
			return nil, "invalid image processing output"
		}
		widths[output.Width] = true
	}
	for i, output := range outputs {
		if ctx.Err() != nil {
			return nil, "image processing interrupted"
		}
		key := outputKey(job, i+1)
		size := int64(len(output.Data))
		if err := p.store.Put(ctx, key, bytes.NewReader(output.Data), size, "image/jpeg"); err != nil {
			return nil, "could not upload processed image"
		}
		records = append(records, db.OutputRecord{Width: output.Width, Key: key, SizeBytes: size})
	}
	return records, ""
}

// Fixed output slots permit idempotent overwrites and complete cleanup even
// after a process crash between PUT and the database transaction.
func outputKey(job db.Job, variant int) string {
	return "batches/" + job.BatchID + "/images/" + job.ImageID + "/outputs/" + strconv.Itoa(variant) + ".jpg"
}

func processingError(err error) string {
	for _, safe := range []error{
		imaging.ErrFileTooLarge, imaging.ErrTooManyPixels, imaging.ErrUnsupportedFormat,
		imaging.ErrInvalidImage, imaging.ErrJPEGDimensions, imaging.ErrReadInput, imaging.ErrEncodeJPEG,
	} {
		if errors.Is(err, safe) {
			return safe.Error()
		}
	}
	return "image processing failed"
}

func (p *Pool) cleanupOutputs(job db.Job) {
	if p.ctx.Err() != nil {
		return // cleanup_pending remains durable for the next startup
	}
	ctx, cancel := context.WithTimeout(p.ctx, cleanupTimeout)
	defer cancel()
	allDeleted := true
	for variant := 1; variant <= 3; variant++ {
		if err := p.store.Delete(ctx, outputKey(job, variant)); err != nil {
			allDeleted = false
		}
		if ctx.Err() != nil {
			allDeleted = false
			break
		}
	}
	if !allDeleted || p.repo.ClearCleanup(ctx, job) != nil {
		p.deferRetry(job)
	}
}

func (p *Pool) deferRetry(job db.Job) {
	p.mu.Lock()
	p.retryAt[job.ImageID] = time.Now().Add(3 * p.poll)
	p.mu.Unlock()
}

func (p *Pool) requeue(job db.Job) {
	ctx, cancel := context.WithTimeout(context.Background(), repositoryTimeout)
	status, err := p.repo.Requeue(ctx, job)
	cancel()
	if err == nil {
		if status == "queued" {
			p.deferRetry(job)
		}
		return
	}
	// Recovery is retried by the dispatcher while the process is alive.
	// A process crash is covered by startup recovery from PostgreSQL.
	p.mu.Lock()
	p.pending[job.ImageID] = job
	p.retryAt[job.ImageID] = time.Now().Add(p.poll)
	p.mu.Unlock()
	log.Print("could not requeue interrupted image; recovery will retry")
}

func (p *Pool) retryPending() {
	p.mu.Lock()
	var jobs []db.Job
	for id, job := range p.pending {
		// Do not race the worker that just registered this pending recovery.
		if _, running := p.scheduled[id]; !running && !time.Now().Before(p.retryAt[id]) {
			jobs = append(jobs, job)
		}
	}
	p.mu.Unlock()
	for _, job := range jobs {
		ctx, cancel := context.WithTimeout(p.ctx, repositoryTimeout)
		_, err := p.repo.Requeue(ctx, job)
		cancel()
		if err != nil {
			p.deferRetry(job)
			return
		}
		p.mu.Lock()
		delete(p.pending, job.ImageID)
		delete(p.retryAt, job.ImageID)
		p.mu.Unlock()
	}
}

func (p *Pool) String() string {
	return fmt.Sprintf("worker pool (%d workers)", p.workers)
}
