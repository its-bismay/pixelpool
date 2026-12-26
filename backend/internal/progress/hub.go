// Package progress publishes latest-state batch snapshots independently of
// the worker pool. Subscriber writes never execute on a worker or poller.
package progress

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/db"
)

const queryTimeout = 5 * time.Second

var ErrUnavailable = errors.New("progress service unavailable")

type Reader interface {
	GetProgress(ctx context.Context, id string) (db.BatchProgress, error)
}

type Update struct {
	Progress db.BatchProgress
	Err      error
}

type Subscription struct {
	Initial db.BatchProgress
	Updates <-chan Update
	close   func()
}

func (s Subscription) Close() {
	if s.close != nil {
		s.close()
	}
}

type topic struct {
	id          string
	ctx         context.Context
	cancel      context.CancelFunc
	latest      db.BatchProgress
	subscribers map[chan Update]struct{}
}

type Hub struct {
	reader Reader
	poll   time.Duration
	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.Mutex
	topics map[string]*topic
	closed bool
	wg     sync.WaitGroup
}

func NewHub(ctx context.Context, reader Reader, interval time.Duration) *Hub {
	if interval <= 0 {
		interval = time.Second
	}
	ctx, cancel := context.WithCancel(ctx)
	return &Hub{reader: reader, poll: interval, ctx: ctx, cancel: cancel, topics: make(map[string]*topic)}
}

// Subscribe gets an initial database snapshot before returning. Multiple
// subscribers share one poller per batch and a bounded latest-only channel.
func (h *Hub) Subscribe(ctx context.Context, id string) (Subscription, error) {
	if err := ctx.Err(); err != nil {
		return Subscription{}, err
	}
	h.mu.Lock()
	if h.closed || h.ctx.Err() != nil {
		h.mu.Unlock()
		return Subscription{}, ErrUnavailable
	}
	if existing := h.topics[id]; existing != nil {
		sub := h.subscribeLocked(existing)
		h.mu.Unlock()
		return sub, nil
	}
	h.mu.Unlock()

	queryCtx, cancel := context.WithTimeout(ctx, queryTimeout)
	stopInitial := context.AfterFunc(h.ctx, cancel)
	initial, err := h.reader.GetProgress(queryCtx, id)
	stopInitial()
	cancel()
	if err != nil {
		return Subscription{}, err
	}
	if ctx.Err() != nil {
		return Subscription{}, ctx.Err()
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.ctx.Err() != nil {
		return Subscription{}, ErrUnavailable
	}
	if initial.Terminal {
		return Subscription{Initial: initial}, nil
	}
	// Another connection may have created a topic while the query ran.
	if existing := h.topics[id]; existing != nil {
		return h.subscribeLocked(existing), nil
	}
	topicCtx, stop := context.WithCancel(h.ctx)
	t := &topic{id: id, ctx: topicCtx, cancel: stop, latest: initial, subscribers: make(map[chan Update]struct{})}
	h.topics[id] = t
	sub := h.subscribeLocked(t)
	h.wg.Go(func() { h.run(t) })
	return sub, nil
}

func (h *Hub) subscribeLocked(t *topic) Subscription {
	ch := make(chan Update, 1)
	t.subscribers[ch] = struct{}{}
	return Subscription{
		Initial: t.latest,
		Updates: ch,
		close: func() {
			h.mu.Lock()
			defer h.mu.Unlock()
			if _, ok := t.subscribers[ch]; !ok {
				return
			}
			delete(t.subscribers, ch)
			close(ch)
			if len(t.subscribers) == 0 {
				h.closeTopicLocked(t)
			}
		},
	}
}

func (h *Hub) run(t *topic) {
	ticker := time.NewTicker(h.poll)
	defer ticker.Stop()
	defer func() {
		h.mu.Lock()
		h.closeTopicLocked(t)
		h.mu.Unlock()
	}()
	for {
		select {
		case <-t.ctx.Done():
			return
		case <-ticker.C:
			queryCtx, cancel := context.WithTimeout(t.ctx, queryTimeout)
			snapshot, err := h.reader.GetProgress(queryCtx, t.id)
			cancel()
			if t.ctx.Err() != nil {
				return
			}
			if err != nil {
				// Close after an explicit error update; EventSource can
				// reconnect and get a fresh database snapshot.
				h.publish(t, Update{Err: err})
				return
			}
			h.publish(t, Update{Progress: snapshot})
			if snapshot.Terminal {
				return
			}
		}
	}
}

func (h *Hub) publish(t *topic, update Update) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.topics[t.id] != t {
		return
	}
	if update.Err == nil {
		if reflect.DeepEqual(t.latest, update.Progress) {
			return
		}
		t.latest = update.Progress
	}
	for ch := range t.subscribers {
		// Never block behind a slow client. Drop only an obsolete full
		// snapshot and retain the latest (including terminal/error updates).
		select {
		case ch <- update:
		default:
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- update:
			default:
			}
		}
	}
	if update.Err != nil || update.Progress.Terminal {
		h.closeTopicLocked(t)
	}
}

func (h *Hub) closeTopicLocked(t *topic) {
	if h.topics[t.id] == t {
		delete(h.topics, t.id)
	}
	t.cancel()
	for ch := range t.subscribers {
		delete(t.subscribers, ch)
		close(ch)
	}
}

// Stop prevents new subscriptions, disconnects all streams, and joins
// pollers before the database pool is closed.
func (h *Hub) Stop() {
	h.mu.Lock()
	h.closed = true
	h.cancel()
	for _, t := range h.topics {
		h.closeTopicLocked(t)
	}
	h.mu.Unlock()
	h.wg.Wait()
}
