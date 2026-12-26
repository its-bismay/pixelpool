package progress

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/db"
)

type testReader struct {
	mu    sync.Mutex
	state db.BatchProgress
	err   error
	calls int
}

func (r *testReader) GetProgress(context.Context, string) (db.BatchProgress, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	return r.state, r.err
}
func (r *testReader) set(state db.BatchProgress, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state, r.err = state, err
}
func (r *testReader) count() int { r.mu.Lock(); defer r.mu.Unlock(); return r.calls }
func receive(t *testing.T, s Subscription) Update {
	t.Helper()
	select {
	case u, ok := <-s.Updates:
		if !ok {
			t.Fatal("unexpected closed stream")
		}
		return u
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for update")
		return Update{}
	}
}
func assertClosed(t *testing.T, s Subscription) {
	t.Helper()
	select {
	case _, ok := <-s.Updates:
		if ok {
			t.Fatal("expected closed stream")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not close")
	}
}
func subscribe(t *testing.T, h *Hub) Subscription {
	t.Helper()
	s, err := h.Subscribe(context.Background(), "batch")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}
func TestHubSharedPollerAndSlowSubscriber(t *testing.T) {
	r := &testReader{state: db.BatchProgress{Status: "queued", Total: 3}}
	h := NewHub(context.Background(), r, 30*time.Millisecond)
	defer h.Stop()
	slow, fast := subscribe(t, h), subscribe(t, h)
	if r.count() != 1 || slow.Initial.Status != "queued" || fast.Initial != slow.Initial {
		t.Fatal("subscribers did not share initial snapshot")
	}
	for i := 1; i <= 3; i++ {
		state := db.BatchProgress{Status: "processing", Total: 3, Done: i}
		if i == 3 {
			state.Status = "done"
			state.Terminal = true
		}
		r.set(state, nil)
		if got := receive(t, fast); got.Err != nil || got.Progress != state {
			t.Fatal("fast subscriber missed state")
		}
	}
	if got := receive(t, slow); !got.Progress.Terminal || got.Progress.Done != 3 {
		t.Fatal("slow subscriber did not receive latest terminal state")
	}
	assertClosed(t, slow)
	assertClosed(t, fast)
	reconnect := subscribe(t, h)
	if !reconnect.Initial.Terminal || reconnect.Updates != nil {
		t.Fatal("reconnect to terminal batch started a poller")
	}
}
func TestHubDisconnectAndReconnect(t *testing.T) {
	r := &testReader{state: db.BatchProgress{Status: "queued"}}
	h := NewHub(context.Background(), r, time.Hour)
	defer h.Stop()
	first := subscribe(t, h)
	first.Close()
	assertClosed(t, first)
	r.set(db.BatchProgress{Status: "processing"}, nil)
	next := subscribe(t, h)
	if next.Initial.Status != "processing" || r.count() != 2 {
		t.Fatal("reconnect did not read fresh snapshot")
	}
	h.Stop()
	assertClosed(t, next)
	if _, err := h.Subscribe(context.Background(), "batch"); !errors.Is(err, ErrUnavailable) {
		t.Fatal("stopped hub accepted subscription")
	}
}
func TestHubTransientError(t *testing.T) {
	r := &testReader{state: db.BatchProgress{Status: "queued"}}
	h := NewHub(context.Background(), r, 10*time.Millisecond)
	defer h.Stop()
	s := subscribe(t, h)
	e := errors.New("temporary DB error")
	r.set(db.BatchProgress{}, e)
	if got := receive(t, s); !errors.Is(got.Err, e) {
		t.Fatal("missing error update")
	}
	assertClosed(t, s)
	r.set(db.BatchProgress{Status: "done", Terminal: true}, nil)
	next := subscribe(t, h)
	if !next.Initial.Terminal {
		t.Fatal("reconnect failed")
	}
}
