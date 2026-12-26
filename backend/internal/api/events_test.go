package api

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/db"
	"github.com/its-bismay/pixelpool/backend/internal/progress"
)

type eventReader struct {
	mu    sync.Mutex
	state db.BatchProgress
	err   error
}

func (r *eventReader) GetProgress(context.Context, string) (db.BatchProgress, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.state, r.err
}
func (r *eventReader) set(s db.BatchProgress, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state = s
	r.err = err
}
func readEvent(scanner *bufio.Scanner) (name, data string, err error) {
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if name != "" {
				return name, data, nil
			}
			continue
		}
		if strings.HasPrefix(line, "event: ") {
			name = strings.TrimPrefix(line, "event: ")
		}
		if strings.HasPrefix(line, "data: ") {
			data = strings.TrimPrefix(line, "data: ")
		}
	}
	if scanner.Err() != nil {
		return "", "", scanner.Err()
	}
	return "", "", io.EOF
}
func expectProgress(t *testing.T, scanner *bufio.Scanner) db.BatchProgress {
	t.Helper()
	name, data, err := readEvent(scanner)
	var state db.BatchProgress
	if err != nil || name != "progress" || json.Unmarshal([]byte(data), &state) != nil {
		t.Fatal("expected progress event")
	}
	return state
}
func TestEventStreamAndReconnect(t *testing.T) {
	r := &eventReader{state: db.BatchProgress{BatchID: resultBatchID, Status: "queued", Total: 1}}
	hub := progress.NewHub(context.Background(), r, 20*time.Millisecond)
	defer hub.Stop()
	server := httptest.NewServer(NewHandler("http://localhost:5173", nil, BatchHandlers{Events: NewEventsHandler(hub, SSEOptions{Heartbeat: 10 * time.Millisecond})}))
	defer server.Close()
	client := &http.Client{Timeout: 5 * time.Second}
	open := func() *http.Response {
		t.Helper()
		req, _ := http.NewRequest("GET", server.URL+"/api/batches/"+resultBatchID+"/events", nil)
		req.Header.Set("Origin", "http://localhost:5173")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal("could not open event stream")
		}
		if resp.StatusCode != 200 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") || resp.Header.Get("Access-Control-Allow-Origin") != "http://localhost:5173" {
			resp.Body.Close()
			t.Fatal("incorrect event stream headers")
		}
		return resp
	}
	resp := open()
	defer resp.Body.Close()
	scanner := bufio.NewScanner(resp.Body)
	if s := expectProgress(t, scanner); s.Status != "queued" {
		t.Fatal("missing initial state")
	}
	if !scanner.Scan() || scanner.Text() != ": keep-alive" {
		t.Fatal("missing idle heartbeat")
	}
	r.set(db.BatchProgress{Status: "processing", Total: 1, Processing: 1}, nil)
	if s := expectProgress(t, scanner); s.Status != "processing" {
		t.Fatal("missing processing state")
	}
	r.set(db.BatchProgress{Status: "done", Total: 1, Done: 1, Terminal: true}, nil)
	if s := expectProgress(t, scanner); !s.Terminal || s.Done != 1 {
		t.Fatal("missing terminal state")
	}
	if _, _, err := readEvent(scanner); err != io.EOF {
		t.Fatal("terminal stream did not close")
	}
	again := open()
	defer again.Body.Close()
	if s := expectProgress(t, bufio.NewScanner(again.Body)); !s.Terminal {
		t.Fatal("reconnect missed terminal state")
	}
}
func TestEventErrors(t *testing.T) {
	r := &eventReader{err: db.ErrBatchNotFound}
	h := progress.NewHub(context.Background(), r, 10*time.Millisecond)
	defer h.Stop()
	handler := NewHandler("", nil, BatchHandlers{Events: NewEventsHandler(h, SSEOptions{})})
	for _, tc := range []struct {
		id   string
		code int
	}{{"bad", 400}, {resultBatchID, 404}} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/batches/"+tc.id+"/events", nil))
		if rec.Code != tc.code {
			t.Fatalf("expected %d, got %d", tc.code, rec.Code)
		}
	}
	r.set(db.BatchProgress{Status: "queued"}, nil)
	server := httptest.NewServer(handler)
	defer server.Close()
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(server.URL + "/api/batches/" + resultBatchID + "/events")
	if err != nil {
		t.Fatal("could not open stream")
	}
	defer resp.Body.Close()
	scanner := bufio.NewScanner(resp.Body)
	expectProgress(t, scanner)
	r.set(db.BatchProgress{}, errors.New("private connection details"))
	name, data, err := readEvent(scanner)
	if err != nil || name != "unavailable" || strings.Contains(data, "private connection details") {
		t.Fatal("unexpected stream error")
	}
	if _, _, err := readEvent(scanner); err != io.EOF {
		t.Fatal("stream not closed after error")
	}
}

// Simulate a client whose first write stalls. The other connection must
// still receive the terminal snapshot and finish before that write resumes.
type blockedWriter struct {
	*httptest.ResponseRecorder
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (w *blockedWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.entered); <-w.release })
	return w.ResponseRecorder.Write(p)
}
func TestSlowEventWriterDoesNotBlockOtherClients(t *testing.T) {
	r := &eventReader{state: db.BatchProgress{Status: "queued", Total: 1}}
	hub := progress.NewHub(context.Background(), r, 10*time.Millisecond)
	defer hub.Stop()
	h := NewHandler("", nil, BatchHandlers{Events: NewEventsHandler(hub, SSEOptions{})})
	blocked := &blockedWriter{ResponseRecorder: httptest.NewRecorder(), entered: make(chan struct{}), release: make(chan struct{})}
	finished := make(chan struct{})
	defer func() { close(blocked.release); <-finished }()
	go func() {
		defer close(finished)
		h.ServeHTTP(blocked, httptest.NewRequest("GET", "/api/batches/"+resultBatchID+"/events", nil))
	}()
	select {
	case <-blocked.entered:
	case <-time.After(time.Second):
		t.Fatal("first SSE writer did not block")
	}
	server := httptest.NewServer(h)
	defer server.Close()
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get(server.URL + "/api/batches/" + resultBatchID + "/events")
	if err != nil {
		t.Fatal("other SSE connection blocked")
	}
	defer resp.Body.Close()
	scanner := bufio.NewScanner(resp.Body)
	if state := expectProgress(t, scanner); state.Status != "queued" {
		t.Fatal("second connection did not receive snapshot")
	}
	r.set(db.BatchProgress{Status: "done", Total: 1, Done: 1, Terminal: true}, nil)
	if state := expectProgress(t, scanner); !state.Terminal {
		t.Fatal("slow writer blocked terminal progress")
	}
	if _, _, err := readEvent(scanner); err != io.EOF {
		t.Fatal("other stream did not close")
	}
}
