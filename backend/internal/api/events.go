package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/progress"
)

type ProgressSubscriber interface {
	Subscribe(context.Context, string) (progress.Subscription, error)
}

type SSEOptions struct {
	Heartbeat    time.Duration
	WriteTimeout time.Duration
}

func NewEventsHandler(hub ProgressSubscriber, options SSEOptions) http.Handler {
	if options.Heartbeat <= 0 {
		options.Heartbeat = 15 * time.Second
	}
	if options.WriteTimeout <= 0 {
		options.WriteTimeout = 5 * time.Second
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "expected GET"})
			return
		}
		id := r.PathValue("id")
		if !uuidPattern.MatchString(id) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid batch identifier"})
			return
		}
		if _, ok := w.(http.Flusher); !ok {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "event streaming unavailable"})
			return
		}

		sub, err := hub.Subscribe(r.Context(), strings.ToLower(id))
		if err != nil {
			batchReadError(w, err)
			return
		}
		defer sub.Close()

		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache, no-store")
		w.Header().Set("X-Accel-Buffering", "no")

		initial, err := eventMessage("progress", sub.Initial)
		if err != nil {
			return
		}
		initial = append([]byte("retry: 1000\n"), initial...)
		controller := http.NewResponseController(w)
		if err := streamWrite(w, controller, options.WriteTimeout, initial); err != nil || sub.Initial.Terminal {
			return
		}

		heartbeat := time.NewTicker(options.Heartbeat)
		defer heartbeat.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-heartbeat.C:
				if streamWrite(w, controller, options.WriteTimeout, []byte(": keep-alive\n\n")) != nil {
					return
				}
			case update, open := <-sub.Updates:
				if !open {
					return
				}
				if update.Err != nil {
					message, _ := eventMessage("unavailable", map[string]string{"error": "progress temporarily unavailable"})
					_ = streamWrite(w, controller, options.WriteTimeout, message)
					return
				}
				message, err := eventMessage("progress", update.Progress)
				if err != nil || streamWrite(w, controller, options.WriteTimeout, message) != nil || update.Progress.Terminal {
					return
				}
			}
		}
	})
}

func eventMessage(name string, value any) ([]byte, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	// JSON marshaling escapes embedded newlines; one data line is a complete
	// snapshot. Event IDs and replay storage are unnecessary on reconnect.
	message := append([]byte("event: "+name+"\ndata: "), data...)
	return append(message, '\n', '\n'), nil
}

// The response controller applies a per-write deadline to native net/http
// responses. Clear it after each successful flush so idle periods do not
// expire a healthy connection.
func streamWrite(w http.ResponseWriter, controller *http.ResponseController, timeout time.Duration, message []byte) error {
	err := controller.SetWriteDeadline(time.Now().Add(timeout))
	if err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	defer func() { _ = controller.SetWriteDeadline(time.Time{}) }()
	n, err := w.Write(message)
	if err != nil {
		return err
	}
	if n != len(message) {
		return io.ErrShortWrite
	}
	return controller.Flush()
}
