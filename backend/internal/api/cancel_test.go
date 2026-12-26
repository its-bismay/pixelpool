package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/its-bismay/pixelpool/backend/internal/db"
)

type cancelFunc func(context.Context, string) (db.BatchState, error)

func (f cancelFunc) CancelBatch(ctx context.Context, id string) (db.BatchState, error) {
	return f(ctx, id)
}

func TestCancelBatchEndpoint(t *testing.T) {
	const id = "00000000-0000-4000-8000-000000000001"
	for _, tc := range []struct {
		name, path string
		state      db.BatchState
		err        error
		want       int
		called     bool
	}{
		{"cancel", id, db.BatchState{BatchID: id, Status: "cancelled", Total: 4, Done: 1}, nil, 200, true},
		{"already cancelled", id, db.BatchState{BatchID: id, Status: "cancelled", Total: 4}, nil, 200, true},
		{"unknown batch", id, db.BatchState{}, db.ErrBatchNotFound, 404, true},
		{"completed batch", id, db.BatchState{BatchID: id, Status: "done"}, db.ErrBatchNotCancellable, 409, true},
		{"database failure", id, db.BatchState{}, errors.New("private database detail"), 503, true},
		{"invalid UUID", "invalid", db.BatchState{}, nil, 400, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			handler := NewHandler(frontend, func(context.Context) error { return nil }, BatchHandlers{Cancel: NewCancelHandler(cancelFunc(func(ctx context.Context, batchID string) (db.BatchState, error) {
				called = true
				if batchID != id {
					t.Error("incorrect batch identifier")
				}
				if _, ok := ctx.Deadline(); !ok {
					t.Error("missing cancellation deadline")
				}
				return tc.state, tc.err
			}))})
			req := httptest.NewRequest(http.MethodPost, "/api/batches/"+tc.path+"/cancel", nil)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != tc.want || called != tc.called {
				t.Fatalf("HTTP %d, want %d", rec.Code, tc.want)
			}
			if strings.Contains(rec.Body.String(), "private database detail") {
				t.Fatal("internal error exposed")
			}
			if tc.want == 200 {
				var got db.BatchState
				if json.Unmarshal(rec.Body.Bytes(), &got) != nil || got.Status != "cancelled" || got.Total != tc.state.Total || got.Done != tc.state.Done {
					t.Fatal("invalid cancel response")
				}
			}
		})
	}
}
