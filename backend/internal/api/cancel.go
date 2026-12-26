package api

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/db"
)

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

type BatchCanceler interface {
	CancelBatch(ctx context.Context, id string) (db.BatchState, error)
}

func NewCancelHandler(canceler BatchCanceler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !uuidPattern.MatchString(id) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid batch identifier"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		state, err := canceler.CancelBatch(ctx, id)
		switch {
		case errors.Is(err, db.ErrBatchNotFound):
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "batch not found"})
		case errors.Is(err, db.ErrBatchNotCancellable):
			writeJSON(w, http.StatusConflict, map[string]string{"error": "batch cannot be cancelled", "status": state.Status})
		case err != nil:
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "database temporarily unavailable"})
		default:
			writeJSON(w, http.StatusOK, state)
		}
	})
}
