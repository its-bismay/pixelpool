package api

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"mime/multipart"
	"net/http"
	"os"
	"path"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/its-bismay/pixelpool/backend/internal/imaging"
)

const (
	MaxBatchFiles = 100
	// Allow the maximum payload plus bounded multipart headers/boundaries.
	MaxRequestBytes = int64(MaxBatchFiles)*imaging.MaxFileBytes + 1024*1024
)

type UploadRepository interface {
	CreateUploadingBatch(ctx context.Context, id string, workers int) error
	AddUploadingImage(ctx context.Context, batchID, imageID, name, key string) error
	QueueUpload(ctx context.Context, batchID string, total int) error
	AbortUpload(ctx context.Context, batchID string) (keys []string, claimed bool, err error)
	DeleteAbortedUpload(ctx context.Context, batchID string) error
}

type UploadStore interface {
	Put(ctx context.Context, key string, body io.ReadSeeker, size int64, contentType string) error
	Delete(ctx context.Context, key string) error
}

type UploadHandler struct {
	repo    UploadRepository
	store   UploadStore
	workers int
	notify  func()
}

type UploadResponse struct {
	BatchID string `json:"batch_id"`
	Status  string `json:"status"`
	Total   int    `json:"total"`
}

type uploadError struct {
	status  int
	message string
}

func NewUploadHandler(repo UploadRepository, store UploadStore, workers int, notify func()) *UploadHandler {
	return &UploadHandler{repo: repo, store: store, workers: workers, notify: notify}
}

func (h *UploadHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.ContentLength > MaxRequestBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "batch upload exceeds byte limit"})
		return
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "multipart/form-data" {
		writeJSON(w, http.StatusUnsupportedMediaType, map[string]string{"error": "expected multipart/form-data"})
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, MaxRequestBytes)
	reader, err := r.MultipartReader()
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid multipart upload"})
		return
	}

	result, failure := h.ingest(r.Context(), reader)
	if failure != nil {
		writeJSON(w, failure.status, map[string]string{"error": failure.message})
		return
	}
	writeJSON(w, http.StatusCreated, result)
}

func (h *UploadHandler) ingest(ctx context.Context, reader *multipart.Reader) (UploadResponse, *uploadError) {
	var batchID string
	queued := false
	defer func() {
		if batchID != "" && !queued {
			h.cleanup(batchID)
		}
	}()

	total := 0
	for {
		if ctx.Err() != nil {
			return UploadResponse{}, interrupted()
		}
		part, err := reader.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return UploadResponse{}, multipartError(ctx, err)
		}
		if total == MaxBatchFiles {
			return UploadResponse{}, &uploadError{http.StatusRequestEntityTooLarge, "a batch may contain at most 100 files"}
		}
		if failure := h.uploadPart(ctx, &batchID, part); failure != nil {
			return UploadResponse{}, failure
		}
		total++
	}
	if total == 0 {
		return UploadResponse{}, &uploadError{http.StatusBadRequest, "at least one image is required"}
	}
	if ctx.Err() != nil {
		return UploadResponse{}, interrupted()
	}
	if err := h.repo.QueueUpload(ctx, batchID, total); err != nil {
		return UploadResponse{}, databaseError(ctx)
	}
	queued = true
	if h.notify != nil {
		h.notify()
	}
	return UploadResponse{BatchID: batchID, Status: "queued", Total: total}, nil
}

func (h *UploadHandler) uploadPart(ctx context.Context, batchID *string, part *multipart.Part) *uploadError {
	if part.FormName() != "files" {
		return &uploadError{http.StatusBadRequest, "use the files multipart field for every image"}
	}
	name := path.Base(strings.ReplaceAll(part.FileName(), "\\", "/"))
	if name == "" || name == "." || name == ".." || name == "/" ||
		len(name) > 255 || !utf8.ValidString(name) || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return &uploadError{http.StatusBadRequest, "invalid image filename"}
	}

	// Buffer only one bounded file on disk. It is removed on every return
	// path and can be rewound for a streaming, retryable R2 PUT.
	file, err := os.CreateTemp("", "pixelpool-upload-*")
	if err != nil {
		return &uploadError{http.StatusInternalServerError, "could not stage image"}
	}
	defer func() {
		_ = file.Close()
		_ = os.Remove(file.Name())
	}()

	size, err := io.Copy(file, io.LimitReader(uploadReader{ctx, part}, imaging.MaxFileBytes+1))
	if size > imaging.MaxFileBytes {
		return &uploadError{http.StatusRequestEntityTooLarge, imaging.ErrFileTooLarge.Error()}
	}
	if err != nil {
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			return &uploadError{http.StatusInternalServerError, "could not stage image"}
		}
		return multipartError(ctx, err)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return &uploadError{http.StatusInternalServerError, "could not read staged image"}
	}
	metadata, err := imaging.Inspect(file)
	if err != nil {
		switch {
		case errors.Is(err, imaging.ErrTooManyPixels):
			return &uploadError{http.StatusRequestEntityTooLarge, imaging.ErrTooManyPixels.Error()}
		case errors.Is(err, imaging.ErrUnsupportedFormat):
			return &uploadError{http.StatusUnsupportedMediaType, imaging.ErrUnsupportedFormat.Error()}
		default:
			return &uploadError{http.StatusBadRequest, imaging.ErrInvalidImage.Error()}
		}
	}
	if ctx.Err() != nil {
		return interrupted()
	}

	// Create a database batch lazily, only after the first valid file. Generate
	// the identifier before the database insert so cleanup can handle an
	// ambiguous database response without losing track of the batch.
	if *batchID == "" {
		id, err := newUUID()
		if err != nil {
			return &uploadError{http.StatusInternalServerError, "could not generate batch identifier"}
		}
		*batchID = id
		if err := h.repo.CreateUploadingBatch(ctx, id, h.workers); err != nil {
			return databaseError(ctx)
		}
	}
	imageID, err := newUUID()
	if err != nil {
		return &uploadError{http.StatusInternalServerError, "could not generate image identifier"}
	}
	key := "batches/" + *batchID + "/images/" + imageID + "/original"
	if err := h.repo.AddUploadingImage(ctx, *batchID, imageID, name, key); err != nil {
		return databaseError(ctx)
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return &uploadError{http.StatusInternalServerError, "could not rewind staged image"}
	}
	putCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	if err := h.store.Put(putCtx, key, file, size, "image/"+metadata.Format); err != nil {
		if ctx.Err() != nil {
			return interrupted()
		}
		return &uploadError{http.StatusBadGateway, "image upload to storage failed"}
	}
	return nil
}

func (h *UploadHandler) cleanup(batchID string) {
	// A disconnected client must not cancel rollback. Claim the uploading
	// batch first so ambiguous queue commits cannot cause data loss.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	h.CleanupInterrupted(ctx, batchID)
}

// CleanupInterrupted can also be called at startup, before accepting uploads.
func (h *UploadHandler) CleanupInterrupted(ctx context.Context, batchID string) {
	keys, claimed, err := h.repo.AbortUpload(ctx, batchID)
	if err != nil {
		log.Printf("upload cleanup could not be claimed for batch %s", batchID)
		return
	}
	if !claimed {
		return
	}
	allDeleted := true
	for _, key := range keys {
		if err := h.store.Delete(ctx, key); err != nil {
			allDeleted = false
		}
		if ctx.Err() != nil {
			allDeleted = false
			break
		}
	}
	if !allDeleted {
		// Preserve failed image records and keys for subsequent cleanup.
		log.Printf("upload cleanup incomplete; retained metadata for batch %s", batchID)
		return
	}
	if err := h.repo.DeleteAbortedUpload(ctx, batchID); err != nil {
		log.Printf("upload objects removed but metadata cleanup failed for batch %s", batchID)
	}
}

func multipartError(ctx context.Context, err error) *uploadError {
	if ctx.Err() != nil {
		return interrupted()
	}
	var maxBytesErr *http.MaxBytesError
	if errors.As(err, &maxBytesErr) {
		return &uploadError{http.StatusRequestEntityTooLarge, "batch upload exceeds byte limit"}
	}
	return &uploadError{http.StatusBadRequest, "invalid or incomplete multipart upload"}
}

func interrupted() *uploadError {
	return &uploadError{http.StatusRequestTimeout, "upload interrupted"}
}

func databaseError(ctx context.Context) *uploadError {
	if ctx.Err() != nil {
		return interrupted()
	}
	return &uploadError{http.StatusServiceUnavailable, "database temporarily unavailable"}
}

func newUUID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	value[6] = (value[6] & 0x0f) | 0x40
	value[8] = (value[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", value[:4], value[4:6], value[6:8], value[8:10], value[10:]), nil
}

type uploadReader struct {
	ctx context.Context
	r   io.Reader
}

func (r uploadReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.r.Read(p)
	if ctxErr := r.ctx.Err(); ctxErr != nil {
		return n, ctxErr
	}
	return n, err
}
