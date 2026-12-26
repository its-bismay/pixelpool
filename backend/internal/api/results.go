package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strings"
	"time"
	"unicode"

	"github.com/its-bismay/pixelpool/backend/internal/db"
)

const downloadTTL = 10 * time.Minute

type ResultsReader interface {
	GetBatch(context.Context, string) (db.BatchSnapshot, error)
}

type URLSigner interface {
	PresignGet(context.Context, string, time.Duration) (string, error)
	PresignDownload(context.Context, string, string, time.Duration) (string, error)
}

type OutputResult struct {
	ID          string    `json:"id"`
	Width       int       `json:"width"`
	SizeBytes   int64     `json:"size_bytes"`
	Filename    string    `json:"filename"`
	PreviewURL  string    `json:"preview_url"`
	DownloadURL string    `json:"download_url"`
	ExpiresAt   time.Time `json:"expires_at"`
}

type ImageResult struct {
	ID           string         `json:"id"`
	OriginalName string         `json:"original_name"`
	Status       string         `json:"status"`
	Error        *string        `json:"error"`
	CreatedAt    time.Time      `json:"created_at"`
	Outputs      []OutputResult `json:"outputs"`
}

type BatchResult struct {
	db.BatchProgress
	Images []ImageResult `json:"images"`
}

func NewResultsHandler(reader ResultsReader, signer URLSigner) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !uuidPattern.MatchString(id) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid batch identifier"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
		defer cancel()
		snapshot, err := reader.GetBatch(ctx, id)
		if err != nil {
			batchReadError(w, err)
			return
		}
		response := BatchResult{BatchProgress: snapshot.Progress, Images: make([]ImageResult, 0, len(snapshot.Images))}
		// The first URL can expire no earlier than this conservative timestamp.
		expiresAt := time.Now().UTC().Truncate(time.Second).Add(downloadTTL)
		for _, image := range snapshot.Images {
			result := ImageResult{
				ID: image.ID, OriginalName: image.OriginalName, Status: image.Status,
				Error: image.Error, CreatedAt: image.CreatedAt, Outputs: make([]OutputResult, 0),
			}
			// Only completed images may expose stored output links.
			if image.Status == "done" {
				for _, output := range image.Outputs {
					name := outputFilename(image.OriginalName, output.Width)
					preview, err := signer.PresignGet(ctx, output.Key, downloadTTL)
					if err != nil {
						writeJSON(w, http.StatusBadGateway, map[string]string{"error": "could not generate preview URL"})
						return
					}
					download, err := signer.PresignDownload(ctx, output.Key, name, downloadTTL)
					if err != nil {
						writeJSON(w, http.StatusBadGateway, map[string]string{"error": "could not generate download URL"})
						return
					}
					result.Outputs = append(result.Outputs, OutputResult{
						ID: output.ID, Width: output.Width, SizeBytes: output.SizeBytes,
						Filename: name, PreviewURL: preview, DownloadURL: download, ExpiresAt: expiresAt,
					})
				}
			}
			response.Images = append(response.Images, result)
		}
		writeJSON(w, http.StatusOK, response)
	})
}

func batchReadError(w http.ResponseWriter, err error) {
	if errors.Is(err, db.ErrBatchNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "batch not found"})
		return
	}
	writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "batch information temporarily unavailable"})
}

// outputFilename uses the original name only for the public attachment name,
// never the object key. Strip separators, controls and platform-reserved
// characters, and bound the name length before signing the response header.
func outputFilename(original string, width int) string {
	base := path.Base(strings.ReplaceAll(original, "\\", "/"))
	stem := strings.TrimSuffix(base, path.Ext(base))
	var cleaned strings.Builder
	for _, r := range stem {
		if unicode.IsControl(r) || strings.ContainsRune(`<>:"/\|?*`, r) {
			r = '_'
		}
		if cleaned.Len()+len(string(r)) > 150 {
			break
		}
		cleaned.WriteRune(r)
	}
	name := strings.Trim(cleaned.String(), " .")
	if name == "" {
		name = "image"
	}
	return fmt.Sprintf("%s-%d.jpg", name, width)
}
