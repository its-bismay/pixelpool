package api

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/its-bismay/pixelpool/backend/internal/imaging"
)

type fakeImage struct {
	id, name, key string
}

type fakeUploadRepo struct {
	id, status               string
	workers                  int
	images                   []fakeImage
	created, queued, deleted bool
	createErr, abortErr      bool
	addFailAt                int
	queueErr, queueCommit    bool
	cleanupCtxWasCanceled    bool
}

func (r *fakeUploadRepo) CreateUploadingBatch(_ context.Context, id string, workers int) error {
	r.id, r.workers, r.status, r.created = id, workers, "uploading", true
	if r.createErr {
		return errors.New("database details")
	}
	return nil
}

func (r *fakeUploadRepo) AddUploadingImage(_ context.Context, batchID, imageID, name, key string) error {
	if batchID != r.id || r.status != "uploading" {
		return errors.New("unexpected batch state")
	}
	if r.addFailAt > 0 && len(r.images)+1 == r.addFailAt {
		return errors.New("database details")
	}
	r.images = append(r.images, fakeImage{imageID, name, key})
	return nil
}

func (r *fakeUploadRepo) QueueUpload(_ context.Context, batchID string, total int) error {
	if batchID != r.id || total != len(r.images) || r.status != "uploading" {
		return errors.New("unexpected queue state")
	}
	if !r.queueErr || r.queueCommit {
		r.status, r.queued = "queued", true
	}
	if r.queueErr {
		return errors.New("database details")
	}
	return nil
}

func (r *fakeUploadRepo) AbortUpload(ctx context.Context, batchID string) ([]string, bool, error) {
	r.cleanupCtxWasCanceled = ctx.Err() != nil
	if r.abortErr {
		return nil, false, errors.New("database details")
	}
	if batchID != r.id || r.status != "uploading" {
		return nil, false, nil
	}
	r.status = "failed"
	var keys []string
	for _, img := range r.images {
		keys = append(keys, img.key)
	}
	return keys, true, nil
}

func (r *fakeUploadRepo) DeleteAbortedUpload(_ context.Context, batchID string) error {
	if batchID != r.id || r.status != "failed" {
		return errors.New("unexpected cleanup state")
	}
	r.deleted = true
	return nil
}

type savedObject struct {
	data        []byte
	contentType string
}

type fakeUploadStore struct {
	objects       map[string]savedObject
	puts, deletes int
	failAt        int
	failDelete    bool
	onPut         func()
}

func (s *fakeUploadStore) Put(ctx context.Context, key string, body io.ReadSeeker, size int64, contentType string) error {
	s.puts++
	if _, err := body.Seek(0, io.SeekStart); err != nil {
		return err
	}
	data, err := io.ReadAll(body)
	if err != nil || int64(len(data)) != size {
		return errors.New("body length mismatch")
	}
	s.objects[key] = savedObject{data, contentType}
	if s.onPut != nil {
		s.onPut()
	}
	if s.puts == s.failAt {
		// Simulate a PUT that stored the object despite an error response.
		return errors.New("signed URL or storage detail")
	}
	return ctx.Err()
}

func (s *fakeUploadStore) Delete(_ context.Context, key string) error {
	s.deletes++
	if s.failDelete {
		return errors.New("storage delete details")
	}
	delete(s.objects, key)
	return nil
}

func testUploadHandler() (http.Handler, *fakeUploadRepo, *fakeUploadStore) {
	repo := &fakeUploadRepo{}
	store := &fakeUploadStore{objects: make(map[string]savedObject)}
	return NewHandler(frontend, func(context.Context) error { return nil }, BatchHandlers{Upload: NewUploadHandler(repo, store, 4, nil)}), repo, store
}

type inputPart struct {
	field, name string
	data        []byte
}

func multipartRequest(t *testing.T, parts ...inputPart) *http.Request {
	t.Helper()
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	for _, part := range parts {
		p, err := writer.CreateFormFile(part.field, part.name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = p.Write(part.data); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/batches", &body)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	return req
}

func fixtureImage(t *testing.T, asJPEG bool) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 8, 6))
	img.Set(3, 4, color.White)
	var buf bytes.Buffer
	var err error
	if asJPEG {
		err = jpeg.Encode(&buf, img, &jpeg.Options{Quality: 90})
	} else {
		err = png.Encode(&buf, img)
	}
	if err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func recordUpload(handler http.Handler, req *http.Request) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestUploadSuccess(t *testing.T) {
	handler, repo, store := testUploadHandler()
	pngData, jpegData := fixtureImage(t, false), fixtureImage(t, true)
	rec := recordUpload(handler, multipartRequest(t,
		inputPart{"files", "../../picture.png", pngData},
		inputPart{"files", "photo.jpg", jpegData},
	))
	var got UploadResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil || rec.Code != 201 || got.Status != "queued" || got.Total != 2 || got.BatchID != repo.id {
		t.Fatalf("unexpected upload response: status %d", rec.Code)
	}
	if !repo.queued || repo.deleted || repo.workers != 4 || store.puts != 2 || len(store.objects) != 2 {
		t.Fatal("batch was not fully queued")
	}
	uuid := regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$`)
	if !uuid.MatchString(repo.id) {
		t.Fatal("invalid batch UUID")
	}
	for i, img := range repo.images {
		if !uuid.MatchString(img.id) || img.key != "batches/"+repo.id+"/images/"+img.id+"/original" || strings.Contains(img.key, img.name) {
			t.Fatal("object key must contain identifiers, not filename")
		}
		wantData, wantName, wantType := pngData, "picture.png", "image/png"
		if i == 1 {
			wantData, wantName, wantType = jpegData, "photo.jpg", "image/jpeg"
		}
		obj := store.objects[img.key]
		if img.name != wantName || obj.contentType != wantType || !bytes.Equal(obj.data, wantData) {
			t.Fatal("original file metadata or bytes were not preserved")
		}
	}
}

func TestUploadFileCountLimit(t *testing.T) {
	data := fixtureImage(t, false)
	for _, n := range []int{100, 101} {
		t.Run(map[int]string{100: "at limit", 101: "over limit"}[n], func(t *testing.T) {
			handler, repo, store := testUploadHandler()
			parts := make([]inputPart, n)
			for i := range parts {
				parts[i] = inputPart{"files", "same.png", data}
			}
			rec := recordUpload(handler, multipartRequest(t, parts...))
			if n == 100 {
				if rec.Code != 201 || !repo.queued || len(store.objects) != 100 {
					t.Fatal("maximum-size batch was rejected")
				}
			} else {
				if rec.Code != 413 || !repo.deleted || repo.queued || len(store.objects) != 0 || store.puts != 100 {
					t.Fatal("over-limit batch was not rejected and cleaned up")
				}
			}
		})
	}
}

// Metadata-only PNG with valid IHDR CRC; do not allocate a 40 MP test image.
func oversizedPNGHeader() []byte {
	var out bytes.Buffer
	out.Write([]byte{0x89, 'P', 'N', 'G', 13, 10, 26, 10})
	chunk := func(name string, data []byte) {
		_ = binary.Write(&out, binary.BigEndian, uint32(len(data)))
		combined := append([]byte(name), data...)
		out.Write(combined)
		_ = binary.Write(&out, binary.BigEndian, crc32.ChecksumIEEE(combined))
	}
	hdr := make([]byte, 13)
	binary.BigEndian.PutUint32(hdr[:4], 8001)
	binary.BigEndian.PutUint32(hdr[4:8], 5000)
	hdr[8], hdr[9] = 8, 2
	chunk("IHDR", hdr)
	chunk("IDAT", nil)
	chunk("IEND", nil)
	return out.Bytes()
}

func TestUploadInputValidation(t *testing.T) {
	valid := fixtureImage(t, false)
	for _, tc := range []struct {
		name   string
		parts  []inputPart
		status int
	}{
		{"empty", nil, 400},
		{"unexpected field", []inputPart{{"other", "a.png", valid}}, 400},
		{"empty filename", []inputPart{{"files", "", valid}}, 400},
		{"unsupported format", []inputPart{{"files", "a.png", []byte("not an image")}}, 415},
		{"truncated PNG header", []inputPart{{"files", "a.png", valid[:10]}}, 400},
		{"oversized dimensions", []inputPart{{"files", "a.png", oversizedPNGHeader()}}, 413},
		{"oversized bytes", []inputPart{{"files", "a.png", make([]byte, imaging.MaxFileBytes+1)}}, 413},
		{"overlong filename", []inputPart{{"files", strings.Repeat("a", 256), valid}}, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler, repo, store := testUploadHandler()
			rec := recordUpload(handler, multipartRequest(t, tc.parts...))
			if rec.Code != tc.status || repo.created || store.puts != 0 {
				t.Fatalf("status %d, want %d and no side effects", rec.Code, tc.status)
			}
		})
	}
}

func TestUploadExactByteLimit(t *testing.T) {
	data := fixtureImage(t, true)
	data = append(data, make([]byte, imaging.MaxFileBytes-len(data))...)
	handler, repo, store := testUploadHandler()
	rec := recordUpload(handler, multipartRequest(t, inputPart{"files", "at-limit.jpg", data}))
	if rec.Code != 201 || !repo.queued || len(store.objects) != 1 {
		t.Fatal("file at exact byte limit was rejected")
	}
}

func TestUploadRequestValidation(t *testing.T) {
	for _, tc := range []struct {
		name, contentType string
		length            int64
		status            int
	}{
		{"wrong media type", "application/json", 0, 415},
		{"missing boundary", "multipart/form-data", 0, 400},
		{"too large body", "multipart/form-data; boundary=test", MaxRequestBytes + 1, 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler, repo, store := testUploadHandler()
			req := httptest.NewRequest(http.MethodPost, "/api/batches", nil)
			req.Header.Set("Content-Type", tc.contentType)
			req.ContentLength = tc.length
			rec := recordUpload(handler, req)
			if rec.Code != tc.status || repo.created || store.puts != 0 {
				t.Fatal("invalid request was not rejected before side effects")
			}
		})
	}
}

func TestInvalidSecondFileRollsBack(t *testing.T) {
	handler, repo, store := testUploadHandler()
	rec := recordUpload(handler, multipartRequest(t, inputPart{"files", "good.png", fixtureImage(t, false)}, inputPart{"files", "bad.png", []byte("bad")}))
	if rec.Code != 415 || !repo.deleted || len(store.objects) != 0 || store.deletes != 1 || repo.queued {
		t.Fatal("previously uploaded image was not rolled back")
	}
}

func TestUploadMalformedMultipart(t *testing.T) {
	handler, repo, store := testUploadHandler()
	req := multipartRequest(t, inputPart{"files", "good.png", fixtureImage(t, false)})
	body, err := io.ReadAll(req.Body)
	if err != nil {
		t.Fatal(err)
	}
	req.Body = io.NopCloser(bytes.NewReader(body[:len(body)-20]))
	req.ContentLength = -1
	rec := recordUpload(handler, req)
	if rec.Code != 400 || repo.created || len(store.objects) != 0 {
		t.Fatal("incomplete multipart request was not rejected")
	}
}

func TestUploadFailureCleanup(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		configure               func(*fakeUploadRepo, *fakeUploadStore)
		status                  int
		wantDeleted, wantQueued bool
		wantObjects             int
	}{
		{"database creation error", func(r *fakeUploadRepo, _ *fakeUploadStore) { r.createErr = true }, 503, true, false, 0},
		{"database second insert error", func(r *fakeUploadRepo, _ *fakeUploadStore) { r.addFailAt = 2 }, 503, true, false, 0},
		{"R2 second PUT failure", func(_ *fakeUploadRepo, s *fakeUploadStore) { s.failAt = 2 }, 502, true, false, 0},
		{"database queue error", func(r *fakeUploadRepo, _ *fakeUploadStore) { r.queueErr = true }, 503, true, false, 0},
		{"ambiguous successful queue commit", func(r *fakeUploadRepo, _ *fakeUploadStore) { r.queueErr = true; r.queueCommit = true }, 503, false, true, 2},
		{"R2 delete failure", func(_ *fakeUploadRepo, s *fakeUploadStore) { s.failAt = 2; s.failDelete = true }, 502, false, false, 2},
		{"database abort claim failure", func(r *fakeUploadRepo, s *fakeUploadStore) { r.abortErr = true; s.failAt = 2 }, 502, false, false, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler, repo, store := testUploadHandler()
			tc.configure(repo, store)
			data := fixtureImage(t, false)
			rec := recordUpload(handler, multipartRequest(t, inputPart{"files", "one.png", data}, inputPart{"files", "two.png", data}))
			if rec.Code != tc.status || repo.deleted != tc.wantDeleted || repo.queued != tc.wantQueued || len(store.objects) != tc.wantObjects {
				t.Fatalf("unexpected compensation outcome: HTTP %d, deleted=%t, queued=%t, objects=%d", rec.Code, repo.deleted, repo.queued, len(store.objects))
			}
			if strings.Contains(rec.Body.String(), "details") || strings.Contains(rec.Body.String(), "signed URL") {
				t.Fatal("internal error details were exposed")
			}
		})
	}
}

func TestCanceledUploadCleanup(t *testing.T) {
	handler, repo, store := testUploadHandler()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store.onPut = cancel
	req := multipartRequest(t, inputPart{"files", "a.png", fixtureImage(t, false)}).WithContext(ctx)
	rec := recordUpload(handler, req)
	if rec.Code != 408 || !repo.deleted || repo.cleanupCtxWasCanceled || len(store.objects) != 0 {
		t.Fatal("client cancellation prevented compensation")
	}
}

func TestUploadDisallowedOrigin(t *testing.T) {
	handler, repo, store := testUploadHandler()
	req := multipartRequest(t, inputPart{"files", "a.png", fixtureImage(t, false)})
	req.Header.Set("Origin", "https://untrusted.example")
	rec := recordUpload(handler, req)
	if rec.Code != 403 || repo.created || store.puts != 0 {
		t.Fatal("unconfigured browser origin reached upload handler")
	}
}
