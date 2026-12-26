package imaging

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"image"
	"image/color"
	"image/draw"
	"image/gif"
	"image/jpeg"
	"image/png"
	"io"
	"sync"
	"testing"
	"time"
)

func solid(width, height int, c color.Color) *image.NRGBA {
	img := image.NewNRGBA(image.Rect(0, 0, width, height))
	draw.Draw(img, img.Bounds(), image.NewUniform(c), image.Point{}, draw.Src)
	return img
}

func encodePNG(t *testing.T, img image.Image) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func encodeJPEG(t *testing.T, img image.Image, quality int) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := jpeg.Encode(&buf, img, &jpeg.Options{Quality: quality}); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestProcessDimensions(t *testing.T) {
	for _, tc := range []struct {
		name          string
		width, height int
		jpegInput     bool
		want          []image.Point
	}{
		{"large landscape", 1600, 900, false, []image.Point{{X: 1280, Y: 720}, {X: 640, Y: 360}, {X: 320, Y: 180}}},
		{"JPEG rounding", 1000, 667, true, []image.Point{{X: 1000, Y: 667}, {X: 640, Y: 427}, {X: 320, Y: 213}}},
		{"exact largest width", 1280, 800, false, []image.Point{{X: 1280, Y: 800}, {X: 640, Y: 400}, {X: 320, Y: 200}}},
		{"exact medium width", 640, 480, true, []image.Point{{X: 640, Y: 480}, {X: 320, Y: 240}}},
		{"exact smallest width", 320, 240, false, []image.Point{{X: 320, Y: 240}}},
		{"portrait", 400, 1000, true, []image.Point{{X: 400, Y: 1000}, {X: 320, Y: 800}}},
		{"small image", 100, 60, false, []image.Point{{X: 100, Y: 60}}},
		{"very wide", 2000, 1, false, []image.Point{{X: 1280, Y: 1}, {X: 640, Y: 1}, {X: 320, Y: 1}}},
		{"one pixel", 1, 1, false, []image.Point{{X: 1, Y: 1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := solid(tc.width, tc.height, color.NRGBA{R: 100, G: 120, B: 140, A: 255})
			data := encodePNG(t, src)
			if tc.jpegInput {
				data = encodeJPEG(t, src, 95)
			}
			outputs, err := Process(context.Background(), bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			if len(outputs) != len(tc.want) {
				t.Fatalf("produced %d outputs, want %d", len(outputs), len(tc.want))
			}
			for i, out := range outputs {
				want := tc.want[i]
				if out.Width != want.X || out.Height != want.Y {
					t.Fatalf("output %d: got %dx%d, want %dx%d", i, out.Width, out.Height, want.X, want.Y)
				}
				decoded, format, err := image.Decode(bytes.NewReader(out.Data))
				if err != nil || format != "jpeg" {
					t.Fatal("output must be a decodable JPEG")
				}
				if decoded.Bounds().Size() != want {
					t.Fatalf("decoded bounds = %v, want %v", decoded.Bounds().Size(), want)
				}
				if out.Width > tc.width || out.Height > tc.height {
					t.Fatal("image was upscaled")
				}
			}
		})
	}
}

func TestInspectJPEGAndPNG(t *testing.T) {
	img := solid(17, 29, color.White)
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"png", encodePNG(t, img)},
		{"jpeg", encodeJPEG(t, img, 90)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Inspect(bytes.NewReader(tc.data))
			if err != nil || got != (Metadata{Format: tc.name, Width: 17, Height: 29}) {
				t.Fatalf("unexpected header metadata: %+v, %v", got, err)
			}
		})
	}
}

func TestTransparency(t *testing.T) {
	for _, tc := range []struct {
		name string
		c    color.NRGBA
		want color.NRGBA
	}{
		{"transparent hidden RGB", color.NRGBA{R: 0, G: 0, B: 255, A: 0}, color.NRGBA{R: 255, G: 255, B: 255, A: 255}},
		{"half transparent red", color.NRGBA{R: 255, G: 0, B: 0, A: 128}, color.NRGBA{R: 255, G: 127, B: 127, A: 255}},
		{"opaque", color.NRGBA{R: 20, G: 80, B: 150, A: 255}, color.NRGBA{R: 20, G: 80, B: 150, A: 255}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outputs, err := ProcessBytes(context.Background(), encodePNG(t, solid(400, 100, tc.c)))
			if err != nil || len(outputs) != 2 {
				t.Fatalf("processing failed: %v", err)
			}
			for _, out := range outputs {
				img, err := jpeg.Decode(bytes.NewReader(out.Data))
				if err != nil {
					t.Fatal(err)
				}
				got := color.NRGBAModel.Convert(img.At(out.Width/2, out.Height/2)).(color.NRGBA)
				if !near(got.R, tc.want.R, 5) || !near(got.G, tc.want.G, 5) ||
					!near(got.B, tc.want.B, 5) || got.A != 255 {
					t.Fatalf("unexpected composited colour: %+v, want approximately %+v", got, tc.want)
				}
			}
		})
	}
}

func TestIndexedPNGTransparency(t *testing.T) {
	palette := color.Palette{color.NRGBA{R: 0, G: 0, B: 255, A: 0}, color.NRGBA{R: 25, G: 100, B: 175, A: 255}}
	for _, width := range []int{32, 400} {
		img := image.NewPaletted(image.Rect(0, 0, width, 32), palette)
		for y := 0; y < 32; y++ {
			for x := width / 2; x < width; x++ {
				img.SetColorIndex(x, y, 1)
			}
		}
		outputs, err := ProcessBytes(context.Background(), encodePNG(t, img))
		if err != nil {
			t.Fatal(err)
		}
		for _, out := range outputs {
			decoded, err := jpeg.Decode(bytes.NewReader(out.Data))
			if err != nil {
				t.Fatal(err)
			}
			white := color.NRGBAModel.Convert(decoded.At(out.Width/4, out.Height/2)).(color.NRGBA)
			opaque := color.NRGBAModel.Convert(decoded.At(3*out.Width/4, out.Height/2)).(color.NRGBA)
			if !near(white.R, 255, 5) || !near(white.G, 255, 5) || !near(white.B, 255, 5) {
				t.Fatal("transparent palette index was not flattened to white")
			}
			if !near(opaque.R, 25, 6) || !near(opaque.G, 100, 6) || !near(opaque.B, 175, 6) {
				t.Fatal("opaque palette index changed unexpectedly")
			}
		}
	}
}

func near(a, b, tolerance uint8) bool {
	diff := int(a) - int(b)
	return diff >= -int(tolerance) && diff <= int(tolerance)
}

func TestJPEGQuality80(t *testing.T) {
	src := image.NewRGBA(image.Rect(0, 0, 64, 64))
	for y := 0; y < 64; y++ {
		for x := 0; x < 64; x++ {
			src.SetRGBA(x, y, color.RGBA{R: uint8(x * 4), G: uint8(y * 4), B: uint8((x + y) * 2), A: 255})
		}
	}
	outputs, err := ProcessBytes(context.Background(), encodePNG(t, src))
	if err != nil || len(outputs) != 1 {
		t.Fatalf("processing failed: %v", err)
	}
	want := encodeJPEG(t, src, 80)
	if !bytes.Equal(outputs[0].Data, want) {
		t.Fatal("output differs from the JPEG encoder's quality 80 result")
	}
}

// headerPNG creates only metadata and intentionally empty pixel data. It lets
// tests verify rejection of hostile dimensions without allocating huge images.
func headerPNG(width, height uint32) []byte {
	var out bytes.Buffer
	out.Write([]byte{0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a})
	writeChunk := func(name string, data []byte) {
		_ = binary.Write(&out, binary.BigEndian, uint32(len(data)))
		chunk := append([]byte(name), data...)
		out.Write(chunk)
		_ = binary.Write(&out, binary.BigEndian, crc32.ChecksumIEEE(chunk))
	}
	header := make([]byte, 13)
	binary.BigEndian.PutUint32(header[:4], width)
	binary.BigEndian.PutUint32(header[4:8], height)
	header[8] = 8 // bit depth
	header[9] = 2 // truecolour
	writeChunk("IHDR", header)
	writeChunk("IDAT", nil)
	writeChunk("IEND", nil)
	return out.Bytes()
}

func TestPixelLimit(t *testing.T) {
	for _, tc := range []struct {
		name          string
		width, height uint32
		want          error
	}{
		{"exactly forty megapixels", 8000, 5000, nil},
		{"above forty megapixels", 8001, 5000, ErrTooManyPixels},
		{"large declared dimensions", 100000, 100000, ErrTooManyPixels},
		{"zero dimension", 0, 10, ErrInvalidImage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := headerPNG(tc.width, tc.height)
			_, err := Inspect(bytes.NewReader(data))
			if !errors.Is(err, tc.want) {
				t.Fatalf("Inspect error = %v, want %v", err, tc.want)
			}
			if tc.want != nil {
				outputs, err := ProcessBytes(context.Background(), data)
				if !errors.Is(err, tc.want) || outputs != nil {
					t.Fatalf("processing should reject header before decode; got %v", err)
				}
			}
		})
	}
}

func TestJPEGDimensionLimit(t *testing.T) {
	// Within 40 MP, but a 1x65536 output cannot be represented as JPEG.
	out, err := ProcessBytes(context.Background(), headerPNG(1, 65536))
	if !errors.Is(err, ErrJPEGDimensions) || out != nil {
		t.Fatalf("expected JPEG dimension limit, got %v", err)
	}
}

func TestUnsupportedAndInvalidInputs(t *testing.T) {
	var gifBytes bytes.Buffer
	if err := gif.Encode(&gifBytes, solid(10, 10, color.Black), nil); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		data []byte
		want error
	}{
		{"empty", nil, ErrUnsupportedFormat},
		{"text", []byte("not an image"), ErrUnsupportedFormat},
		{"GIF", gifBytes.Bytes(), ErrUnsupportedFormat},
		{"corrupt PNG", headerPNG(30, 20), ErrInvalidImage},
		{"truncated JPEG", []byte{0xff, 0xd8, 0xff, 0xdb, 0x00}, ErrInvalidImage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := ProcessBytes(context.Background(), tc.data)
			if !errors.Is(err, tc.want) || out != nil {
				t.Fatalf("expected %v and no outputs, got %v", tc.want, err)
			}
		})
	}
}

type zeroReader struct{ count int }

func (r *zeroReader) Read(p []byte) (int, error) {
	clear(p)
	r.count += len(p)
	return len(p), nil
}

func TestBoundedInputRead(t *testing.T) {
	r := &zeroReader{}
	out, err := Process(context.Background(), r)
	if !errors.Is(err, ErrFileTooLarge) || out != nil || r.count != MaxFileBytes+1 {
		t.Fatalf("expected size rejection after %d bytes; read %d, err %v", MaxFileBytes+1, r.count, err)
	}
	if _, err := ProcessBytes(context.Background(), make([]byte, MaxFileBytes+1)); !errors.Is(err, ErrFileTooLarge) {
		t.Fatal("in-memory input must enforce the same limit")
	}
}

func TestExactByteLimit(t *testing.T) {
	data := encodeJPEG(t, solid(2, 2, color.White), 95)
	// JPEG decoders permit padding after the EOI marker.
	data = append(data, make([]byte, MaxFileBytes-len(data))...)
	if _, err := Process(context.Background(), bytes.NewReader(data)); err != nil {
		t.Fatalf("file at exact byte limit was rejected: %v", err)
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, errors.New("internal read error") }

func TestReadFailure(t *testing.T) {
	out, err := Process(context.Background(), failingReader{})
	if !errors.Is(err, ErrReadInput) || out != nil {
		t.Fatalf("expected sanitized read failure, got %v", err)
	}
}

type cancelingReader struct {
	cancel context.CancelFunc
	r      io.Reader
}

func (r cancelingReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	r.cancel()
	return n, err
}

func TestCancellation(t *testing.T) {
	data := encodePNG(t, solid(20, 20, color.White))
	t.Run("before processing", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		out, err := ProcessBytes(ctx, data)
		if !errors.Is(err, context.Canceled) || out != nil {
			t.Fatal("canceled work returned outputs")
		}
	})
	t.Run("during input read", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		out, err := Process(ctx, cancelingReader{cancel: cancel, r: bytes.NewReader(data)})
		if !errors.Is(err, context.Canceled) || out != nil {
			t.Fatal("cancellation during read was not propagated")
		}
	})
	t.Run("expired deadline", func(t *testing.T) {
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		out, err := Process(ctx, bytes.NewReader(data))
		if !errors.Is(err, context.DeadlineExceeded) || out != nil {
			t.Fatal("expired deadline was not propagated")
		}
	})
}

func TestConcurrentProcessing(t *testing.T) {
	input := encodePNG(t, solid(400, 200, color.NRGBA{R: 100, G: 50, B: 150, A: 128}))
	reference, err := ProcessBytes(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := bytes.Clone(input)
	var wg sync.WaitGroup
	results := make(chan bool, 8)
	for range 8 {
		wg.Go(func() {
			outputs, err := ProcessBytes(context.Background(), input)
			if err != nil || len(outputs) != len(reference) {
				results <- false
				return
			}
			for i := range outputs {
				if !bytes.Equal(outputs[i].Data, reference[i].Data) {
					results <- false
					return
				}
			}
			results <- true
		})
	}
	wg.Wait()
	close(results)
	for ok := range results {
		if !ok {
			t.Fatal("concurrent processing was not deterministic")
		}
	}
	if !bytes.Equal(input, snapshot) {
		t.Fatal("input bytes were modified")
	}
}
