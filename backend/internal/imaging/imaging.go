// Package imaging validates, resizes and compresses individual images without
// depending on the database or object storage.
package imaging

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/jpeg"
	_ "image/png" // Register the PNG decoder.
	"io"

	"golang.org/x/image/draw"
)

const (
	MaxFileBytes = 10 * 1024 * 1024
	MaxPixels    = 40_000_000
	JPEGQuality  = 80

	// JPEG stores each dimension in an unsigned 16-bit field.
	maxJPEGDimension = 65535
)

var targetWidths = [...]int{1280, 640, 320}

var (
	ErrFileTooLarge      = errors.New("image exceeds the 10 MB file size limit")
	ErrTooManyPixels     = errors.New("image exceeds the 40 megapixel limit")
	ErrUnsupportedFormat = errors.New("only JPEG and PNG images are supported")
	ErrInvalidImage      = errors.New("invalid or corrupted image")
	ErrJPEGDimensions    = errors.New("resized image dimensions exceed JPEG's limit")
	ErrReadInput         = errors.New("could not read image data")
	ErrEncodeJPEG        = errors.New("could not encode JPEG output")
)

type Metadata struct {
	Format string
	Width  int
	Height int
}

type Output struct {
	Width  int
	Height int
	Data   []byte
}

// Inspect reads image headers without decoding pixel data. It is useful for
// early upload validation, but callers must separately enforce the complete
// file's byte limit and use Process or ProcessBytes for full content validation.
func Inspect(r io.Reader) (Metadata, error) {
	if r == nil {
		return Metadata{}, ErrInvalidImage
	}

	cfg, format, err := image.DecodeConfig(io.LimitReader(r, MaxFileBytes+1))
	if errors.Is(err, image.ErrFormat) {
		return Metadata{}, ErrUnsupportedFormat
	}
	if err != nil {
		return Metadata{}, ErrInvalidImage
	}

	if format != "jpeg" && format != "png" {
		return Metadata{}, ErrUnsupportedFormat
	}
	if cfg.Width <= 0 || cfg.Height <= 0 {
		return Metadata{}, ErrInvalidImage
	}
	// Division avoids an overflowing width*height calculation for hostile
	// headers declaring extremely large dimensions.
	if int64(cfg.Width) > int64(MaxPixels)/int64(cfg.Height) {
		return Metadata{}, ErrTooManyPixels
	}
	return Metadata{Format: format, Width: cfg.Width, Height: cfg.Height}, nil
}

// Process reads at most MaxFileBytes+1 bytes from one image. It never buffers
// an entire batch. The reader should support cancellation when it performs
// network I/O (e.g. an HTTP response body bound to the supplied context).
func Process(ctx context.Context, r io.Reader) ([]Output, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r == nil {
		return nil, ErrInvalidImage
	}

	data, err := io.ReadAll(io.LimitReader(contextReader{ctx: ctx, r: r}, MaxFileBytes+1))
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if len(data) > MaxFileBytes {
		return nil, ErrFileTooLarge
	}
	if err != nil {
		return nil, ErrReadInput
	}
	return ProcessBytes(ctx, data)
}

// ProcessBytes produces JPEGs at quality 80, retaining the original aspect
// ratio. Targets larger than the original are clamped to the original width;
// duplicate widths are emitted only once, in descending order.
//
// No output is returned if validation, decoding, resizing, encoding or
// cancellation fails, so a caller never receives a partial result set.
func ProcessBytes(ctx context.Context, data []byte) ([]Output, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(data) > MaxFileBytes {
		return nil, ErrFileTooLarge
	}

	metadata, err := Inspect(contextReader{ctx: ctx, r: bytes.NewReader(data)})
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if err != nil {
		return nil, err
	}

	sizes, err := outputSizes(metadata)
	if err != nil {
		return nil, err
	}

	src, format, err := image.Decode(contextReader{ctx: ctx, r: bytes.NewReader(data)})
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if err != nil || format != metadata.Format ||
		src.Bounds().Dx() != metadata.Width || src.Bounds().Dy() != metadata.Height {
		return nil, ErrInvalidImage
	}

	outputs := make([]Output, 0, len(sizes))
	for _, size := range sizes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		dst := resize(src, size)
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		var encoded bytes.Buffer
		err := jpeg.Encode(contextWriter{ctx: ctx, w: &encoded}, dst, &jpeg.Options{Quality: JPEGQuality})
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if err != nil {
			return nil, ErrEncodeJPEG
		}
		outputs = append(outputs, Output{Width: size.X, Height: size.Y, Data: encoded.Bytes()})
	}
	return outputs, nil
}

func outputSizes(metadata Metadata) ([]image.Point, error) {
	sizes := make([]image.Point, 0, len(targetWidths))
	previousWidth := 0
	for _, target := range targetWidths {
		width := min(target, metadata.Width)
		if width == previousWidth {
			continue
		}
		// Round to the nearest pixel, keeping even extreme aspect ratios at
		// a minimum of one pixel in height.
		height := max(1, int((int64(metadata.Height)*int64(width)+int64(metadata.Width)/2)/int64(metadata.Width)))
		if width > maxJPEGDimension || height > maxJPEGDimension {
			return nil, ErrJPEGDimensions
		}
		sizes = append(sizes, image.Pt(width, height))
		previousWidth = width
	}
	return sizes, nil
}

func resize(src image.Image, size image.Point) *image.RGBA {
	dst := image.NewRGBA(image.Rectangle{Max: size})
	// Composite over an opaque white background rather than discarding alpha.
	// This works for transparent PNGs, including partial alpha and palettes.
	draw.Draw(dst, dst.Bounds(), image.NewUniform(color.White), image.Point{}, draw.Src)
	if dst.Bounds().Size() == src.Bounds().Size() {
		draw.Draw(dst, dst.Bounds(), src, src.Bounds().Min, draw.Over)
	} else {
		// ApproxBiLinear is deliberately used for bulk work: unlike kernel
		// scalers, it does not allocate a large source-height intermediate
		// buffer for each concurrently processed image.
		draw.ApproxBiLinear.Scale(dst, dst.Bounds(), src, src.Bounds(), draw.Over, nil)
	}
	return dst
}

// The image libraries do not accept contexts directly. Check cancellation at
// read/write boundaries and before/after each CPU-bound resize stage.
type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.r.Read(p)
	if ctxErr := r.ctx.Err(); ctxErr != nil {
		return n, ctxErr
	}
	return n, err
}

type contextWriter struct {
	ctx context.Context
	w   io.Writer
}

func (w contextWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := w.w.Write(p)
	if ctxErr := w.ctx.Err(); ctxErr != nil {
		return n, ctxErr
	}
	return n, err
}
