package main

import (
	"bytes"
	"image"
	"image/png"
	"os"
	"path/filepath"
	"testing"
)

func TestMedian(t *testing.T) {
	for _, tc := range []struct {
		in   []float64
		want float64
	}{{[]float64{3, 1, 2}, 2}, {[]float64{4, 1, 2, 3}, 2.5}} {
		if got := median(tc.in); got != tc.want {
			t.Fatalf("median = %v, want %v", got, tc.want)
		}
	}
}
func TestLoadRequires100Images(t *testing.T) {
	dir := t.TempDir()
	if _, err := load(dir); err == nil {
		t.Fatal("empty folder accepted")
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 8, 6))); err != nil {
		t.Fatal(err)
	}
	for i := range 100 {
		if err := os.WriteFile(filepath.Join(dir, string(rune('A'+i/10))+string(rune('0'+i%10))+".png"), buf.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
	}
	inputs, err := load(dir)
	if err != nil || len(inputs) != 100 {
		t.Fatalf("load failed: %v", err)
	}
	if inputs[0].width != 8 || inputs[0].height != 6 {
		t.Fatal("wrong dimensions")
	}
	for _, w := range []int{1, 4, 8} {
		got, err := process(inputs, w)
		if err != nil || got.Images != 100 || got.Outputs != 100 || got.Workers != w || got.Seconds <= 0 || got.PeakRSS <= 0 {
			t.Fatalf("invalid measurement for %d workers", w)
		}
	}
}
func TestInvalidWorkerCount(t *testing.T) {
	if _, err := process(nil, 0); err == nil {
		t.Fatal("invalid count accepted")
	}
}
func TestGenerateDoesNotOverwrite(t *testing.T) {
	if err := generate(t.TempDir()); err == nil {
		t.Fatal("generated fixtures in existing directory")
	}
}
