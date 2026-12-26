// Command bench measures the real imaging pipeline in independent processes.
// Network and database operations are deliberately excluded.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/its-bismay/pixelpool/backend/internal/imaging"
)

type input struct {
	data          []byte
	width, height int
}
type measurement struct {
	Workers int     `json:"workers"`
	Images  int     `json:"images"`
	Outputs int     `json:"outputs"`
	Seconds float64 `json:"seconds"`
	PeakRSS uint64  `json:"peak_rss_bytes"`
}

func load(dir string) ([]input, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var inputs []input
	for _, entry := range entries {
		ext := strings.ToLower(filepath.Ext(entry.Name()))
		if !entry.Type().IsRegular() || (ext != ".jpg" && ext != ".jpeg" && ext != ".png") {
			continue
		}
		f, err := os.Open(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		data, err := io.ReadAll(io.LimitReader(f, imaging.MaxFileBytes+1))
		f.Close()
		if err != nil {
			return nil, err
		}
		if len(data) > imaging.MaxFileBytes {
			return nil, fmt.Errorf("%s exceeds input size limit", entry.Name())
		}
		meta, err := imaging.Inspect(bytes.NewReader(data))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", entry.Name(), err)
		}
		inputs = append(inputs, input{data, meta.Width, meta.Height})
	}
	if len(inputs) != 100 {
		return nil, fmt.Errorf("expected exactly 100 JPEG/PNG files, found %d", len(inputs))
	}
	return inputs, nil
}
func generate(dir string) error {
	if err := os.Mkdir(dir, 0755); err != nil {
		return fmt.Errorf("create a new empty fixture directory: %w", err)
	}
	for i := range 100 {
		// Deterministic, varied gradients and tiles, not photographs. Alternate
		// JPEG/PNG so both actual decoders are measured on the same inputs.
		img := image.NewNRGBA(image.Rect(0, 0, 1600, 900))
		for y := range 900 {
			for x := range 1600 {
				v := (x/40 + y/40 + i) % 7
				img.SetNRGBA(x, y, color.NRGBA{R: uint8(x/7 + i*17 + v*9), G: uint8(y/4 + i*23 + v*13), B: uint8((x+y)/9 + i*11), A: 255})
			}
		}
		ext := "jpg"
		if i%2 == 0 {
			ext = "png"
		}
		path := filepath.Join(dir, fmt.Sprintf("fixture-%03d.%s", i, ext))
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
		if err != nil {
			return err
		}
		if ext == "png" {
			err = png.Encode(f, img)
		} else {
			err = jpeg.Encode(f, img, &jpeg.Options{Quality: 85})
		}
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	return nil
}
func process(inputs []input, workers int) (measurement, error) {
	if workers < 1 || workers > 100 {
		return measurement{}, errors.New("worker count must be 1–100")
	}
	// Input bytes are resident before timing starts. Output buffers are discarded
	// after each job, as when the production worker hands them to object storage.
	runtime.GC()
	start := time.Now()
	jobs := make(chan input, len(inputs))
	for _, in := range inputs {
		jobs <- in
	}
	close(jobs)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	images, outputs := 0, 0
	for range workers {
		wg.Go(func() {
			for in := range jobs {
				variants, err := imaging.ProcessBytes(context.Background(), in.data)
				mu.Lock()
				if err != nil {
					if firstErr == nil {
						firstErr = err
					}
				} else {
					images++
					outputs += len(variants)
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	seconds := time.Since(start).Seconds()
	if firstErr != nil {
		return measurement{}, firstErr
	}
	peak, err := peakRSS()
	if err != nil {
		return measurement{}, err
	}
	return measurement{workers, images, outputs, seconds, peak}, nil
}
func median(values []float64) float64 {
	v := append([]float64(nil), values...)
	sort.Float64s(v)
	n := len(v)
	if n%2 == 0 {
		return (v[n/2-1] + v[n/2]) / 2
	}
	return v[n/2]
}
func machine() string {
	switch runtime.GOOS {
	case "darwin":
		raw, _ := exec.Command("system_profiler", "SPHardwareDataType").Output()
		var fields []string
		for _, line := range strings.Split(string(raw), "\n") {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "Chip:") || strings.HasPrefix(line, "Processor Name:") || strings.HasPrefix(line, "Total Number of Cores:") {
				fields = append(fields, line)
			}
		}
		if len(fields) > 0 {
			return strings.Join(fields, "; ")
		}
	case "linux":
		raw, _ := os.ReadFile("/proc/cpuinfo")
		for _, line := range strings.Split(string(raw), "\n") {
			key, value, ok := strings.Cut(line, ":")
			if ok && strings.TrimSpace(key) == "model name" {
				return strings.TrimSpace(value)
			}
		}
	}
	return "CPU model unavailable"
}
func run() error {
	dir := flag.String("dir", "", "folder containing exactly 100 JPEG/PNG images")
	gen := flag.Bool("generate", false, "generate 100 synthetic fixtures into a new directory before benchmarking")
	runs := flag.Int("runs", 3, "independent trials per worker count (minimum 3)")
	child := flag.Int("worker", 0, "internal: execute one trial")
	output := flag.String("output", "", "optional Markdown report path")
	flag.Parse()
	if *dir == "" {
		return errors.New("-dir is required")
	}
	if *gen {
		if *child != 0 {
			return errors.New("cannot generate in a trial")
		}
		if err := generate(*dir); err != nil {
			return err
		}
	}
	inputs, err := load(*dir)
	if err != nil {
		return err
	}
	if *child > 0 {
		m, err := process(inputs, *child)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(m)
	}
	if *runs < 3 {
		return errors.New("at least three trials per worker count are required")
	}
	dimensions := map[string]int{}
	size := 0
	for _, in := range inputs {
		dimensions[fmt.Sprintf("%dx%d", in.width, in.height)]++
		size += len(in.data)
	}
	var dims []string
	for d, n := range dimensions {
		dims = append(dims, fmt.Sprintf("%s (%d images)", d, n))
	}
	sort.Strings(dims)
	// The parent doesn't process images. Each run has a fresh OS process, so
	// peak RSS cannot be contaminated by previous trials in the same process.
	inputs = nil
	runtime.GC()
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	results := map[int][]measurement{}
	for trial := range *runs {
		// Rotate ordering across rounds to reduce systematic warmup/thermal bias.
		order := []int{1, 4, 8}
		for i := range order {
			w := order[(i+trial)%len(order)]
			raw, err := exec.Command(executable, "-dir", *dir, "-worker", fmt.Sprint(w)).Output()
			if err != nil {
				return fmt.Errorf("worker %d trial %d failed: %w", w, trial+1, err)
			}
			var m measurement
			if err := json.Unmarshal(raw, &m); err != nil {
				return err
			}
			if m.Images != 100 || m.Seconds <= 0 || m.Outputs <= 0 || m.PeakRSS == 0 {
				return errors.New("incomplete measurement")
			}
			results[w] = append(results[w], m)
			fmt.Printf("workers=%d trial=%d images=%d outputs=%d seconds=%.3f images/s=%.2f peak RSS=%.2f MiB\n", w, trial+1, m.Images, m.Outputs, m.Seconds, float64(m.Images)/m.Seconds, float64(m.PeakRSS)/(1<<20))
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# PixelPool image-processing benchmarks\n\nMeasured on %s (%s/%s, %d logical CPUs, GOMAXPROCS=%d), %s.\n\n", machine(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.GOMAXPROCS(0), runtime.Version())
	fmt.Fprintf(&b, "- Dataset: 100 JPEG/PNG images, %s; %.2f MiB compressed input.\n", strings.Join(dims, ", "), float64(size)/(1<<20))
	if *gen {
		fmt.Fprintln(&b, "- Generated deterministic synthetic fixtures (50 JPEG, 50 PNG; gradients and tiles).")
	}
	fmt.Fprintf(&b, "- %d runs per worker count; median wall-clock time and throughput.\n- Input loading and fixture generation excluded from timing; actual decode, resize and JPEG encode included. No network or database.\n- Peak memory is OS-reported process peak resident set size (RSS), including loaded inputs and Go runtime, not cumulative allocation. Each trial uses a fresh process. The median peak RSS is reported separately from time.\n- Runs are not a cloud throughput estimate; image complexity and hardware affect results.\n\n", *runs)
	fmt.Fprintln(&b, "| Workers | Median time (s) | Median images/s | Median peak RSS (MiB) | Speedup vs 1 |\n|---:|---:|---:|---:|---:|")
	baseTimes := []float64{}
	for _, m := range results[1] {
		baseTimes = append(baseTimes, m.Seconds)
	}
	baseline := median(baseTimes)
	for _, w := range []int{1, 4, 8} {
		var times, rates, peaks []float64
		for _, m := range results[w] {
			times = append(times, m.Seconds)
			rates = append(rates, 100/m.Seconds)
			peaks = append(peaks, float64(m.PeakRSS)/(1<<20))
		}
		fmt.Fprintf(&b, "| %d | %.3f | %.2f | %.2f | %.2fx |\n", w, median(times), median(rates), median(peaks), baseline/median(times))
	}
	fmt.Fprintln(&b, "\n## Individual trials\n\n| Workers | Trial | Images | JPEG outputs | Time (s) | Images/s | Peak RSS (MiB) |\n|---:|---:|---:|---:|---:|---:|---:|")
	for _, w := range []int{1, 4, 8} {
		for i, m := range results[w] {
			fmt.Fprintf(&b, "| %d | %d | %d | %d | %.3f | %.2f | %.2f |\n", w, i+1, m.Images, m.Outputs, m.Seconds, 100/m.Seconds, float64(m.PeakRSS)/(1<<20))
		}
	}
	fmt.Print("\n" + b.String())
	if *output != "" {
		return os.WriteFile(*output, []byte(b.String()), 0644)
	}
	return nil
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
