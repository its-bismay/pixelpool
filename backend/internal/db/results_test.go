package db

import "testing"

func TestProgressDerivedCounters(t *testing.T) {
	for _, tc := range []struct {
		name               string
		p                  BatchProgress
		processed, percent int
		terminal           bool
	}{
		{"empty", BatchProgress{Status: "uploading"}, 0, 0, false},
		{"queued", BatchProgress{Status: "queued", Total: 3, Queued: 3}, 0, 0, false},
		{"processing", BatchProgress{Status: "processing", Total: 3, Done: 1, Processing: 2}, 1, 33, false},
		{"failed", BatchProgress{Status: "failed", Total: 3, Done: 2, Failed: 1}, 3, 100, true},
		{"cancelled", BatchProgress{Status: "cancelled", Total: 3, Done: 1, Failed: 1, Cancelled: 1}, 2, 66, true},
		{"done", BatchProgress{Status: "done", Total: 1, Done: 1}, 1, 100, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.p.derive()
			if tc.p.Processed != tc.processed || tc.p.ProgressPercent != tc.percent || tc.p.Terminal != tc.terminal {
				t.Fatal("incorrect derived progress")
			}
		})
	}
}
