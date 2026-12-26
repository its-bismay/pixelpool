//go:build darwin || linux

package main

import (
	"runtime"
	"syscall"
)

func peakRSS() (uint64, error) {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		return 0, err
	}
	// Darwin reports bytes; Linux reports KiB.
	n := uint64(usage.Maxrss)
	if runtime.GOOS == "linux" {
		n *= 1024
	}
	return n, nil
}
