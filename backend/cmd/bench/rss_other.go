//go:build !darwin && !linux

package main

import "errors"

func peakRSS() (uint64, error) { return 0, errors.New("peak RSS measurement requires macOS or Linux") }
