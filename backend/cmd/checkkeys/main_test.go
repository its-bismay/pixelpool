package main

import (
	"errors"
	"io"
	"strings"
	"testing"
)

func TestSameBytes(t *testing.T) {
	for _, tc := range []struct {
		name, actual, expected string
		want                   bool
	}{
		{"match", "hello", "hello", true},
		{"empty", "", "", true},
		{"different", "hello", "world", false},
		{"shorter", "hell", "hello", false},
		{"longer", "hello!", "hello", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sameBytes(strings.NewReader(tc.actual), []byte(tc.expected)); got != tc.want {
				t.Fatalf("sameBytes() = %t, want %t", got, tc.want)
			}
		})
	}
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) {
	return 0, errors.New("read failed")
}

func TestSameBytesReadError(t *testing.T) {
	if sameBytes(io.Reader(failingReader{}), nil) {
		t.Fatal("read failure must never match")
	}
}

func TestHasAll(t *testing.T) {
	env := map[string]string{"A": "set", "B": "", "C": "set"}
	if !hasAll(env, "A", "C") {
		t.Fatal("all values present")
	}
	if hasAll(env, "A", "B") || hasAll(env, "D") {
		t.Fatal("empty or absent values must fail")
	}
}
