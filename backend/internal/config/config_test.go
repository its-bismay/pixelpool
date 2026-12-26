package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func validValues() map[string]string {
	return map[string]string{
		"DATABASE_URL":         "postgresql://demo:fake-password@example.invalid/db?sslmode=require",
		"R2_ACCOUNT_ID":        "0123456789abcdef0123456789abcdef",
		"R2_ACCESS_KEY_ID":     "fake-access",
		"R2_SECRET_ACCESS_KEY": "fake-secret",
		"R2_BUCKET":            "pixelpool-test",
	}
}

func TestParseDefaults(t *testing.T) {
	cfg, err := Parse(validValues())
	if err != nil {
		t.Fatal("valid configuration rejected")
	}
	if cfg.Port != 8080 || cfg.Workers != 4 || cfg.FrontendOrigin != "http://localhost:5173" {
		t.Fatal("unexpected default configuration")
	}
	if cfg.ListenAddress() != "127.0.0.1:8080" {
		t.Fatal("server must bind to loopback")
	}
}

func TestParseCustomConfig(t *testing.T) {
	values := validValues()
	values["PORT"] = "9000"
	values["BIND_HOST"] = "0.0.0.0"
	values["WORKERS"] = "8"
	values["FRONTEND_ORIGIN"] = "https://app.example.invalid"
	cfg, err := Parse(values)
	if err != nil || cfg.Port != 9000 || cfg.Workers != 8 ||
		cfg.FrontendOrigin != values["FRONTEND_ORIGIN"] || cfg.R2Bucket != values["R2_BUCKET"] || cfg.ListenAddress() != "0.0.0.0:9000" {
		t.Fatal("custom configuration was not loaded")
	}
}

func TestParseInvalidValues(t *testing.T) {
	tests := []struct {
		name, key, value string
	}{
		{"missing database URL", "DATABASE_URL", ""},
		{"invalid database URL", "DATABASE_URL", "fake-password"},
		{"missing database password", "DATABASE_URL", "postgresql://demo@example.invalid/db?sslmode=require"},
		{"missing SSL", "DATABASE_URL", "postgresql://demo:fake-password@example.invalid/db"},
		{"disabled SSL", "DATABASE_URL", "postgresql://demo:fake-password@example.invalid/db?sslmode=disable"},
		{"missing account ID", "R2_ACCOUNT_ID", ""},
		{"invalid account ID", "R2_ACCOUNT_ID", "incorrect"},
		{"missing access key", "R2_ACCESS_KEY_ID", ""},
		{"missing secret key", "R2_SECRET_ACCESS_KEY", "  "},
		{"missing bucket", "R2_BUCKET", ""},
		{"bad port", "PORT", "abc"},
		{"bad bind host", "BIND_HOST", "example.invalid"},
		{"zero port", "PORT", "0"},
		{"port too large", "PORT", "65536"},
		{"negative workers", "WORKERS", "-1"},
		{"zero workers", "WORKERS", "0"},
		{"too many workers", "WORKERS", "101"},
		{"bad workers", "WORKERS", "abc"},
		{"wildcard origin", "FRONTEND_ORIGIN", "*"},
		{"origin with path", "FRONTEND_ORIGIN", "http://localhost:5173/path"},
		{"origin with query", "FRONTEND_ORIGIN", "http://localhost:5173?x=1"},
		{"origin with credentials", "FRONTEND_ORIGIN", "https://user:fake-password@example.invalid"},
		{"non-http origin", "FRONTEND_ORIGIN", "ftp://example.invalid"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			values := validValues()
			values[tc.key] = tc.value
			_, err := Parse(values)
			if err == nil || !strings.Contains(err.Error(), tc.key) {
				t.Fatalf("expected a validation error naming %s", tc.key)
			}
			for _, secret := range []string{"fake-password", "fake-access", "fake-secret"} {
				if strings.Contains(err.Error(), secret) {
					t.Fatal("validation error exposed a secret")
				}
			}
		})
	}
}

func TestLoadEnvPrecedence(t *testing.T) {
	values := validValues()
	for _, key := range keys {
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatal("could not isolate test environment")
		}
	}
	path := filepath.Join(t.TempDir(), ".env")
	var lines []string
	for key, value := range values {
		lines = append(lines, key+"="+value)
	}
	lines = append(lines, "PORT=8080", "WORKERS=2")
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")+"\n"), 0600); err != nil {
		t.Fatal("could not create fixture")
	}
	t.Setenv("PORT", "9000")
	t.Setenv("BIND_HOST", "0.0.0.0")
	cfg, err := Load(path)
	if err != nil || cfg.Port != 9000 || cfg.Workers != 2 || cfg.DatabaseURL != values["DATABASE_URL"] || cfg.ListenAddress() != "0.0.0.0:9000" {
		t.Fatal("environment should override file values")
	}
}

func TestLoadEnvironmentWithoutFile(t *testing.T) {
	for _, key := range keys {
		t.Setenv(key, validValues()[key])
	}
	cfg, err := Load(filepath.Join(t.TempDir(), ".env"))
	if err != nil || cfg.Port != 8080 {
		t.Fatal("environment-only configuration should work")
	}
}
