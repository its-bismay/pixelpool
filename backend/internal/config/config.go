// Package config loads and validates backend-only configuration.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"

	"github.com/joho/godotenv"
)

type Config struct {
	DatabaseURL       string
	R2AccountID       string
	R2AccessKeyID     string
	R2SecretAccessKey string
	R2Bucket          string
	Port              int
	BindHost          string
	FrontendOrigin    string
	Workers           int
}

var keys = []string{
	"DATABASE_URL", "R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY",
	"R2_BUCKET", "PORT", "FRONTEND_ORIGIN", "WORKERS", "BIND_HOST",
}

var accountIDPattern = regexp.MustCompile(`^[0-9a-fA-F]{32}$`)

// Load reads a backend .env file, with process environment variables taking
// precedence. A missing file is allowed for environment-based deployment.
func Load(path string) (Config, error) {
	values, err := godotenv.Read(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return Config{}, errors.New("cannot read backend environment file")
		}
		values = make(map[string]string)
	}
	for _, key := range keys {
		if value, ok := os.LookupEnv(key); ok {
			values[key] = value
		}
	}
	return Parse(values)
}

// Parse validates configuration without including secret values in errors.
func Parse(values map[string]string) (Config, error) {
	var missing []string
	for _, key := range keys[:5] {
		if strings.TrimSpace(values[key]) == "" {
			missing = append(missing, key)
		}
	}
	if len(missing) > 0 {
		return Config{}, fmt.Errorf("missing environment variables: %s", strings.Join(missing, ", "))
	}

	databaseURL := values["DATABASE_URL"]
	database, err := url.Parse(databaseURL)
	if err != nil || (database.Scheme != "postgres" && database.Scheme != "postgresql") ||
		database.Hostname() == "" || database.User == nil || database.User.Username() == "" {
		return Config{}, errors.New("DATABASE_URL must be a PostgreSQL connection URL")
	}
	password, hasPassword := database.User.Password()
	if !hasPassword || password == "" {
		return Config{}, errors.New("DATABASE_URL must include a database password")
	}
	switch database.Query().Get("sslmode") {
	case "require", "verify-ca", "verify-full":
	default:
		return Config{}, errors.New("DATABASE_URL must require SSL/TLS")
	}

	if !accountIDPattern.MatchString(values["R2_ACCOUNT_ID"]) {
		return Config{}, errors.New("R2_ACCOUNT_ID must be a 32-character hexadecimal ID")
	}

	port, err := strconv.Atoi(valueOrDefault(values["PORT"], "8080"))
	if err != nil || port < 1 || port > 65535 {
		return Config{}, errors.New("PORT must be an integer between 1 and 65535")
	}

	bindHost := valueOrDefault(values["BIND_HOST"], "127.0.0.1")
	if bindHost != "127.0.0.1" && bindHost != "0.0.0.0" {
		return Config{}, errors.New("BIND_HOST must be 127.0.0.1 or 0.0.0.0")
	}

	workers, err := strconv.Atoi(valueOrDefault(values["WORKERS"], "4"))
	if err != nil || workers < 1 || workers > 100 {
		return Config{}, errors.New("WORKERS must be an integer between 1 and 100")
	}

	origin := valueOrDefault(values["FRONTEND_ORIGIN"], "http://localhost:5173")
	parsedOrigin, err := url.Parse(origin)
	if err != nil || (parsedOrigin.Scheme != "http" && parsedOrigin.Scheme != "https") ||
		parsedOrigin.Hostname() == "" || parsedOrigin.User != nil || parsedOrigin.Path != "" ||
		parsedOrigin.RawQuery != "" || parsedOrigin.ForceQuery || parsedOrigin.Fragment != "" {
		return Config{}, errors.New("FRONTEND_ORIGIN must be an HTTP(S) origin without a path, query or fragment")
	}

	return Config{
		DatabaseURL:       databaseURL,
		R2AccountID:       values["R2_ACCOUNT_ID"],
		R2AccessKeyID:     values["R2_ACCESS_KEY_ID"],
		R2SecretAccessKey: values["R2_SECRET_ACCESS_KEY"],
		R2Bucket:          values["R2_BUCKET"],
		Port:              port,
		BindHost:          bindHost,
		FrontendOrigin:    origin,
		Workers:           workers,
	}, nil
}

// ListenAddress defaults to loopback. Public deployment requires explicit BIND_HOST.
func (c Config) ListenAddress() string {
	return net.JoinHostPort(valueOrDefault(c.BindHost, "127.0.0.1"), strconv.Itoa(c.Port))
}

func valueOrDefault(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}
