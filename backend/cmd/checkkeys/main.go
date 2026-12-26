// Command checkkeys verifies the development credentials without exposing them.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/joho/godotenv"
)

var required = []string{
	"DATABASE_URL", "R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY",
	"R2_BUCKET", "PORT", "FRONTEND_ORIGIN", "WORKERS",
}

func main() {
	if !run() {
		os.Exit(1)
	}
}

func run() bool {
	env, err := loadEnv()
	if err != nil {
		fmt.Println("FAIL Environment: cannot read backend/.env; copy backend/.env.example and check its syntax.")
		fmt.Println("FAIL Neon: not run.")
		fmt.Println("FAIL R2: not run.")
		return false
	}

	allPresent := true
	for _, key := range required {
		if env[key] == "" {
			fmt.Printf("FAIL Environment: missing %s\n", key)
			allPresent = false
		}
	}
	if allPresent {
		fmt.Println("PASS Environment: all required variables are set.")
	}

	neonOK := false
	if env["DATABASE_URL"] == "" {
		fmt.Println("FAIL Neon: not run; DATABASE_URL is missing.")
	} else {
		neonOK = checkNeon(env["DATABASE_URL"])
	}

	r2OK := false
	if !hasAll(env, "R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_BUCKET") {
		fmt.Println("FAIL R2: not run; required credentials are missing.")
	} else {
		r2OK = checkR2(env)
	}

	if allPresent && neonOK && r2OK {
		fmt.Println("PASS Phase 0: all checks passed.")
		return true
	}
	fmt.Println("FAIL Phase 0: correct the failed checks before starting Phase 1.")
	return false
}

// Load only the backend environment file, from the backend directory or
// repository root. Do not fall back to a root or frontend environment file.
func loadEnv() (map[string]string, error) {
	path := filepath.Join("backend", ".env")
	if _, err := os.Stat("go.mod"); err == nil {
		path = ".env"
	}
	return godotenv.Read(path)
}

func hasAll(env map[string]string, keys ...string) bool {
	for _, key := range keys {
		if env[key] == "" {
			return false
		}
	}
	return true
}

func checkNeon(databaseURL string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	config, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		fmt.Println("FAIL Neon: DATABASE_URL is not a valid PostgreSQL connection string.")
		return false
	}
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		fmt.Println("FAIL Neon: " + neonConnectionIssue(err, ctx))
		return false
	}
	defer conn.Close(context.Background())

	var value int
	if err := conn.QueryRow(ctx, "SELECT 1").Scan(&value); err != nil || value != 1 {
		fmt.Println("FAIL Neon: SELECT 1 did not return the expected result.")
		return false
	}
	fmt.Println("PASS Neon: connection and SELECT 1.")
	return true
}

// Classify connection errors without printing the raw error: it may contain
// credentials, the database hostname, or the full connection string.
func neonConnectionIssue(err error, ctx context.Context) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "28P01", "28000":
			return "authentication failed; copy a fresh connection string from Neon."
		case "3D000":
			return "database not found; verify the database in the connection string."
		default:
			return "database rejected the connection; verify the project status and connection settings."
		}
	}

	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return "DNS lookup failed; verify the Neon endpoint and your network."
	}
	var netErr net.Error
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) ||
		(errors.As(err, &netErr) && netErr.Timeout()) {
		return "connection timed out; check network access to PostgreSQL on port 5432 and try another network."
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return "network connection failed; check network access to PostgreSQL on port 5432."
	}
	return "connection failed; check DATABASE_URL, SSL, network and project availability."
}

func checkR2(env map[string]string) (ok bool) {
	account := env["R2_ACCOUNT_ID"]
	if !regexp.MustCompile(`^[0-9a-fA-F]{32}$`).MatchString(account) {
		fmt.Println("FAIL R2: R2_ACCOUNT_ID must be a 32-character hexadecimal account ID.")
		return false
	}

	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		fmt.Println("FAIL R2: could not generate a unique test object key.")
		return false
	}
	key := "pixelpool-checkkeys/" + hex.EncodeToString(nonce[:])
	bucket := env["R2_BUCKET"]
	payload := []byte("PixelPool Phase 0 credential verification")

	client := s3.NewFromConfig(aws.Config{
		Region: "auto",
		Credentials: credentials.NewStaticCredentialsProvider(
			env["R2_ACCESS_KEY_ID"], env["R2_SECRET_ACCESS_KEY"], "",
		),
		HTTPClient:                 &http.Client{Timeout: 20 * time.Second},
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	}, func(o *s3.Options) {
		o.BaseEndpoint = aws.String("https://" + account + ".r2.cloudflarestorage.com")
		o.UsePathStyle = true
	})

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	// A timed-out PUT could still have stored the object, so always attempt
	// deletion, even when an earlier check fails. Use a fresh context.
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cleanupCancel()
		_, err := client.DeleteObject(cleanupCtx, &s3.DeleteObjectInput{
			Bucket: aws.String(bucket),
			Key:    aws.String(key),
		})
		if err != nil {
			fmt.Println("FAIL R2 delete: cleanup failed; check permissions and the pixelpool-checkkeys/ prefix.")
			ok = false
		} else {
			fmt.Println("PASS R2 delete: test object removed.")
		}
	}()

	_, err := client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader(payload),
	})
	if err != nil {
		fmt.Println("FAIL R2 upload: check bucket, account ID, credentials, Object Read & Write permission and network.")
		return false
	}
	fmt.Println("PASS R2 upload.")

	object, err := client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		fmt.Println("FAIL R2 download: check bucket and object read permission.")
		return false
	}
	matches := sameBytes(object.Body, payload)
	object.Body.Close()
	if !matches {
		fmt.Println("FAIL R2 download: downloaded bytes did not match.")
		return false
	}
	fmt.Println("PASS R2 download: bytes match.")

	presigner := s3.NewPresignClient(client)
	signed, err := presigner.PresignGetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	}, func(o *s3.PresignOptions) {
		o.Expires = 2 * time.Minute
	})
	if err != nil {
		fmt.Println("FAIL R2 presign: could not create a presigned GET URL.")
		return false
	}
	fmt.Println("PASS R2 presign: URL generated.")

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, signed.URL, nil)
	if err != nil {
		fmt.Println("FAIL R2 presigned fetch: invalid request.")
		return false
	}
	httpClient := &http.Client{
		Timeout: 20 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		fmt.Println("FAIL R2 presigned fetch: check network access and credentials.")
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !sameBytes(resp.Body, payload) {
		fmt.Println("FAIL R2 presigned fetch: response was not successful or bytes did not match.")
		return false
	}
	fmt.Println("PASS R2 presigned fetch: bytes match.")
	return true
}

func sameBytes(reader io.Reader, expected []byte) bool {
	actual, err := io.ReadAll(io.LimitReader(reader, int64(len(expected))+1))
	return err == nil && bytes.Equal(actual, expected)
}
