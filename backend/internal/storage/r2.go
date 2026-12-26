// Package storage provides private, S3-compatible object storage operations.
package storage

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

var (
	ErrPut            = errors.New("R2 object upload failed")
	ErrGet            = errors.New("R2 object download failed")
	ErrDelete         = errors.New("R2 object deletion failed")
	ErrPresign        = errors.New("R2 presigned URL generation failed")
	ErrObjectNotFound = errors.New("R2 object not found")
)

type R2 struct {
	client    *s3.Client
	presigner *s3.PresignClient
	bucket    string
}

func NewR2(accountID, accessKeyID, secretAccessKey, bucket string) *R2 {
	client := &http.Client{
		Timeout: 60 * time.Second,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return newR2("https://"+accountID+".r2.cloudflarestorage.com", accessKeyID, secretAccessKey, bucket, client)
}

func newR2(endpoint, accessKeyID, secretAccessKey, bucket string, httpClient aws.HTTPClient) *R2 {
	client := s3.NewFromConfig(aws.Config{
		Region:      "auto",
		Credentials: credentials.NewStaticCredentialsProvider(accessKeyID, secretAccessKey, ""),
		HTTPClient:  httpClient,
		Retryer: func() aws.Retryer {
			return retry.NewStandard(func(o *retry.StandardOptions) {
				// Three total attempts; the SDK backs off on transient errors.
				o.MaxAttempts = 3
				o.MaxBackoff = 2 * time.Second
			})
		},
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
	}, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
	return &R2{client: client, presigner: s3.NewPresignClient(client), bucket: bucket}
}

// Put streams a seekable body. Seekability allows the SDK to rewind it on
// retry; the caller owns and closes the reader.
func (r *R2) Put(ctx context.Context, key string, body io.ReadSeeker, size int64, contentType string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if body == nil || size <= 0 || key == "" {
		return ErrPut
	}
	if _, err := body.Seek(0, io.SeekStart); err != nil {
		return ErrPut
	}
	_, err := r.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(r.bucket),
		Key:           aws.String(key),
		Body:          body,
		ContentLength: aws.Int64(size),
		ContentType:   aws.String(contentType),
	})
	return operationError(ctx, err, ErrPut)
}

// Open returns the streaming object body; the caller must close it.
func (r *R2) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	object, err := r.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(r.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) && (apiErr.ErrorCode() == "NoSuchKey" || apiErr.ErrorCode() == "NotFound") {
			return nil, ErrObjectNotFound
		}
		return nil, operationError(ctx, err, ErrGet)
	}
	return object.Body, nil
}

// Delete is idempotent for missing objects.
func (r *R2) Delete(ctx context.Context, key string) error {
	_, err := r.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(r.bucket),
		Key:    aws.String(key),
	})
	return operationError(ctx, err, ErrDelete)
}

// PresignGet generates a temporary download URL without exposing the secret key.
func (r *R2) PresignGet(ctx context.Context, key string, expires time.Duration) (string, error) {
	return r.presign(ctx, key, "", expires)
}

// PresignDownload signs a GET with an attachment disposition. Preview URLs
// continue to use PresignGet, and the bucket remains private.
func (r *R2) PresignDownload(ctx context.Context, key, filename string, expires time.Duration) (string, error) {
	if filename == "" {
		return "", ErrPresign
	}
	disposition := mime.FormatMediaType("attachment", map[string]string{"filename": filename})
	if disposition == "" {
		return "", ErrPresign
	}
	return r.presign(ctx, key, disposition, expires)
}

func (r *R2) presign(ctx context.Context, key, disposition string, expires time.Duration) (string, error) {
	if key == "" || expires < time.Second || expires > 7*24*time.Hour {
		return "", ErrPresign
	}
	input := &s3.GetObjectInput{Bucket: aws.String(r.bucket), Key: aws.String(key)}
	if disposition != "" {
		input.ResponseContentDisposition = aws.String(disposition)
	}
	signed, err := r.presigner.PresignGetObject(ctx, input, func(o *s3.PresignOptions) {
		o.Expires = expires
	})
	if err != nil {
		return "", operationError(ctx, err, ErrPresign)
	}
	return signed.URL, nil
}

// SDK errors may contain signed URLs and credential details. Return only a
// fixed operation error (or a context error) to the application.
func operationError(ctx context.Context, err, fallback error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return fallback
}
