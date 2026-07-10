package gcs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"

	"cloud.google.com/go/storage"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Client struct {
	inner *storage.Client
}

func NewClient(ctx context.Context) (*Client, error) {
	c, err := storage.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("create gcs client: %w", err)
	}
	return &Client{inner: c}, nil
}

func (c *Client) Close() {
	c.inner.Close()
}

// NewReader returns a streaming reader for the GCS object. The caller must close it.
// Maps 403/404 to gRPC InvalidArgument (permanent) and 5xx to Unavailable (transient).
func (c *Client) NewReader(ctx context.Context, bucket, object string) (io.ReadCloser, error) {
	r, err := c.inner.Bucket(bucket).Object(object).NewReader(ctx)
	if err != nil {
		var apiErr *googleapi.Error
		if errors.As(err, &apiErr) {
			switch apiErr.Code {
			case http.StatusNotFound, http.StatusForbidden:
				return nil, status.Errorf(codes.InvalidArgument, "gcs object not accessible (%d): gs://%s/%s", apiErr.Code, bucket, object)
			case http.StatusServiceUnavailable, http.StatusTooManyRequests, http.StatusBadGateway, http.StatusGatewayTimeout:
				return nil, status.Errorf(codes.Unavailable, "gcs unavailable (%d): gs://%s/%s", apiErr.Code, bucket, object)
			}
		}
		return nil, fmt.Errorf("open gcs reader gs://%s/%s: %w", bucket, object, err)
	}
	return r, nil
}

// UploadFile uploads a local file to GCS.
func (c *Client) UploadFile(ctx context.Context, bucket, object, localPath string) error {
	f, err := os.Open(localPath)
	if err != nil {
		return fmt.Errorf("open local file %s: %w", localPath, err)
	}
	defer f.Close()

	w := c.inner.Bucket(bucket).Object(object).NewWriter(ctx)
	if _, err := io.Copy(w, f); err != nil {
		_ = w.Close()
		return fmt.Errorf("upload gs://%s/%s: %w", bucket, object, err)
	}
	if err := w.Close(); err != nil {
		return fmt.Errorf("close gcs writer gs://%s/%s: %w", bucket, object, err)
	}
	return nil
}

// DeleteWithPrefix deletes all GCS objects whose name starts with the given prefix.
// Used to clean up partial segment uploads on preemption.
func (c *Client) DeleteWithPrefix(ctx context.Context, bucket, prefix string) error {
	it := c.inner.Bucket(bucket).Objects(ctx, &storage.Query{Prefix: prefix})
	for {
		attrs, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return fmt.Errorf("list gcs objects gs://%s/%s: %w", bucket, prefix, err)
		}
		if err := c.inner.Bucket(bucket).Object(attrs.Name).Delete(ctx); err != nil {
			return fmt.Errorf("delete gcs object gs://%s/%s: %w", bucket, attrs.Name, err)
		}
	}
	return nil
}
