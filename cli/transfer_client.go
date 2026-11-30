package sprinkles

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"cloud.google.com/go/storage"
	"github.com/broadinstitute/sprinkles/gcsurl"
)

type GCSTransferClient struct {
	gcsClient *storage.Client
}

type TransferClient interface {
	uploadFile(ctx context.Context, localPath, destPath string) error
	downloadFile(ctx context.Context, sourcePath, localPath string) error
}

func (tc *GCSTransferClient) uploadFile(ctx context.Context, localPath, gcsPath string) error {
	bucket, object, err := parseGCSPath(gcsPath)
	if err != nil {
		return err
	}

	f, err := os.Open(localPath)
	if err != nil {
		return fmt.Errorf("opening local file: %w", err)
	}
	defer f.Close()

	w := tc.gcsClient.Bucket(bucket).Object(object).NewWriter(ctx)
	if _, err := io.Copy(w, f); err != nil {
		w.Close()
		return fmt.Errorf("uploading to %s: %w", gcsPath, err)
	}
	return w.Close()
}

// downloadFile copies a GCS object to localPath. The key in gcsPath is
// percent-encoded, and gcsPath may pin a specific object generation as
// "gs://bucket/key#<generation>" (see package gcsurl); the download then
// fails rather than silently reading newer content if that generation is no
// longer available.
func (tc *GCSTransferClient) downloadFile(ctx context.Context, gcsPath, localPath string) error {
	bucket, object, generation, err := gcsurl.ParseObject(gcsPath)
	if err != nil {
		return err
	}
	obj := tc.gcsClient.Bucket(bucket).Object(object)
	if generation != 0 {
		obj = obj.Generation(generation)
	}
	r, err := obj.NewReader(ctx)
	if err != nil {
		if generation != 0 && errors.Is(err, storage.ErrObjectNotExist) {
			return fmt.Errorf("opening GCS object %s: generation %d not found (the object was overwritten or deleted and that generation is not retained): %w", gcsPath, generation, err)
		}
		return fmt.Errorf("opening GCS object: %w", err)
	}
	defer r.Close()

	f, err := os.Create(localPath)
	if err != nil {
		return fmt.Errorf("creating local file: %w", err)
	}
	defer f.Close()

	if _, err := io.Copy(f, r); err != nil {
		return fmt.Errorf("downloading object: %w", err)
	}
	return nil
}

// parseGCSPath splits a gs:// URL that is written to (an upload destination,
// job_summary.json) into bucket and decoded object key. Keys are
// percent-encoded in gs:// URLs (see package gcsurl); a generation is
// rejected, since a write always creates a new one.
func parseGCSPath(gcsPath string) (bucket, object string, err error) {
	bucket, object, err = gcsurl.ParseNoGeneration(gcsPath)
	if err != nil {
		return "", "", err
	}
	if object == "" {
		return "", "", fmt.Errorf("invalid GCS path %q: must name an object (gs://<bucket>/<key>)", gcsPath)
	}
	return bucket, object, nil
}
