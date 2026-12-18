package s3

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"testing"
	"uuid"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/kochabx/strata/internal/strata"
)

func TestS3CompatibleObjectLifecycle(t *testing.T) {
	store, cfg := integrationStore(t)
	ctx := context.Background()
	body := bytes.Repeat([]byte{0, 1, 2, 255}, 16384)
	if err := store.Put(ctx, "files/data", bytes.NewReader(body), strata.ObjectMetadata{
		Size:       int64(len(body)),
		SourceName: "files",
		Name:       "data",
		Compressed: false,
	}); err != nil {
		t.Fatal(err)
	}
	admin, err := NewAdmin(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	managed, err := admin.IsManaged(ctx, "files/data")
	if err != nil || !managed {
		t.Fatalf("managed=%v err=%v", managed, err)
	}
	tags, err := store.client.GetObjectTagging(ctx, &awss3.GetObjectTaggingInput{Bucket: aws.String(cfg.Bucket), Key: aws.String("files/data")})
	if err != nil {
		t.Fatal(err)
	}
	for _, tag := range tags.TagSet {
		if aws.ToString(tag.Key) == "strata-expire" {
			t.Fatal("non-expiring upload received expiration tag")
		}
	}
	var output bytes.Buffer
	if err := store.Get(ctx, "files/data", &output); err != nil || !bytes.Equal(output.Bytes(), body) {
		t.Fatalf("download differs: %v", err)
	}
	observation, err := store.Inspect(ctx, "files/data")
	if err != nil || observation.Availability != strata.ObjectAvailable {
		t.Fatalf("observation=%+v err=%v", observation, err)
	}
	status, err := store.Thaw(ctx, "files/data", strata.ThawOptions{Days: 3, Tier: "Standard"})
	if err != nil || status.State != strata.ThawAvailable {
		t.Fatalf("status=%+v err=%v", status, err)
	}
	if err := store.Delete(ctx, "files/data"); err != nil {
		t.Fatal(err)
	}
	observation, err = store.Inspect(ctx, "files/data")
	if err != nil || observation.Availability != strata.ObjectMissing {
		t.Fatalf("missing=%+v err=%v", observation, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := store.Put(canceled, "files/data", bytes.NewReader(body), strata.ObjectMetadata{Size: int64(len(body))}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled upload: %v", err)
	}
	if exists, err := store.Exists(ctx, "files/data"); err != nil || exists {
		t.Fatalf("canceled upload became visible: exists=%v err=%v", exists, err)
	}
	if err := store.Put(ctx, "files/data", errorReader{}, strata.ObjectMetadata{Size: -1}); err == nil {
		t.Fatal("broken source upload succeeded")
	}
}

type errorReader struct{}

func (errorReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

func integrationStore(t *testing.T) (*Store, Config) {
	t.Helper()
	endpoint := os.Getenv("STRATA_TEST_S3_ENDPOINT")
	if endpoint == "" {
		if os.Getenv("STRATA_REQUIRE_INTEGRATION") == "1" {
			t.Fatal("integration service configuration is required")
		}
		t.Skip("set STRATA_TEST_S3_ENDPOINT to run S3 integration tests")
	}
	ctx := context.Background()
	cfg := Config{
		Region:       "us-east-1",
		Bucket:       "strata-test-" + uuid.NewV7().String(),
		Endpoint:     endpoint,
		AccessKey:    "test",
		SecretKey:    "test",
		PathStyle:    true,
		StorageClass: "STANDARD",
	}
	store, err := New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(cfg.Bucket)}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		objects, err := store.client.ListObjectsV2(ctx, &awss3.ListObjectsV2Input{Bucket: aws.String(cfg.Bucket)})
		if err == nil {
			for _, object := range objects.Contents {
				_, _ = store.client.DeleteObject(ctx, &awss3.DeleteObjectInput{Bucket: aws.String(cfg.Bucket), Key: object.Key})
			}
		}
		uploads, _ := store.client.ListMultipartUploads(ctx, &awss3.ListMultipartUploadsInput{Bucket: aws.String(cfg.Bucket)})
		if uploads != nil {
			for _, u := range uploads.Uploads {
				_, _ = store.client.AbortMultipartUpload(ctx, &awss3.AbortMultipartUploadInput{Bucket: aws.String(cfg.Bucket), Key: u.Key, UploadId: u.UploadId})
			}
		}
		if _, err := store.client.DeleteBucket(ctx, &awss3.DeleteBucketInput{Bucket: aws.String(cfg.Bucket)}); err != nil {
			t.Errorf("cleanup bucket: %v", err)
		}
	})

	return store, cfg
}
