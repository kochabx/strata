package s3

import (
	"bytes"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	transfertypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	"github.com/kochabx/strata/internal/strata"
)

func TestApplyServerSideEncryptionDisabled(t *testing.T) {
	storage := &Store{}
	input := &transfermanager.UploadObjectInput{}

	storage.applyServerSideEncryption(input)

	if input.ServerSideEncryption != "" {
		t.Fatalf("ServerSideEncryption = %q, want empty", input.ServerSideEncryption)
	}
	if input.SSEKMSKeyID != nil {
		t.Fatalf("SSEKMSKeyID = %q, want nil", aws.ToString(input.SSEKMSKeyID))
	}
}

func TestApplyServerSideEncryptionKMS(t *testing.T) {
	storage := &Store{kmsKeyID: "arn:aws:kms:ap-southeast-1:123456789012:key/example"}
	input := &transfermanager.UploadObjectInput{}

	storage.applyServerSideEncryption(input)

	if input.ServerSideEncryption != transfertypes.ServerSideEncryptionAwsKms {
		t.Fatalf("ServerSideEncryption = %q, want %q", input.ServerSideEncryption, transfertypes.ServerSideEncryptionAwsKms)
	}
	if got := aws.ToString(input.SSEKMSKeyID); got != storage.kmsKeyID {
		t.Fatalf("SSEKMSKeyID = %q, want %q", got, storage.kmsKeyID)
	}
}

func TestBuildPutObjectInputSetsContentLength(t *testing.T) {
	storage := &Store{bucket: "logs"}
	input := storage.buildPutObjectInput("app.log", bytes.NewReader([]byte("hello")), strata.ObjectMetadata{
		SourceName: "demo",
		Name:       "app.log",
		Size:       5,
	})

	if got := aws.ToInt64(input.ContentLength); got != 5 {
		t.Fatalf("ContentLength = %d, want 5", got)
	}
}

func TestBuildPutObjectInputSetsZeroContentLength(t *testing.T) {
	storage := &Store{bucket: "logs"}
	input := storage.buildPutObjectInput("empty.log", bytes.NewReader(nil), strata.ObjectMetadata{
		SourceName: "demo",
		Name:       "empty.log",
		Size:       0,
	})

	if input.ContentLength == nil {
		t.Fatal("ContentLength must be set for empty objects")
	}
	if got := aws.ToInt64(input.ContentLength); got != 0 {
		t.Fatalf("ContentLength = %d, want 0", got)
	}
}

func TestBuildPutObjectInputOmitsUnknownContentLength(t *testing.T) {
	storage := &Store{bucket: "logs"}
	input := storage.buildPutObjectInput("app.log.zst", bytes.NewReader([]byte("zstd-stream")), strata.ObjectMetadata{
		SourceName: "demo",
		Name:       "app.log",
		Compressed: true,
		Size:       -1,
	})

	if input.ContentLength != nil {
		t.Fatalf("ContentLength = %d, want nil", aws.ToInt64(input.ContentLength))
	}
	if got := input.Metadata["compressed"]; got != "true" {
		t.Fatalf("compressed metadata = %s, want %t", got, true)
	}
}

func TestBuildPutObjectInputSetsOneZoneIAStorageClass(t *testing.T) {
	storage := &Store{
		bucket:       "logs",
		storageClass: transfertypes.StorageClassOnezoneIa,
	}
	input := storage.buildPutObjectInput("app.log", bytes.NewReader([]byte("hello")), strata.ObjectMetadata{
		SourceName: "demo",
		Name:       "app.log",
		Size:       5,
	})

	if input.StorageClass != transfertypes.StorageClassOnezoneIa {
		t.Fatalf("StorageClass = %q, want %q", input.StorageClass, transfertypes.StorageClassOnezoneIa)
	}
}

func TestBuildPutObjectInputSetsStandardIAStorageClass(t *testing.T) {
	storage := &Store{
		bucket:       "logs",
		storageClass: transfertypes.StorageClassStandardIa,
	}
	input := storage.buildPutObjectInput("app.log", bytes.NewReader([]byte("hello")), strata.ObjectMetadata{
		SourceName: "demo",
		Name:       "app.log",
		Size:       5,
	})

	if input.StorageClass != transfertypes.StorageClassStandardIa {
		t.Fatalf("StorageClass = %q, want %q", input.StorageClass, transfertypes.StorageClassStandardIa)
	}
}

func TestBuildPutObjectInputUsesDefaultStorageClassWhenUnset(t *testing.T) {
	storage := &Store{bucket: "logs"}
	input := storage.buildPutObjectInput("app.log", bytes.NewReader([]byte("hello")), strata.ObjectMetadata{
		SourceName: "demo",
		Name:       "app.log",
		Size:       5,
	})

	if input.StorageClass != "" {
		t.Fatalf("StorageClass = %q, want empty", input.StorageClass)
	}
}
