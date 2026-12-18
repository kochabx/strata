package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	transfertypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awss3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/strata"
)

const (
	WaitObjectTimeout = 60 * time.Second // S3对象一致性等待超时
)

type Store struct {
	client          *awss3.Client
	transfer        *transfermanager.Client
	bucket          string
	waitAfterUpload bool
	kmsKeyID        string
	storageClass    transfertypes.StorageClass
	expirationDays  int32
}

type Config struct {
	Region          string
	Bucket          string
	Endpoint        string
	AccessKey       string
	SecretKey       string
	PathStyle       bool
	WaitAfterUpload bool
	KMSKeyID        string
	StorageClass    string
	ExpirationDays  int32
}

func New(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.ExpirationDays < 0 {
		return nil, fmt.Errorf("S3 lifecycle expirationDays must be non-negative")
	}
	client, err := newClient(ctx, cfg)
	if err != nil {
		return nil, err
	}

	return &Store{
		client:          client,
		transfer:        transfermanager.New(client),
		bucket:          cfg.Bucket,
		waitAfterUpload: cfg.WaitAfterUpload,
		kmsKeyID:        cfg.KMSKeyID,
		storageClass:    transfertypes.StorageClass(cfg.StorageClass),
		expirationDays:  cfg.ExpirationDays,
	}, nil
}

func newClient(ctx context.Context, cfg Config) (*awss3.Client, error) {
	loadOptions := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(cfg.Region),
	}
	if cfg.AccessKey != "" || cfg.SecretKey != "" {
		loadOptions = append(loadOptions, awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			cfg.AccessKey,
			cfg.SecretKey,
			"",
		)))
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, loadOptions...)
	if err != nil {
		return nil, fmt.Errorf("load AWS configuration: %w", err)
	}

	client := awss3.NewFromConfig(awsCfg, func(o *awss3.Options) {
		o.UsePathStyle = cfg.PathStyle
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		}
	})

	return client, nil
}

func (s *Store) Put(ctx context.Context, key string, reader io.Reader, metadata strata.ObjectMetadata) error {
	input := s.buildPutObjectInput(key, reader, metadata)
	s.applyServerSideEncryption(input)

	log.Debug("Putting S3 object",
		"bucket", s.bucket,
		"key", key,
		"source", metadata.SourceName,
		"name", metadata.Name,
		"compressed", metadata.Compressed,
		"size", metadata.Size,
		"kms", s.kmsKeyID != "",
		"storage_class", string(s.storageClass),
		"wait", s.waitAfterUpload,
	)
	if _, err := s.transfer.UploadObject(ctx, input); err != nil {
		return fmt.Errorf("upload object %q: %w", key, err)
	}

	if s.waitAfterUpload {
		if err := s.waitForObject(ctx, key); err != nil {
			return err
		}
	}
	log.Debug("S3 object put", "bucket", s.bucket, "key", key)
	return nil
}

func (s *Store) buildPutObjectInput(
	key string,
	reader io.Reader,
	metadata strata.ObjectMetadata,
) *transfermanager.UploadObjectInput {
	input := &transfermanager.UploadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
		Body:   reader,
		Metadata: map[string]string{
			"source":      metadata.SourceName,
			"name":        metadata.Name,
			"compressed":  strconv.FormatBool(metadata.Compressed),
			"upload-time": time.Now().Format(time.DateTime),
		},
	}
	if metadata.Size >= 0 {
		input.ContentLength = aws.Int64(metadata.Size)
	}
	input.Tagging = aws.String(managedTag)
	if s.expirationDays > 0 {
		input.Tagging = aws.String(managedTag + "&" + lifecycleTag)
	}
	if s.storageClass != "" {
		input.StorageClass = s.storageClass
	}
	return input
}

func (s *Store) applyServerSideEncryption(input *transfermanager.UploadObjectInput) {
	if s.kmsKeyID == "" {
		return
	}
	input.ServerSideEncryption = transfertypes.ServerSideEncryptionAwsKms
	input.SSEKMSKeyID = aws.String(s.kmsKeyID)
}

// Open streams an object; the caller must close it, which stops the download.
func (s *Store) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	log.Debug("Opening S3 object", "bucket", s.bucket, "key", key)
	output, err := s.client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, mapGetError(key, err)
	}
	return output.Body, nil
}

func (s *Store) Get(ctx context.Context, key string, writer io.Writer) error {
	body, err := s.Open(ctx, key)
	if err != nil {
		return err
	}
	defer body.Close()
	if _, err := io.Copy(writer, body); err != nil {
		return fmt.Errorf("write object %q: %w", key, err)
	}
	log.Debug("S3 object downloaded", "bucket", s.bucket, "key", key)
	return nil
}

func (s *Store) Delete(ctx context.Context, name string) error {
	log.Debug("Deleting S3 object", "bucket", s.bucket, "key", name)
	_, err := s.client.DeleteObject(ctx, &awss3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(name),
	})
	if err != nil {
		return fmt.Errorf("delete object %q: %w", name, err)
	}
	log.Debug("S3 object deleted", "bucket", s.bucket, "key", name)
	return nil
}

func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	_, err := s.client.HeadObject(ctx, &awss3.HeadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err == nil {
		return true, nil
	}
	if _, ok := errors.AsType[*awss3types.NotFound](err); ok {
		return false, nil
	}
	if response, ok := errors.AsType[*smithyhttp.ResponseError](err); ok && response.HTTPStatusCode() == 404 {
		return false, nil
	}
	return false, fmt.Errorf("head object %q: %w", key, err)
}

func (s *Store) waitForObject(ctx context.Context, key string) error {
	log.Debug("Waiting for S3 object", "bucket", s.bucket, "key", key)
	if err := awss3.NewObjectExistsWaiter(s.client).Wait(ctx, &awss3.HeadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	}, WaitObjectTimeout); err != nil {
		return fmt.Errorf("wait for object %q: %w", key, err)
	}
	log.Debug("S3 object is visible", "bucket", s.bucket, "key", key)
	return nil
}
