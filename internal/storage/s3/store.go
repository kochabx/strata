package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	transfertypes "github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager/types"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awss3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/strata"
)

const (
	WaitObjectTimeout = 60 * time.Second
	abortTimeout      = 5 * time.Second
)

var (
	errNilS3Client            = errors.New("S3 client is nil")
	errInvalidStoreExpiration = errors.New("S3 lifecycle expirationDays must be non-negative")
)

type Store struct {
	rangeReads      atomic.Int64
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
		return nil, errInvalidStoreExpiration
	}
	client, err := NewClient(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return NewFromClient(client, cfg)
}

// NewFromClient constructs a Store reusing an existing S3 client.
func NewFromClient(client *awss3.Client, cfg Config) (*Store, error) {
	if cfg.ExpirationDays < 0 {
		return nil, errInvalidStoreExpiration
	}
	if client == nil {
		return nil, errNilS3Client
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

// NewClient creates a shared AWS S3 client with tuned HTTP connection pooling and timeouts.
func NewClient(ctx context.Context, cfg Config) (*awss3.Client, error) {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   128,
		MaxConnsPerHost:       128,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	httpClient := &http.Client{Transport: transport}

	loadOptions := []func(*awsconfig.LoadOptions) error{
		awsconfig.WithRegion(cfg.Region),
		awsconfig.WithHTTPClient(httpClient),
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
		if ctx.Err() != nil && (metadata.Size < 0 || metadata.Size > 8<<20) {
			s.abortKeyUploads(ctx, key)
		}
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

// abortKeyUploads performs a best-effort paginated multipart abort when an upload context is canceled.
func (s *Store) abortKeyUploads(ctx context.Context, key string) {
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), abortTimeout)
	defer cancel()
	var keyMarker, uploadIDMarker *string
	for {
		listed, err := s.client.ListMultipartUploads(abortCtx, &awss3.ListMultipartUploadsInput{
			Bucket:         aws.String(s.bucket),
			Prefix:         aws.String(key),
			KeyMarker:      keyMarker,
			UploadIdMarker: uploadIDMarker,
		})
		if err != nil {
			return
		}
		for _, u := range listed.Uploads {
			if aws.ToString(u.Key) == key && u.UploadId != nil {
				_, _ = s.client.AbortMultipartUpload(abortCtx, &awss3.AbortMultipartUploadInput{
					Bucket:   aws.String(s.bucket),
					Key:      u.Key,
					UploadId: u.UploadId,
				})
			}
		}
		if !aws.ToBool(listed.IsTruncated) {
			return
		}
		keyMarker = listed.NextKeyMarker
		uploadIDMarker = listed.NextUploadIdMarker
	}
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
			"source":      encodeMetadataValue(metadata.SourceName),
			"name":        encodeMetadataValue(metadata.Name),
			"compressed":  strconv.FormatBool(metadata.Compressed),
			"upload-time": time.Now().UTC().Format(time.RFC3339),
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

func encodeMetadataValue(s string) string {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return url.PathEscape(s)
		}
	}
	return s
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
		return nil, mapObjectError(key, err)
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

func headObjectInput(bucket, key string) *awss3.HeadObjectInput {
	return &awss3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)}
}

func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	_, err := s.client.HeadObject(ctx, headObjectInput(s.bucket, key))
	if err == nil {
		return true, nil
	}
	if isNotFoundError(err) {
		return false, nil
	}
	return false, fmt.Errorf("head object %q: %w", key, err)
}

func (s *Store) waitForObject(ctx context.Context, key string) error {
	log.Debug("Waiting for S3 object", "bucket", s.bucket, "key", key)
	if err := awss3.NewObjectExistsWaiter(s.client).Wait(ctx, headObjectInput(s.bucket, key), WaitObjectTimeout); err != nil {
		return fmt.Errorf("wait for object %q: %w", key, err)
	}
	log.Debug("S3 object is visible", "bucket", s.bucket, "key", key)
	return nil
}

func isNotFoundError(err error) bool {
	if _, ok := errors.AsType[*awss3types.NotFound](err); ok {
		return true
	}
	if _, ok := errors.AsType[*awss3types.NoSuchKey](err); ok {
		return true
	}
	if api, ok := errors.AsType[smithy.APIError](err); ok {
		switch api.ErrorCode() {
		case "NotFound", "NoSuchKey":
			return true
		}
	}
	if response, ok := errors.AsType[*smithyhttp.ResponseError](err); ok && response.HTTPStatusCode() == http.StatusNotFound {
		return true
	}
	return false
}
