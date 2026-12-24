package s3

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

var errInvalidAdminExpiration = errors.New("expirationDays must be non-negative")

type managementClient interface {
	lifecycleClient
	HeadBucket(context.Context, *awss3.HeadBucketInput, ...func(*awss3.Options)) (*awss3.HeadBucketOutput, error)
	ListMultipartUploads(context.Context, *awss3.ListMultipartUploadsInput, ...func(*awss3.Options)) (*awss3.ListMultipartUploadsOutput, error)
	AbortMultipartUpload(context.Context, *awss3.AbortMultipartUploadInput, ...func(*awss3.Options)) (*awss3.AbortMultipartUploadOutput, error)
	ListObjectsV2(context.Context, *awss3.ListObjectsV2Input, ...func(*awss3.Options)) (*awss3.ListObjectsV2Output, error)
	GetObjectTagging(context.Context, *awss3.GetObjectTaggingInput, ...func(*awss3.Options)) (*awss3.GetObjectTaggingOutput, error)
}

// Admin owns explicit administrative operations, independently of object I/O.
type Admin struct {
	config Config
	client managementClient
}

func NewAdmin(ctx context.Context, cfg Config) (*Admin, error) {
	if cfg.ExpirationDays < 0 {
		return nil, errInvalidAdminExpiration
	}
	client, err := NewClient(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return NewAdminFromClient(client, cfg)
}

// NewAdminFromClient constructs an Admin reusing an existing S3 client.
func NewAdminFromClient(client *awss3.Client, cfg Config) (*Admin, error) {
	if cfg.ExpirationDays < 0 {
		return nil, errInvalidAdminExpiration
	}
	if client == nil {
		return nil, errNilS3Client
	}
	return &Admin{
		config: cfg,
		client: client,
	}, nil
}

type StorageStatus struct {
	Bucket         string                `json:"bucket"`
	Region         string                `json:"region"`
	ExpirationDays int32                 `json:"configuredExpirationDays"`
	LifecycleState string                `json:"lifecycleState"`
	Rules          []types.LifecycleRule `json:"rules"`
}

func (m *Admin) Status(ctx context.Context) (*StorageStatus, error) {
	existing, err := readLifecycle(ctx, m.client, m.config.Bucket)
	if err != nil {
		return nil, err
	}
	plan := planLifecycle(m.config.Bucket, m.config.ExpirationDays, existing)
	var state string
	switch plan.Action {
	case "create":
		state = "missing"
	case "update":
		state = "drifted"
	case "unchanged":
		state = "in-sync"
	case "unmanaged":
		state = "unmanaged"
	}
	return &StorageStatus{
		Bucket:         m.config.Bucket,
		Region:         m.config.Region,
		ExpirationDays: m.config.ExpirationDays,
		LifecycleState: state,
		Rules:          existing.Rules,
	}, nil
}

func (m *Admin) Apply(ctx context.Context, dryRun bool) (*LifecyclePlan, error) {
	if m.config.ExpirationDays == 0 {
		return &LifecyclePlan{
			Bucket: m.config.Bucket,
			Action: "unmanaged",
		}, nil
	}
	existing, err := readLifecycle(ctx, m.client, m.config.Bucket)
	if err != nil {
		return nil, err
	}
	plan := planLifecycle(m.config.Bucket, m.config.ExpirationDays, existing)
	if !dryRun && plan.Changed() {
		if err := writeLifecycle(ctx, m.client, plan); err != nil {
			return nil, err
		}
	}
	return plan, nil
}

type AccessCheck struct {
	Name  string `json:"name"`
	OK    bool   `json:"ok"`
	Error string `json:"error,omitzero"`
}

// Check only verifies read access. It never probes write permissions by mutating data.
func (m *Admin) Check(ctx context.Context) ([]AccessCheck, error) {
	checks := make([]AccessCheck, 0, 2)
	var errs []error
	_, bucketErr := m.client.HeadBucket(ctx, &awss3.HeadBucketInput{Bucket: aws.String(m.config.Bucket)})
	_, lifecycleErr := readLifecycle(ctx, m.client, m.config.Bucket)
	for _, item := range []struct {
		name string
		err  error
	}{
		{"bucket-access", bucketErr},
		{"lifecycle-read", lifecycleErr},
	} {
		check := AccessCheck{
			Name: item.name,
			OK:   item.err == nil,
		}
		if item.err != nil {
			check.Error = item.err.Error()
			errs = append(errs, fmt.Errorf("%s: %w", item.name, item.err))
		}
		checks = append(checks, check)
	}
	return checks, errors.Join(errs...)
}
