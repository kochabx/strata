package s3

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

type managementFake struct {
	*fakeLifecycleClient
	mu           sync.Mutex
	headErr      error
	uploadPages  []*awss3.ListMultipartUploadsOutput
	uploadInputs []awss3.ListMultipartUploadsInput
	objectPages  []*awss3.ListObjectsV2Output
	objectInputs []awss3.ListObjectsV2Input
	aborted      []string
	abortErr     map[string]error
	tags         map[string][]types.Tag
	tagErr       error
	listErr      error
}

func (f *managementFake) HeadBucket(
	context.Context,
	*awss3.HeadBucketInput,
	...func(*awss3.Options),
) (*awss3.HeadBucketOutput, error) {
	return &awss3.HeadBucketOutput{}, f.headErr
}

func (f *managementFake) ListMultipartUploads(
	_ context.Context,
	in *awss3.ListMultipartUploadsInput,
	_ ...func(*awss3.Options),
) (*awss3.ListMultipartUploadsOutput, error) {
	f.uploadInputs = append(f.uploadInputs, *in)
	if f.listErr != nil {
		return nil, f.listErr
	}
	page := f.uploadPages[0]
	if len(f.uploadPages) > 1 {
		f.uploadPages = f.uploadPages[1:]
	}
	return page, nil
}

func (f *managementFake) AbortMultipartUpload(
	_ context.Context,
	in *awss3.AbortMultipartUploadInput,
	_ ...func(*awss3.Options),
) (*awss3.AbortMultipartUploadOutput, error) {
	f.mu.Lock()
	f.aborted = append(f.aborted, aws.ToString(in.UploadId))
	err := f.abortErr[aws.ToString(in.UploadId)]
	f.mu.Unlock()
	return &awss3.AbortMultipartUploadOutput{}, err
}

func (f *managementFake) ListObjectsV2(
	_ context.Context,
	in *awss3.ListObjectsV2Input,
	_ ...func(*awss3.Options),
) (*awss3.ListObjectsV2Output, error) {
	f.objectInputs = append(f.objectInputs, *in)
	if f.listErr != nil {
		return nil, f.listErr
	}
	page := f.objectPages[0]
	if len(f.objectPages) > 1 {
		f.objectPages = f.objectPages[1:]
	}
	return page, nil
}

func (f *managementFake) GetObjectTagging(
	_ context.Context,
	in *awss3.GetObjectTaggingInput,
	_ ...func(*awss3.Options),
) (*awss3.GetObjectTaggingOutput, error) {
	return &awss3.GetObjectTaggingOutput{TagSet: f.tags[aws.ToString(in.Key)]}, f.tagErr
}

func TestAdminApplyPreviewAndStatus(t *testing.T) {
	f := &managementFake{fakeLifecycleClient: &fakeLifecycleClient{}}
	m := &Admin{config: Config{Bucket: "logs", ExpirationDays: 90}, client: f}
	plan, err := m.Apply(context.Background(), true)
	if err != nil || plan.Action != "create" || f.input != nil {
		t.Fatalf("preview wrote configuration: %+v %v", plan, err)
	}
	status, err := m.Status(context.Background())
	if err != nil || status.LifecycleState != "missing" {
		t.Fatalf("status: %+v %v", status, err)
	}
	if _, err = m.Apply(context.Background(), false); err != nil || f.input == nil {
		t.Fatalf("apply: %v", err)
	}
	f.existing.Rules = f.input.LifecycleConfiguration.Rules
	f.input = nil
	status, err = m.Status(context.Background())
	if err != nil || status.LifecycleState != "in-sync" {
		t.Fatalf("status: %+v %v", status, err)
	}
	m.config.ExpirationDays = 30
	status, err = m.Status(context.Background())
	if err != nil || status.LifecycleState != "drifted" {
		t.Fatalf("status: %+v %v", status, err)
	}
	m.config.ExpirationDays = 0
	f.getErr = errors.New("must not be read")
	plan, err = m.Apply(context.Background(), false)
	if err != nil || plan.Action != "unmanaged" || f.input != nil {
		t.Fatalf("disabled lifecycle: %+v %v", plan, err)
	}
}

func TestAdminCheckReportsBothFailuresWithoutWrites(t *testing.T) {
	denied := errors.New("denied")
	f := &managementFake{fakeLifecycleClient: &fakeLifecycleClient{getErr: denied}, headErr: denied}
	m := &Admin{config: Config{Bucket: "logs"}, client: f}
	checks, err := m.Check(context.Background())
	if !errors.Is(err, denied) || len(checks) != 2 || checks[0].OK || checks[1].OK || f.input != nil {
		t.Fatalf("checks=%+v err=%v", checks, err)
	}
	f.headErr = nil
	f.getErr = &smithy.GenericAPIError{Code: "NoSuchLifecycleConfiguration"}
	checks, err = m.Check(context.Background())
	if err != nil || !checks[1].OK {
		t.Fatalf("missing lifecycle should be readable: %v", err)
	}
}

func TestMultipartPaginationAndAgeSelection(t *testing.T) {
	cutoff := time.Now().Add(-24 * time.Hour)
	old := cutoff.Add(-time.Hour)
	recent := cutoff.Add(time.Hour)
	f := &managementFake{
		uploadPages: []*awss3.ListMultipartUploadsOutput{
			{
				Uploads: []types.MultipartUpload{
					{Key: aws.String("logs/a"), UploadId: aws.String("old"), Initiated: &old},
					{Key: aws.String("logs/b"), UploadId: aws.String("new"), Initiated: &recent},
				},
				IsTruncated:        aws.Bool(true),
				NextKeyMarker:      aws.String("logs/b"),
				NextUploadIdMarker: aws.String("new"),
			},
			{
				Uploads: []types.MultipartUpload{
					{Key: aws.String("logs/c"), UploadId: aws.String("unknown")},
					{Key: aws.String("logs/d"), UploadId: aws.String("old2"), Initiated: &old},
				},
			},
		},
	}
	m := &Admin{config: Config{Bucket: "logs"}, client: f}
	uploads, err := m.Uploads(context.Background(), UploadFilter{Prefix: "logs/", Before: cutoff})
	if err != nil || len(uploads) != 2 || uploads[1].ID != "old2" {
		t.Fatalf("uploads=%+v err=%v", uploads, err)
	}
	if aws.ToString(f.uploadInputs[1].KeyMarker) != "logs/b" || aws.ToString(f.uploadInputs[1].UploadIdMarker) != "new" {
		t.Fatal("lost pagination markers")
	}
}

func TestAbortPreviewPartialFailureAndAlreadyGone(t *testing.T) {
	denied := errors.New("denied")
	f := &managementFake{
		abortErr: map[string]error{"gone": &smithy.GenericAPIError{Code: "NoSuchUpload"}, "denied": denied},
	}
	m := &Admin{config: Config{Bucket: "logs"}, client: f}
	uploads := []Upload{{Key: "a", ID: "gone"}, {Key: "b", ID: "denied"}, {Key: "c", ID: "ok"}}
	preview, err := m.AbortUploads(context.Background(), uploads, true)
	if err != nil || len(f.aborted) != 0 || preview[0].State != "would-abort" {
		t.Fatal("preview aborted an upload")
	}
	results, err := m.AbortUploads(context.Background(), uploads, false)
	if !errors.Is(err, denied) || len(f.aborted) != 3 || results[0].State != "already-gone" || results[1].State != "failed" || results[2].State != "aborted" {
		t.Fatalf("results=%+v err=%v", results, err)
	}
}

func TestObjectInventoryPaginationAndTags(t *testing.T) {
	f := &managementFake{
		objectPages: []*awss3.ListObjectsV2Output{
			{
				Contents:              []types.Object{{Key: aws.String("a")}},
				IsTruncated:           aws.Bool(true),
				NextContinuationToken: aws.String("next"),
			},
			{Contents: []types.Object{{Key: aws.String("b")}}},
		},
		tags: map[string][]types.Tag{"b": {{Key: aws.String("strata-owner"), Value: aws.String("strata")}}},
	}
	m := &Admin{config: Config{Bucket: "logs"}, client: f}
	var keys []string
	if err := m.WalkObjects(context.Background(), "", func(key string) error {
		keys = append(keys, key)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || aws.ToString(f.objectInputs[1].ContinuationToken) != "next" {
		t.Fatal("object pages missing")
	}
	for _, key := range keys {
		managed, err := m.IsManaged(context.Background(), key)
		if err != nil || managed != (key == "b") {
			t.Fatalf("tag check: %s %v %v", key, managed, err)
		}
	}
}

func TestPaginationRejectsRepeatedMarkers(t *testing.T) {
	f := &managementFake{
		uploadPages: []*awss3.ListMultipartUploadsOutput{{IsTruncated: aws.Bool(true), NextKeyMarker: aws.String("same")}},
		objectPages: []*awss3.ListObjectsV2Output{{IsTruncated: aws.Bool(true), NextContinuationToken: aws.String("same")}},
	}
	m := &Admin{client: f}
	if _, err := m.Uploads(context.Background(), UploadFilter{}); err == nil {
		t.Fatal("multipart pagination loop")
	}
	if err := m.WalkObjects(context.Background(), "", func(string) error { return nil }); err == nil {
		t.Fatal("object pagination loop")
	}
}

func TestManagedObjectOwnership(t *testing.T) {
	fake := &managementFake{tags: map[string][]types.Tag{"key": {{Key: aws.String("strata-owner"), Value: aws.String("strata")}}}}
	admin := &Admin{config: Config{Bucket: "files"}, client: fake}
	managed, err := admin.IsManaged(context.Background(), "key")
	if err != nil || !managed {
		t.Fatalf("managed=%v err=%v", managed, err)
	}
	managed, err = admin.IsManaged(context.Background(), "untagged")
	if err != nil || managed {
		t.Fatalf("untagged managed=%v err=%v", managed, err)
	}
}
