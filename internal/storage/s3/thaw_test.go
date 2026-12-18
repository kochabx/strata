package s3

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/kochabx/strata/internal/strata"
)

type fakeThawClient struct {
	head                *awss3.HeadObjectOutput
	headErr, restoreErr error
	request             *awss3.RestoreObjectInput
}

func (f *fakeThawClient) HeadObject(
	context.Context,
	*awss3.HeadObjectInput,
	...func(*awss3.Options),
) (*awss3.HeadObjectOutput, error) {
	return f.head, f.headErr
}

func (f *fakeThawClient) RestoreObject(
	_ context.Context,
	in *awss3.RestoreObjectInput,
	_ ...func(*awss3.Options),
) (*awss3.RestoreObjectOutput, error) {
	f.request = in
	return &awss3.RestoreObjectOutput{}, f.restoreErr
}

func TestReadThawStatus(t *testing.T) {
	now := time.Date(2026, 10, 21, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		head    awss3.HeadObjectOutput
		want    strata.ThawState
		wantErr bool
	}{
		{"standard", awss3.HeadObjectOutput{}, strata.ThawAvailable, false},
		{
			"instant",
			awss3.HeadObjectOutput{StorageClass: types.StorageClassGlacierIr},
			strata.ThawAvailable,
			false,
		},
		{
			"cold",
			awss3.HeadObjectOutput{StorageClass: types.StorageClassDeepArchive},
			strata.ThawArchived,
			false,
		},
		{
			"pending",
			awss3.HeadObjectOutput{
				StorageClass: types.StorageClassGlacier,
				Restore:      aws.String(`ongoing-request="true"`),
			},
			strata.ThawInProgress,
			false,
		},
		{
			"ready",
			awss3.HeadObjectOutput{
				StorageClass: types.StorageClassGlacier,
				Restore:      aws.String(`ongoing-request="false", expiry-date="Thu, 22 Oct 2026 00:00:00 GMT"`),
			},
			strata.ThawRestored,
			false,
		},
		{
			"expired",
			awss3.HeadObjectOutput{
				StorageClass: types.StorageClassGlacier,
				Restore:      aws.String(`ongoing-request="false", expiry-date="Tue, 20 Oct 2026 00:00:00 GMT"`),
			},
			strata.ThawArchived,
			false,
		},
		{
			"invalid",
			awss3.HeadObjectOutput{
				StorageClass: types.StorageClassGlacier,
				Restore:      aws.String(`ongoing-request="false", expiry-date="bad"`),
			},
			strata.ThawArchived,
			true,
		},
		{
			"missing-expiry",
			awss3.HeadObjectOutput{
				StorageClass: types.StorageClassGlacier,
				Restore:      aws.String(`ongoing-request="false"`),
			},
			strata.ThawArchived,
			true,
		},
		{
			"intelligent",
			awss3.HeadObjectOutput{
				StorageClass:  types.StorageClassIntelligentTiering,
				ArchiveStatus: types.ArchiveStatusArchiveAccess,
			},
			strata.ThawArchived,
			false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := readThawStatus(&tc.head, now)
			if (err != nil) != tc.wantErr || got.State != tc.want {
				t.Fatalf("status=%+v err=%v", got, err)
			}
		})
	}
}

func TestRequestThaw(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		head                 awss3.HeadObjectOutput
		options              strata.ThawOptions
		restoreErr           error
		want                 strata.ThawState
		wantRequest, wantErr bool
	}{
		{
			"submit",
			awss3.HeadObjectOutput{StorageClass: types.StorageClassGlacier},
			strata.ThawOptions{Days: 3, Tier: "Bulk"},
			nil,
			strata.ThawInProgress,
			true,
			false,
		},
		{
			"available",
			awss3.HeadObjectOutput{},
			strata.ThawOptions{Days: 3, Tier: "Standard"},
			nil,
			strata.ThawAvailable,
			false,
			false,
		},
		{
			"in-progress",
			awss3.HeadObjectOutput{
				StorageClass: types.StorageClassGlacier,
				Restore:      aws.String(`ongoing-request="true"`),
			},
			strata.ThawOptions{Days: 3, Tier: "Standard"},
			nil,
			strata.ThawInProgress,
			false,
			false,
		},
		{
			"deep-expedited",
			awss3.HeadObjectOutput{StorageClass: types.StorageClassDeepArchive},
			strata.ThawOptions{Days: 3, Tier: "Expedited"},
			nil,
			strata.ThawArchived,
			false,
			true,
		},
		{
			"bad-days",
			awss3.HeadObjectOutput{},
			strata.ThawOptions{Days: 0, Tier: "Standard"},
			nil,
			"",
			false,
			true,
		},
		{
			"race",
			awss3.HeadObjectOutput{StorageClass: types.StorageClassGlacier},
			strata.ThawOptions{Days: 3, Tier: "Standard"},
			&smithy.GenericAPIError{Code: "RestoreAlreadyInProgress"},
			strata.ThawInProgress,
			true,
			false,
		},
		{
			"permission",
			awss3.HeadObjectOutput{StorageClass: types.StorageClassGlacier},
			strata.ThawOptions{Days: 3, Tier: "Standard"},
			errors.New("access denied"),
			strata.ThawArchived,
			true,
			true,
		},
		{
			"intelligent",
			awss3.HeadObjectOutput{
				StorageClass:  types.StorageClassIntelligentTiering,
				ArchiveStatus: types.ArchiveStatusArchiveAccess,
			},
			strata.ThawOptions{Days: 3, Tier: "Standard"},
			nil,
			strata.ThawInProgress,
			true,
			false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeThawClient{head: &tc.head, restoreErr: tc.restoreErr}
			got, err := requestThaw(context.Background(), fake, "bucket", "key", tc.options)
			if (err != nil) != tc.wantErr || got.State != tc.want || (fake.request != nil) != tc.wantRequest {
				t.Fatalf("status=%+v request=%+v err=%v", got, fake.request, err)
			}
			if fake.request != nil {
				if aws.ToString(fake.request.Bucket) != "bucket" || aws.ToString(fake.request.Key) != "key" {
					t.Fatal("wrong target")
				}
				days := fake.request.RestoreRequest.Days
				if tc.head.StorageClass == types.StorageClassIntelligentTiering {
					if days != nil {
						t.Fatal("Intelligent-Tiering must omit Days")
					}
				} else if aws.ToInt32(days) != tc.options.Days {
					t.Fatal("wrong days")
				}
			}
		})
	}
}

func TestColdStorageGetProvidesThawHint(t *testing.T) {
	client := awss3.NewFromConfig(aws.Config{
		Region:      "test-region",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		HTTPClient: &http.Client{
			Transport: thawRoundTripper(func(r *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusForbidden,
					Header:     http.Header{"Content-Type": []string{"application/xml"}},
					Body:       io.NopCloser(strings.NewReader("<Error><Code>InvalidObjectState</Code><Message>Object is archived</Message></Error>")),
					Request:    r,
				}, nil
			}),
		},
	})
	store := &Store{client: client, bucket: "bucket"}
	if err := store.Get(context.Background(), "cold", io.Discard); !errors.Is(err, strata.ErrObjectArchived) || !strings.Contains(err.Error(), "strata storage thaw") {
		t.Fatalf("missing thaw hint: %v", err)
	}
}

func TestRestoredCopyIsNotRequestedAgain(t *testing.T) {
	expiry := time.Now().Add(24 * time.Hour).UTC().Format(time.RFC1123)
	fake := &fakeThawClient{
		head: &awss3.HeadObjectOutput{
			StorageClass: types.StorageClassGlacier,
			Restore:      aws.String(`ongoing-request="false", expiry-date="` + expiry + `"`),
		},
	}
	status, err := requestThaw(context.Background(), fake, "bucket", "key", strata.ThawOptions{Days: 3, Tier: "Standard"})
	if err != nil || status.State != strata.ThawRestored || fake.request != nil {
		t.Fatalf("status=%+v err=%v", status, err)
	}
}

type thawRoundTripper func(*http.Request) (*http.Response, error)

func (f thawRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
