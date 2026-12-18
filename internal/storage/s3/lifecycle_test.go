package s3

import (
	"context"
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/kochabx/strata/internal/strata"
)

type fakeLifecycleClient struct {
	existing awss3.GetBucketLifecycleConfigurationOutput
	getErr   error
	putErr   error
	input    *awss3.PutBucketLifecycleConfigurationInput
}

func (f *fakeLifecycleClient) GetBucketLifecycleConfiguration(
	context.Context,
	*awss3.GetBucketLifecycleConfigurationInput,
	...func(*awss3.Options),
) (*awss3.GetBucketLifecycleConfigurationOutput, error) {
	return &f.existing, f.getErr
}

func (f *fakeLifecycleClient) PutBucketLifecycleConfiguration(
	_ context.Context,
	input *awss3.PutBucketLifecycleConfigurationInput,
	_ ...func(*awss3.Options),
) (*awss3.PutBucketLifecycleConfigurationOutput, error) {
	f.input = input
	return &awss3.PutBucketLifecycleConfigurationOutput{}, f.putErr
}

func TestLifecyclePreservesRulesAndUpdatesRetention(t *testing.T) {
	other := types.LifecycleRule{ID: aws.String("other"), Status: types.ExpirationStatusDisabled}
	f := &fakeLifecycleClient{
		existing: awss3.GetBucketLifecycleConfigurationOutput{
			Rules:                              []types.LifecycleRule{other, {ID: aws.String(lifecycleRuleID)}},
			TransitionDefaultMinimumObjectSize: types.TransitionDefaultMinimumObjectSizeVariesByStorageClass,
		},
	}
	if _, err := lifecycleAdmin(f, 90).Apply(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	rules := f.input.LifecycleConfiguration.Rules
	if len(rules) != 2 || aws.ToString(rules[0].ID) != "other" || rules[0].Status != other.Status {
		t.Fatalf("existing rule lost: %+v", rules)
	}
	rule := rules[1]
	if aws.ToInt32(rule.Expiration.Days) != 90 || rule.Status != types.ExpirationStatusEnabled || aws.ToString(rule.Filter.Tag.Key) != "strata-expire" || aws.ToString(rule.Filter.Tag.Value) != "true" {
		t.Fatalf("unexpected expiration rule: %+v", rule)
	}
	if f.input.TransitionDefaultMinimumObjectSize != f.existing.TransitionDefaultMinimumObjectSize {
		t.Fatal("transition behavior changed")
	}
	f.existing.Rules = rules
	f.input = nil
	if _, err := lifecycleAdmin(f, 90).Apply(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	if f.input != nil {
		t.Fatal("unchanged lifecycle should not be written")
	}
}

func TestLifecycleHandlesMissingConfigurationAndErrors(t *testing.T) {
	for _, code := range []string{"NoSuchLifecycleConfiguration", "AccessDenied", "NoSuchBucket"} {
		t.Run(code, func(t *testing.T) {
			f := &fakeLifecycleClient{getErr: &smithy.GenericAPIError{Code: code}}
			_, err := lifecycleAdmin(f, 30).Apply(context.Background(), false)
			if code == "NoSuchLifecycleConfiguration" {
				if err != nil || f.input == nil {
					t.Fatalf("missing configuration: %v", err)
				}
			} else if err == nil || f.input != nil {
				t.Fatal("read error must prevent lifecycle write")
			}
		})
	}
	cause := errors.New("write failed")
	f := &fakeLifecycleClient{putErr: cause}
	if _, err := lifecycleAdmin(f, 30).Apply(context.Background(), false); !errors.Is(err, cause) {
		t.Fatalf("lost write error: %v", err)
	}
}

func TestLifecycleTagsOnlyEnabledUploads(t *testing.T) {
	for _, days := range []int32{0, 90} {
		s := &Store{expirationDays: days}
		input := s.buildPutObjectInput("log", nil, strata.ObjectMetadata{})
		if days == 0 && aws.ToString(input.Tagging) != managedTag {
			t.Fatal("disabled lifecycle tagged upload")
		}
		if days > 0 && aws.ToString(input.Tagging) != managedTag+"&"+lifecycleTag {
			t.Fatal("enabled lifecycle did not tag upload")
		}
	}
}

func TestNewDoesNotManageBucketLifecycle(t *testing.T) {
	// Invalid credentials are intentional: object-store construction must not make
	// network calls or require bucket administration access, even with retention on.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := New(ctx, Config{
		Region:         "ap-southeast-1",
		Bucket:         "logs",
		AccessKey:      "test",
		SecretKey:      "test",
		ExpirationDays: 90,
	})
	if err != nil {
		t.Fatalf("object-store construction performed an operation: %v", err)
	}
}

func lifecycleAdmin(client *fakeLifecycleClient, days int32) *Admin {
	return &Admin{config: Config{Bucket: "logs", ExpirationDays: days}, client: &managementFake{fakeLifecycleClient: client}}
}
