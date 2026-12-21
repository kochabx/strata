package s3

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
)

const (
	lifecycleRuleID = "strata-expiration"
	managedTagKey   = "strata-owner"
	managedTagValue = "strata"
	managedTag      = managedTagKey + "=" + managedTagValue
	lifecycleTag    = "strata-expire=true"
)

type lifecycleClient interface {
	GetBucketLifecycleConfiguration(context.Context, *awss3.GetBucketLifecycleConfigurationInput, ...func(*awss3.Options)) (*awss3.GetBucketLifecycleConfigurationOutput, error)
	PutBucketLifecycleConfiguration(context.Context, *awss3.PutBucketLifecycleConfigurationInput, ...func(*awss3.Options)) (*awss3.PutBucketLifecycleConfigurationOutput, error)
}

type LifecyclePlan struct {
	Bucket            string                `json:"bucket"`
	Action            string                `json:"action"`
	Before            []types.LifecycleRule `json:"before,omitzero"`
	After             []types.LifecycleRule `json:"after,omitzero"`
	transitionMinimum types.TransitionDefaultMinimumObjectSize
}

func (p *LifecyclePlan) Changed() bool { return p.Action == "create" || p.Action == "update" }

func readLifecycle(
	ctx context.Context,
	client lifecycleClient,
	bucket string,
) (*awss3.GetBucketLifecycleConfigurationOutput, error) {
	input := &awss3.GetBucketLifecycleConfigurationInput{Bucket: aws.String(bucket)}
	existing, err := client.GetBucketLifecycleConfiguration(ctx, input)
	if err != nil {
		apiErr, ok := errors.AsType[smithy.APIError](err)
		if !ok || apiErr.ErrorCode() != "NoSuchLifecycleConfiguration" {
			return nil, fmt.Errorf("get bucket lifecycle %q: %w", bucket, err)
		}
		existing = &awss3.GetBucketLifecycleConfigurationOutput{}
	}
	return existing, nil
}

func planLifecycle(bucket string, days int32, existing *awss3.GetBucketLifecycleConfigurationOutput) *LifecyclePlan {
	plan := &LifecyclePlan{
		Bucket:            bucket,
		Action:            "unmanaged",
		Before:            existing.Rules,
		transitionMinimum: existing.TransitionDefaultMinimumObjectSize,
	}
	if days == 0 {
		return plan
	}
	rule := types.LifecycleRule{
		ID:     aws.String(lifecycleRuleID),
		Status: types.ExpirationStatusEnabled,
		Filter: &types.LifecycleRuleFilter{Tag: &types.Tag{
			Key:   aws.String("strata-expire"),
			Value: aws.String("true"),
		}},
		Expiration: &types.LifecycleExpiration{Days: aws.Int32(days)},
	}
	plan.Action = "create"
	rules := make([]types.LifecycleRule, 0, len(existing.Rules)+1)
	for _, current := range existing.Rules {
		if aws.ToString(current.ID) == lifecycleRuleID {
			if lifecycleRuleMatches(current, rule) {
				plan.Action = "unchanged"
				plan.After = existing.Rules
				return plan
			}
			plan.Action = "update"
			continue
		}
		rules = append(rules, current)
	}
	plan.After = append(rules, rule)
	return plan
}

func lifecycleRuleMatches(a, b types.LifecycleRule) bool {
	if aws.ToString(a.ID) != aws.ToString(b.ID) || a.Status != b.Status {
		return false
	}
	if len(a.Transitions) > 0 || len(a.NoncurrentVersionTransitions) > 0 ||
		a.AbortIncompleteMultipartUpload != nil || a.NoncurrentVersionExpiration != nil {
		return false
	}
	if a.Expiration == nil || b.Expiration == nil ||
		aws.ToInt32(a.Expiration.Days) != aws.ToInt32(b.Expiration.Days) ||
		a.Expiration.Date != nil || aws.ToBool(a.Expiration.ExpiredObjectDeleteMarker) {
		return false
	}
	if a.Filter == nil || b.Filter == nil || a.Filter.Tag == nil || b.Filter.Tag == nil {
		return false
	}
	if aws.ToString(a.Filter.Prefix) != "" || a.Filter.And != nil ||
		a.Filter.ObjectSizeGreaterThan != nil || a.Filter.ObjectSizeLessThan != nil {
		return false
	}
	return aws.ToString(a.Filter.Tag.Key) == aws.ToString(b.Filter.Tag.Key) &&
		aws.ToString(a.Filter.Tag.Value) == aws.ToString(b.Filter.Tag.Value)
}

func writeLifecycle(ctx context.Context, client lifecycleClient, plan *LifecyclePlan) error {
	_, err := client.PutBucketLifecycleConfiguration(ctx, &awss3.PutBucketLifecycleConfigurationInput{
		Bucket:                             aws.String(plan.Bucket),
		LifecycleConfiguration:             &types.BucketLifecycleConfiguration{Rules: plan.After},
		TransitionDefaultMinimumObjectSize: plan.transitionMinimum,
	})
	if err != nil {
		return fmt.Errorf("put bucket lifecycle %q: %w", plan.Bucket, err)
	}
	return nil
}
