package s3

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
)

// WalkObjects reads the complete current-object inventory, page by page. Historical
// untagged archives remain visible; callers can fetch tags for unreferenced keys.
func (m *Admin) WalkObjects(ctx context.Context, prefix string, visit func(string) error) error {
	input := &awss3.ListObjectsV2Input{
		Bucket: aws.String(m.config.Bucket),
		Prefix: aws.String(prefix),
	}
	prevToken := ""
	for {
		page, err := m.client.ListObjectsV2(ctx, input)
		if err != nil {
			return fmt.Errorf("list objects: %w", err)
		}
		for _, object := range page.Contents {
			if err := ctx.Err(); err != nil {
				return err
			}
			key := aws.ToString(object.Key)
			if err := visit(key); err != nil {
				return err
			}
		}
		if !aws.ToBool(page.IsTruncated) {
			return nil
		}
		token := aws.ToString(page.NextContinuationToken)
		if token == "" || token == prevToken {
			return fmt.Errorf("object pagination did not advance")
		}
		prevToken = token
		input.ContinuationToken = page.NextContinuationToken
	}
}

func (m *Admin) IsManaged(ctx context.Context, key string) (bool, error) {
	tags, err := m.client.GetObjectTagging(ctx, &awss3.GetObjectTaggingInput{
		Bucket: aws.String(m.config.Bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isNotFoundError(err) {
			return false, nil
		}
		return false, fmt.Errorf("get tags %q: %w", key, err)
	}
	for _, tag := range tags.TagSet {
		if aws.ToString(tag.Key) == managedTagKey && aws.ToString(tag.Value) == managedTagValue {
			return true, nil
		}
	}
	return false, nil
}
