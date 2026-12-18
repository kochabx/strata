package s3

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/kochabx/strata/internal/strata"
)

func (s *Store) Inspect(ctx context.Context, key string) (strata.ObjectObservation, error) {
	out, err := s.client.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	observation := strata.ObjectObservation{CheckedAt: time.Now().UTC()}
	if err != nil {
		_, notFound := errors.AsType[*types.NotFound](err)
		response, isHTTPError := errors.AsType[*smithyhttp.ResponseError](err)
		if notFound || (isHTTPError && response.HTTPStatusCode() == 404) {
			observation.Availability = strata.ObjectMissing
			return observation, nil
		}
		return observation, fmt.Errorf("inspect object %q: %w", key, err)
	}
	observation.Availability = strata.ObjectAvailable
	if match := restoreExpiry.FindStringSubmatch(aws.ToString(out.Expiration)); len(match) == 2 {
		expiry, err := time.Parse(time.RFC1123, match[1])
		if err != nil {
			return observation, fmt.Errorf("invalid lifecycle expiry for %q: %w", key, err)
		}
		observation.ExpiresAt = &expiry
	}
	return observation, nil
}
