package s3

import (
	"context"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/kochabx/strata/internal/strata"
)

func (s *Store) Inspect(ctx context.Context, key string) (strata.ObjectObservation, error) {
	out, err := s.client.HeadObject(ctx, headObjectInput(s.bucket, key))
	observation := strata.ObjectObservation{CheckedAt: time.Now().UTC()}
	if err != nil {
		if isNotFoundError(err) {
			observation.Availability = strata.ObjectMissing
			return observation, nil
		}
		return observation, fmt.Errorf("inspect object %q: %w", key, err)
	}
	observation.Availability = strata.ObjectAvailable
	expiry, ok, err := parseExpiryHeader(aws.ToString(out.Expiration))
	if err != nil {
		return observation, fmt.Errorf("invalid lifecycle expiry for %q: %w", key, err)
	}
	if ok {
		observation.ExpiresAt = &expiry
	}
	return observation, nil
}
