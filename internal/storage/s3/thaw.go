package s3

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/kochabx/strata/internal/strata"
)

type thawClient interface {
	HeadObject(context.Context, *awss3.HeadObjectInput, ...func(*awss3.Options)) (*awss3.HeadObjectOutput, error)
	RestoreObject(context.Context, *awss3.RestoreObjectInput, ...func(*awss3.Options)) (*awss3.RestoreObjectOutput, error)
}

var restoreExpiry = regexp.MustCompile(`expiry-date="([^"]+)"`)

func parseExpiryHeader(header string) (time.Time, bool, error) {
	match := restoreExpiry.FindStringSubmatch(header)
	if len(match) != 2 {
		return time.Time{}, false, nil
	}
	for _, layout := range []string{time.RFC1123, time.RFC1123Z} {
		if expiry, err := time.Parse(layout, match[1]); err == nil {
			return expiry, true, nil
		}
	}
	return time.Time{}, false, fmt.Errorf("unrecognized expiry timestamp %q", match[1])
}

func readThawStatus(out *awss3.HeadObjectOutput, now time.Time) (strata.ThawStatus, error) {
	status := strata.ThawStatus{StorageClass: string(out.StorageClass), State: strata.ThawAvailable}
	if status.StorageClass == "" {
		status.StorageClass = "STANDARD"
	}
	cold := out.StorageClass == types.StorageClassGlacier ||
		out.StorageClass == types.StorageClassDeepArchive ||
		out.ArchiveStatus != ""
	if !cold {
		return status, nil
	}
	status.State = strata.ThawArchived
	header := aws.ToString(out.Restore)
	if strings.Contains(header, `ongoing-request="true"`) {
		status.State = strata.ThawInProgress
	} else if strings.Contains(header, `ongoing-request="false"`) {
		expiry, ok, err := parseExpiryHeader(header)
		if err != nil {
			return status, fmt.Errorf("invalid restore expiry: %w", err)
		}
		if ok {
			status.ExpiresAt = expiry.UTC().Format(time.RFC3339)
			if !expiry.After(now) {
				return status, nil
			}
		} else if out.StorageClass != types.StorageClassIntelligentTiering {
			return status, fmt.Errorf("restore response has no expiry date")
		}
		status.State = strata.ThawRestored
	}
	return status, nil
}

func inspectThaw(
	ctx context.Context,
	client thawClient,
	bucket,
	key string,
) (strata.ThawStatus, *awss3.HeadObjectOutput, error) {
	out, err := client.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		if isNotFoundError(err) {
			return strata.ThawStatus{}, nil, fmt.Errorf("%w: object %q", strata.ErrNotFound, key)
		}
		return strata.ThawStatus{}, nil, fmt.Errorf("head object %q: %w", key, err)
	}
	status, err := readThawStatus(out, time.Now())
	return status, out, err
}

func (s *Store) ThawStatus(ctx context.Context, key string) (strata.ThawStatus, error) {
	status, _, err := inspectThaw(ctx, s.client, s.bucket, key)
	return status, err
}

func requestThaw(
	ctx context.Context,
	client thawClient,
	bucket,
	key string,
	options strata.ThawOptions,
) (strata.ThawStatus, error) {
	if err := options.Validate(); err != nil {
		return strata.ThawStatus{}, err
	}
	status, head, err := inspectThaw(ctx, client, bucket, key)
	if err != nil || status.State != strata.ThawArchived {
		return status, err
	}
	deepArchive := head.StorageClass == types.StorageClassDeepArchive || head.ArchiveStatus == types.ArchiveStatusDeepArchiveAccess
	if options.Tier == "Expedited" && deepArchive {
		return status, fmt.Errorf("%w: Deep Archive does not support Expedited retrieval", strata.ErrInvalidInput)
	}
	request := &types.RestoreRequest{GlacierJobParameters: &types.GlacierJobParameters{Tier: types.Tier(options.Tier)}}
	if head.StorageClass != types.StorageClassIntelligentTiering {
		request.Days = aws.Int32(options.Days)
	}
	_, err = client.RestoreObject(ctx, &awss3.RestoreObjectInput{
		Bucket:         aws.String(bucket),
		Key:            aws.String(key),
		RestoreRequest: request,
	})
	if err != nil {
		api, ok := errors.AsType[smithy.APIError](err)
		if !ok || api.ErrorCode() != "RestoreAlreadyInProgress" {
			return status, fmt.Errorf("thaw object %q: %w", key, err)
		}
	}
	status.State = strata.ThawInProgress
	status.ExpiresAt = ""
	return status, nil
}

func (s *Store) Thaw(ctx context.Context, key string, options strata.ThawOptions) (strata.ThawStatus, error) {
	return requestThaw(ctx, s.client, s.bucket, key, options)
}
