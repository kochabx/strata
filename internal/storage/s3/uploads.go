package s3

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

type Upload struct {
	Key       string     `json:"key"`
	ID        string     `json:"uploadID"`
	Initiated *time.Time `json:"initiated"`
}

// UploadFilter selects a fixed cutoff so pagination cannot shift the age boundary.
type UploadFilter struct {
	Prefix string
	Before time.Time
}

func (m *Admin) Uploads(ctx context.Context, filter UploadFilter) ([]Upload, error) {
	input := &awss3.ListMultipartUploadsInput{
		Bucket: aws.String(m.config.Bucket),
		Prefix: aws.String(filter.Prefix),
	}
	uploads := make([]Upload, 0)
	var prevMarker [2]string
	for {
		page, err := m.client.ListMultipartUploads(ctx, input)
		if err != nil {
			return nil, fmt.Errorf("list multipart uploads: %w", err)
		}
		for _, u := range page.Uploads {
			if !strings.HasPrefix(aws.ToString(u.Key), filter.Prefix) {
				continue
			}
			if !filter.Before.IsZero() && (u.Initiated == nil || !u.Initiated.Before(filter.Before)) {
				continue
			}
			uploads = append(uploads, Upload{aws.ToString(u.Key), aws.ToString(u.UploadId), u.Initiated})
		}
		if !aws.ToBool(page.IsTruncated) {
			break
		}
		marker := [2]string{aws.ToString(page.NextKeyMarker), aws.ToString(page.NextUploadIdMarker)}
		if marker[0] == "" || marker == prevMarker {
			return nil, fmt.Errorf("multipart pagination did not advance")
		}
		prevMarker = marker
		input.KeyMarker = page.NextKeyMarker
		input.UploadIdMarker = page.NextUploadIdMarker
	}
	return uploads, nil
}

type AbortResult struct {
	Upload
	State string `json:"state"`
	Error string `json:"error,omitzero"`
}

const abortUploadWorkers = 8

func (m *Admin) AbortUploads(ctx context.Context, uploads []Upload, dryRun bool) ([]AbortResult, error) {
	for _, upload := range uploads {
		if upload.Key == "" || upload.ID == "" {
			return nil, fmt.Errorf("abort requires a non-empty object key and upload ID")
		}
	}
	results := make([]AbortResult, len(uploads))
	if dryRun || len(uploads) == 0 {
		for i, upload := range uploads {
			results[i] = AbortResult{Upload: upload, State: "would-abort"}
		}
		return results, nil
	}

	errs := make([]error, len(uploads))
	var next atomic.Int64
	workers := min(abortUploadWorkers, len(uploads))
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for {
				i := int(next.Add(1) - 1)
				if i >= len(uploads) || ctx.Err() != nil {
					return
				}
				upload := uploads[i]
				result := AbortResult{Upload: upload}
				_, err := m.client.AbortMultipartUpload(ctx, &awss3.AbortMultipartUploadInput{
					Bucket:   aws.String(m.config.Bucket),
					Key:      aws.String(upload.Key),
					UploadId: aws.String(upload.ID),
				})
				apiErr, isAPIError := errors.AsType[smithy.APIError](err)
				switch {
				case err == nil:
					result.State = "aborted"
				case isAPIError && apiErr.ErrorCode() == "NoSuchUpload":
					result.State = "already-gone"
				default:
					result.State = "failed"
					result.Error = err.Error()
					errs[i] = fmt.Errorf("abort %q: %w", upload.Key, err)
				}
				results[i] = result
			}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return results, err
	}
	return results, errors.Join(errs...)
}
