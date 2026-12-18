package s3

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/kochabx/strata/internal/strata"
)

func TestInspectOnlyClassifiesConfirmedMissingObjects(t *testing.T) {
	for _, code := range []int{200, 403, 404} {
		client := awss3.NewFromConfig(aws.Config{
			Region:      "us-east-1",
			Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
			HTTPClient: &http.Client{
				Transport: thawRoundTripper(func(request *http.Request) (*http.Response, error) {
					if request.Method != "HEAD" {
						t.Fatal("inspection downloaded payload")
					}
					return &http.Response{
						StatusCode: code,
						Header:     http.Header{},
						Body:       io.NopCloser(strings.NewReader("")),
						Request:    request,
					}, nil
				}),
			},
		})
		store := &Store{client: client, bucket: "bucket"}
		observation, err := store.Inspect(context.Background(), "object")
		if code == 403 {
			if err == nil || observation.Availability == strata.ObjectMissing {
				t.Fatal("permission failure classified as missing")
			}
			continue
		}
		want := strata.ObjectAvailable
		if code == 404 {
			want = strata.ObjectMissing
		}
		if err != nil || observation.Availability != want || observation.CheckedAt.IsZero() {
			t.Fatalf("code=%d observation=%+v err=%v", code, observation, err)
		}
	}
}
