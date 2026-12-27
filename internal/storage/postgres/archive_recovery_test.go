package postgres

import (
	"context"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"uuid"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/kochabx/strata/internal/ingest"
	"github.com/kochabx/strata/internal/restore"
	"github.com/kochabx/strata/internal/storage/fs"
	objects "github.com/kochabx/strata/internal/storage/s3"
	"github.com/kochabx/strata/internal/strata"
)

type deniedReclaim struct{ ingest.FileProcessor }

func (deniedReclaim) RemoveSource(context.Context, *strata.PreparedArchive) strata.ReclaimResult {
	return strata.ReclaimResult{
		Outcome: strata.ReclaimFailed,
		Reason:  strata.ReclaimRemoveFailed,
		Err:     os.ErrPermission,
	}
}

func TestArchiveReclaimRecoveryAcrossServiceRestart(t *testing.T) {
	repo := testRepository(t)
	ctx := context.Background()
	store, _, _ := newArchiveTestStore(t)
	root := t.TempDir()
	path := filepath.Join(root, "data.bin")
	if err := os.WriteFile(path, []byte{0, 1, 255}, 0600); err != nil {
		t.Fatal(err)
	}
	machine, err := fs.MachineID()
	if err != nil {
		t.Fatal(err)
	}
	locker := fs.NewFileLocker()
	processor := fs.NewProcessor(locker)
	cfg := ingest.Config{
		Sources: []strata.SourceConfig{
			{
				Name:       "global",
				Path:       root,
				StoreGroup: "mapped/data.bin",
				Policy:     strata.SourcePolicy{Compressed: false, DeleteSource: true},
			},
		},
	}
	first, err := ingest.NewService(
		cfg,
		repo,
		store,
		fs.NewScanner(fs.ScannerConfig{}, locker),
		deniedReclaim{processor},
		ingest.NewPusher(store, nil, nil),
		ingest.WithAudit(repo, machine),
	)
	if err != nil {
		t.Fatal(err)
	}
	summary, err := first.Run(ctx, &ingest.Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), SourceName: "global"})
	first.Close()
	if err != nil {
		t.Fatal(err)
	}
	records, err := repo.ListReclaim(ctx, machine, false, 10)
	if err != nil || len(records) != 1 || records[0].Outcome != strata.ReclaimFailed {
		t.Fatalf("records=%+v err=%v", records, err)
	}
	key := records[0].ObjectKey
	if _, err := repo.pool.Exec(ctx, "UPDATE reclaim_records SET next_attempt_at = clock_timestamp() - interval '1 minute' WHERE id = $1", records[0].ID); err != nil {
		t.Fatal(err)
	}
	second, err := ingest.NewService(
		cfg,
		NewRepository(repo.pool),
		store,
		fs.NewScanner(fs.ScannerConfig{}, locker),
		processor,
		ingest.NewPusher(store, nil, nil),
		ingest.WithAudit(repo, machine),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	status, err := second.Status(ctx, summary.ID)
	if err != nil || status.Status != strata.JobComplete {
		t.Fatalf("persisted job=%+v err=%v", status, err)
	}
	result, err := second.RetryReclaim(ctx, records[0].ID)
	if err != nil || result.Outcome != strata.ReclaimDeleted {
		t.Fatalf("retry=%+v err=%v", result, err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("source retained: %v", err)
	}
	exists, err := store.Exists(ctx, key)
	if err != nil || !exists {
		t.Fatalf("committed object missing: %v", err)
	}
}

func newArchiveTestStore(t *testing.T) (*objects.Store, *awss3.Client, string) {
	t.Helper()
	endpoint := os.Getenv("STRATA_TEST_S3_ENDPOINT")
	if endpoint == "" {
		if os.Getenv("STRATA_REQUIRE_INTEGRATION") == "1" {
			t.Fatal("both integration services are required")
		}
		t.Skip("set STRATA_TEST_S3_ENDPOINT and STRATA_TEST_POSTGRES_DSN for end-to-end recovery tests")
	}
	ctx := context.Background()
	bucket := "strata-recovery-" + uuid.NewV7().String()
	client := awss3.NewFromConfig(aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
	}, func(o *awss3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
	if _, err := client.CreateBucket(ctx, &awss3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		listed, err := client.ListObjectsV2(ctx, &awss3.ListObjectsV2Input{Bucket: aws.String(bucket)})
		if err == nil {
			for _, object := range listed.Contents {
				_, _ = client.DeleteObject(ctx, &awss3.DeleteObjectInput{Bucket: aws.String(bucket), Key: object.Key})
			}
		}

		_, _ = client.DeleteBucket(ctx, &awss3.DeleteBucketInput{Bucket: aws.String(bucket)})
	})
	store, err := objects.New(ctx, objects.Config{
		Region:       "us-east-1",
		Bucket:       bucket,
		Endpoint:     endpoint,
		AccessKey:    "test",
		SecretKey:    "test",
		PathStyle:    true,
		StorageClass: "STANDARD",
	})
	if err != nil {
		t.Fatal(err)
	}

	return store, client, bucket
}

func TestStoreGroupControlsQueryRestoreAndMerge(t *testing.T) {
	repo := testRepository(t)
	store, client, bucket := newArchiveTestStore(t)
	ctx := context.Background()
	root := t.TempDir()
	for _, item := range []struct{ pod, body string }{{"pod-a", "first\n"}, {"pod-b", "second\n"}} {
		dir := filepath.Join(root, item.pod)
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "app.log"), []byte(item.body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	locker := fs.NewFileLocker()
	cfg := ingest.Config{
		Sources: []strata.SourceConfig{
			{
				Name:         "logs",
				Path:         root,
				StoreMatch:   "^" + regexp.QuoteMeta(filepath.ToSlash(root)) + `/pod-[^/]+/(.*)$`,
				StoreGroup:   "merged/${1}",
				DisplayMatch: `^([^/]+)/`,
				DisplayGroup: "$1",
				Policy:       strata.SourcePolicy{Compressed: true, Include: []string{`^pod-[^/]+/app\.log$`}},
			},
		},
	}
	service, err := ingest.NewService(cfg, repo, store, fs.NewScanner(fs.ScannerConfig{}, locker), fs.NewProcessor(locker), ingest.NewPusher(store, nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	if _, err := service.Run(ctx, &ingest.Command{Trigger: strata.TriggerManual, Policy: strata.ManualPolicy(), SourceName: "logs"}); err != nil {
		t.Fatal(err)
	}
	criteria := strata.Filter{SourceName: "logs", Name: "merged/app.log"}
	page, err := repo.Query(ctx, criteria, strata.PageRequest{})
	if err != nil || len(page.Files) != 2 {
		t.Fatalf("mapped query=%+v err=%v", page, err)
	}
	for _, entry := range page.Files {
		if entry.Name != "merged/app.log" {
			t.Fatalf("archive name=%s", entry.Name)
		}
		want, err := strata.BuildObjectName("logs", entry.Name, entry.Fingerprint, true)
		if err != nil || entry.Object.Key != want {
			t.Fatalf("object key=%s want=%s err=%v", entry.Object.Key, want, err)
		}
		head, err := client.HeadObject(ctx, &awss3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(entry.Object.Key)})
		if err != nil || head.Metadata["name"] != entry.Name {
			t.Fatalf("object metadata=%+v err=%v", head, err)
		}
	}
	original, err := repo.Query(ctx, strata.Filter{SourceName: "logs", Name: "pod-a/app.log"}, strata.PageRequest{})
	if err != nil || len(original.Files) != 0 {
		t.Fatalf("original name remained queryable: %+v err=%v", original, err)
	}
	for _, mode := range []restore.Mode{restore.ModeLatest, restore.ModeMerge} {
		t.Run(string(mode), func(t *testing.T) {
			out := t.TempDir()
			restorer, err := restore.NewService(restore.Config{Output: out, Mode: mode, Decompress: true}, repo, store)
			if err != nil {
				t.Fatal(err)
			}
			defer restorer.Close()
			if err := restorer.Restore(ctx, &restore.Command{Criteria: criteria}); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(filepath.Join(out, "logs", "merged", "app.log"))
			want := "second\n"
			if mode == restore.ModeMerge {
				want = "first\nsecond\n"
			}
			if err != nil || string(got) != want {
				t.Fatalf("restored=%q want=%q err=%v", got, want, err)
			}
		})
	}
}
