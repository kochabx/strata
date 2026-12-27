package ingest

import (
	"context"
	"fmt"
	"io"
	"sync/atomic"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/content"
	"github.com/kochabx/strata/internal/storage/fs"
	"github.com/kochabx/strata/internal/strata"
)

type ObjectUploader interface {
	Put(context.Context, string, io.Reader, strata.ObjectMetadata) error
}

type Pusher struct {
	storage       ObjectUploader
	readLimiter   *fs.ByteLimiter
	uploadLimiter *fs.ByteLimiter
}

func NewPusher(storage ObjectUploader, readLimiter, uploadLimiter *fs.ByteLimiter) *Pusher {
	return &Pusher{storage: storage, readLimiter: readLimiter, uploadLimiter: uploadLimiter}
}

func (pusher *Pusher) Push(
	ctx context.Context,
	procFile *strata.PreparedArchive,
) (object strata.ArchivedObject, retErr error) {
	src, err := fs.PreparedSource(procFile)
	if err != nil {
		return object, err
	}
	procFile.UploadStats = strata.UploadStats{}
	var reader io.ReadCloser
	size := procFile.OriginalFile.Metadata.Size
	sourceCounter := &countingReadCloser{
		ReadCloser: io.NopCloser(fs.NewRateLimitedReader(ctx, strata.ContextReader(ctx, src), pusher.readLimiter)),
	}
	var uploadCounter *countingReadCloser
	defer func() {
		procFile.UploadStats.ReadBytes = sourceCounter.Count()
		if uploadCounter != nil {
			procFile.UploadStats.UploadBytes = uploadCounter.Count()
		}
	}()
	srcReader := sourceCounter

	if procFile.Compressed {
		level := strata.DefaultCompressionLevel
		if procFile.CompressionLevel != nil {
			level = *procFile.CompressionLevel
		}
		zstdReader, err := fs.NewSeekableStream(ctx, srcReader, level, content.DefaultFrameSize)
		if err != nil {
			return object, err
		}
		reader = zstdReader
		size = -1
	} else {
		reader = io.NopCloser(srcReader)
	}
	defer reader.Close()

	log.Debug("Uploading file to object storage",
		"file", procFile.OriginalFile.SourcePath,
		"object_key", procFile.ObjectKey,
		"compressed", procFile.Compressed,
		"source_size", procFile.OriginalFile.Metadata.Size,
	)

	object = strata.ArchivedObject{
		Key:        procFile.ObjectKey,
		Size:       size,
		Compressed: procFile.Compressed,
	}

	metadata := strata.ObjectMetadata{
		SourceName: procFile.OriginalFile.SourceName,
		Name:       procFile.Entry.Name,
		Compressed: procFile.Compressed,
		Size:       object.Size,
	}

	uploadCounter = &countingReadCloser{ReadCloser: io.NopCloser(fs.NewRateLimitedReader(ctx, reader, pusher.uploadLimiter))}
	if err := pusher.storage.Put(ctx, procFile.ObjectKey, uploadCounter, metadata); err != nil {
		return object, err
	}
	unchanged, err := src.Unchanged()
	if err != nil {
		return object, fmt.Errorf("verify source file: %w", err)
	}
	if !unchanged {
		return object, strata.ErrFileChanged
	}

	if procFile.Compressed {
		object.Size = uploadCounter.Count()
		if bf, ok := reader.(interface{ FileBloom() []byte }); ok {
			object.Bloom = bf.FileBloom()
		}
	}
	log.Debug("File uploaded to object storage",
		"file", procFile.OriginalFile.SourcePath,
		"object_key", procFile.ObjectKey,
		"object_size", object.Size,
	)
	return object, nil
}

type countingReadCloser struct {
	io.ReadCloser
	count atomic.Int64
}

func (r *countingReadCloser) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if n > 0 {
		r.count.Add(int64(n))
	}
	return n, err
}

func (r *countingReadCloser) Count() int64 {
	return r.count.Load()
}
