package strata

import (
	"context"
	"io"
	"sync"
)

type FileStream struct {
	Files <-chan *LockedFile
	wait  func() error
}

func NewFileStream(files <-chan *LockedFile, wait func() error) FileStream {
	if wait == nil {
		wait = func() error { return nil }
	}
	var once sync.Once
	var result error
	return FileStream{
		Files: files,
		wait: func() error {
			once.Do(func() { result = wait() })
			return result
		},
	}
}

func (s FileStream) Wait() error {
	if s.wait == nil {
		return nil
	}
	return s.wait()
}

type LockedFile struct {
	File    *SourceFile
	release func()
	once    sync.Once
}

// NewUnlockedFile leaves lock acquisition to the processor.
func NewUnlockedFile(file *SourceFile) *LockedFile {
	return &LockedFile{File: file}
}

// ReleaseFunc is nil when the producer has not acquired a lock.
func (f *LockedFile) ReleaseFunc() func() {
	if f.release == nil {
		return nil
	}
	return f.Release
}

func NewLockedFile(file *SourceFile, release func()) *LockedFile {
	return &LockedFile{File: file, release: release}
}

func (f *LockedFile) Release() {
	if f == nil || f.release == nil {
		return
	}
	f.once.Do(func() {
		f.release()
	})
}

// ContextReader stops a stream as soon as ctx is canceled.
func ContextReader(ctx context.Context, r io.Reader) io.Reader { return ctxReader{ctx, r} }

type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}
