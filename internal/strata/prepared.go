package strata

import "io"

// SourceHandle owns the open source and its lock. Unchanged checks its snapshot.
type SourceHandle interface {
	io.ReadSeekCloser
	Unchanged() (bool, error)
}

type PreparedArchive struct {
	CompressionLevel *int
	OriginalFile     *SourceFile
	Entry            File
	ObjectKey        string
	Compressed       bool
	Delete           bool
	UploadStats      UploadStats
	Source           SourceHandle
}

type UploadStats struct {
	ReadBytes   int64
	UploadBytes int64
}

func (p *PreparedArchive) Close() error {
	if p.Source != nil {
		return p.Source.Close()
	}
	return nil
}
