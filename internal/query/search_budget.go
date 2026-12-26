package query

import "time"

// pageBudget tracks remaining matches, optional byte budget, and soft deadline
// for one search call.
type pageBudget struct {
	compact      bool
	summaryOnly  bool
	stamp        func(cursor) string
	matches      int
	bytesLeft    int
	byteBudgeted bool
	softDeadline time.Time
	scannedFiles int
	matchedFiles int
	scannedBytes int64
	totalMatches int
	onProgress   func(scannedFiles, matches int)
}

func (b *pageBudget) expired() bool {
	return !b.softDeadline.IsZero() && !time.Now().Before(b.softDeadline)
}

func (b *pageBudget) exhausted() bool {
	if b.summaryOnly {
		return (b.byteBudgeted && b.bytesLeft <= 0) || b.expired()
	}
	return b.matches <= 0 || (b.byteBudgeted && b.bytesLeft <= 0) || b.expired()
}

const approxFileHeaderBytes = 160

func (b *pageBudget) parallelism(maximum int) int {
	if b.expired() {
		return 1
	}
	if b.summaryOnly {
		return maximum
	}
	parallel := min(maximum, b.matches)
	if b.byteBudgeted {
		parallel = min(parallel, max(1, b.bytesLeft/approxFileHeaderBytes))
	}
	return parallel
}

func approxFileBytes(f SearchedFile) int {
	n := approxFileHeaderBytes
	for _, m := range f.Matches {
		n += 80 + len(m.Text) + len(m.Fields)*48
		for _, c := range m.Before {
			n += 16 + len(c.Text)
		}
		for _, c := range m.After {
			n += 16 + len(c.Text)
		}
	}
	return n
}

func (b *pageBudget) append(result *SearchResult, file SearchedFile, at cursor) {
	count := len(file.Matches)
	if file.Summary != nil {
		count = file.Summary.Count
	}
	if !b.summaryOnly {
		b.matches -= count
	}
	b.totalMatches += count
	if count > 0 {
		b.matchedFiles++
	}
	if !b.compact || count > 0 || file.Error != "" {
		if !b.compact || count > 0 {
			file.Resume = b.stamp(at)
		}
		if b.byteBudgeted {
			b.bytesLeft -= approxFileBytes(file) + len(file.Error)
		}
		result.Files = append(result.Files, file)
	}
	if b.onProgress != nil {
		b.onProgress(b.scannedFiles, b.totalMatches)
	}
}
