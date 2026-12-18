package restore

import (
	"context"
	"errors"

	"github.com/kochabx/strata/internal/strata"
)

type restoreMergeGroup struct {
	identity strata.FileIdentity
	output   *restoreOutput
}

type restoreMerger struct {
	ctx     context.Context
	session *restoreSession
	cfg     Config
	current *restoreMergeGroup
}

func (m *restoreMerger) consume(job *restoreDownload) error {
	var previous error
	identity := job.entry.FileIdentity()
	if m.current == nil || m.current.identity != identity {
		previous = m.flush(false)
		m.current = &restoreMergeGroup{identity: identity}
		output, err := newRestoreOutput(m.ctx, m.session.work, job.target, m.cfg.MinFreeBytes, m.cfg.DiskSpace, &m.session.budget)
		if err != nil {
			return errors.Join(previous, job.err, err)
		}
		m.current.output = output
	}
	output := m.current.output
	if job.err != nil {
		if output != nil {
			output.failed = true
		}
		return errors.Join(previous, job.err)
	}
	// A group whose output could not be opened stays failed until the next identity.
	if output == nil || output.failed {
		return previous
	}
	if err := output.copy(m.ctx, m.session.work, job, m.cfg.Decompress, true); err != nil {
		output.failed = true
		return errors.Join(previous, err)
	}
	return previous
}

func (m *restoreMerger) flush(incomplete bool) (result error) {
	group := m.current
	m.current = nil
	if group == nil || group.output == nil {
		return nil
	}
	output := group.output
	defer func() { result = errors.Join(result, output.discard(m.session.work)) }()
	if incomplete {
		output.failed = true
	}
	return m.session.commit(m.ctx, output, m.cfg.Existing)
}
