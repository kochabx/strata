package query

import (
	"context"
	"fmt"

	"github.com/kochabx/kit/log"
	"github.com/kochabx/strata/internal/strata"
)

// Service 列表服务，负责列出归档存储中的文件
type Service struct {
	repo ArchiveReader
}

// NewService 创建一个新的列表服务实例
func NewService(repo ArchiveReader) *Service {
	return &Service{
		repo: repo,
	}
}

// Ls 列出符合过滤条件的文件
func (s *Service) List(ctx context.Context, filter strata.Query) (strata.Page, error) {
	if err := filter.Validate(); err != nil {
		return strata.Page{}, err
	}

	log.Debug("Listing files with filter",
		"source", filter.SourceName,
		"group", filter.DisplayGroup,
		"name", filter.Name,
		"fingerprint", filter.Fingerprint,
		"contains", filter.Contains,
		"pattern", filter.Pattern,
		"limit", filter.Limit,
		"start", filter.TimeRange.Start,
		"end", filter.TimeRange.End,
	)

	files, err := s.repo.Query(ctx, filter.Filter, filter.PageRequest)
	if err != nil {
		return strata.Page{}, fmt.Errorf("query files: %w", err)
	}
	log.Debug("File query completed", "count", len(files.Files))

	return files, nil
}

// Versions lists committed versions of one logical file, newest first.
func (s *Service) Versions(
	ctx context.Context,
	machineID,
	source,
	name string,
	page strata.PageRequest,
) (strata.Page, error) {
	if source == "" || name == "" {
		return strata.Page{}, fmt.Errorf("%w: source and name are required", strata.ErrInvalidInput)
	}
	return s.List(ctx, strata.Query{MachineID: machineID, SourceName: source, Name: name, PageRequest: page})
}
