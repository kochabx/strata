package strata

import "errors"

var (
	ErrObjectArchived = errors.New("object requires thaw; run strata storage thaw with the same filters and mode, then retry pull when ready")
	ErrNotFound       = errors.New("resource not found")
	ErrAlreadyExists  = errors.New("resource already exists")
	ErrFileLocked     = errors.New("file is locked")
	ErrFileChanged    = errors.New("file changed during archival")
	ErrInvalidInput   = errors.New("invalid input")
	ErrForbidden      = errors.New("forbidden")
	ErrArchiveBusy    = errors.New("archive lease is held by another worker")
	// ErrIncompleteFileList reports that file discovery returned a partial list.
	ErrIncompleteFileList = errors.New("online file list incomplete")
)
