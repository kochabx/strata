package strata

import "errors"

var (
	ErrObjectArchived    = errors.New("object is archived in cold storage and requires thaw")
	ErrNotFound          = errors.New("resource not found")
	ErrAlreadyExists     = errors.New("resource already exists")
	ErrFileLocked        = errors.New("file is locked")
	ErrFileChanged       = errors.New("file changed during archival")
	ErrOnlineFileChanged = errors.New("online file changed since the search started; restart the search for this file")
	ErrInvalidInput      = errors.New("invalid input")
	ErrForbidden         = errors.New("forbidden")
	ErrArchiveBusy       = errors.New("archive lease is held by another worker")
	// ErrIncompleteFileList reports that file discovery returned a partial list.
	ErrIncompleteFileList = errors.New("online file list incomplete")
)
