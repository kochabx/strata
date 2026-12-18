package app

import (
	"context"

	kitdb "github.com/kochabx/kit/x/store/gorm"
	"github.com/kochabx/strata/internal/config"
	"github.com/kochabx/strata/internal/storage/postgres"
	"github.com/kochabx/strata/internal/storage/s3"
)

type archiveBackend struct {
	db         *kitdb.Client
	repository *postgres.Repository
	store      *s3.Store
}

func openArchiveBackend(ctx context.Context, db config.Database, storage config.Storage) (archiveBackend, func(), error) {
	client, cleanup, err := provideDatabase(db)
	if err != nil {
		return archiveBackend{}, nil, err
	}
	store, err := provideS3Storage(ctx, storage.S3)
	if err != nil {
		cleanup()
		return archiveBackend{}, nil, err
	}
	return archiveBackend{db: client, repository: postgres.NewRepository(client.DB()), store: store}, cleanup, nil
}
