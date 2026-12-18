package config

import (
	"context"
)

// Database database configuration
type Database struct {
	Host     string `json:"host" default:"localhost"`
	Port     int    `json:"port" default:"5432" validate:"min=1,max=65535"`
	User     string `json:"user" default:"admin"`
	Password string `json:"password" validate:"required"`
	Name     string `json:"name" default:"strata"`
	SSLMode  string `json:"sslMode" default:"disable"`
	TimeZone string `json:"timezone" default:"Asia/Shanghai"`
	LogLevel string `json:"logLevel" default:"silent" validate:"oneof=silent error warn info"` // SQL log level
}

// Storage storage configuration
type Storage struct {
	S3 S3 `json:"s3"`
}

// S3 configures the single supported object-storage backend.
type S3 struct {
	Lifecycle       S3Lifecycle `json:"lifecycle"`
	Region          string      `json:"region" default:"us-east-1"`
	Bucket          string      `json:"bucket" validate:"required"`
	Endpoint        string      `json:"endpoint"`
	AccessKey       string      `json:"accessKey" validate:"required_with=SecretKey"`
	SecretKey       string      `json:"secretKey" validate:"required_with=AccessKey"`
	PathStyle       bool        `json:"pathStyle"`
	WaitAfterUpload bool        `json:"waitAfterUpload"`
	KMSKeyID        string      `json:"kmsKeyID"`
	StorageClass    string      `json:"storageClass" default:"STANDARD_IA" validate:"oneof=STANDARD STANDARD_IA ONEZONE_IA GLACIER_IR GLACIER DEEP_ARCHIVE INTELLIGENT_TIERING"`
}

// S3Lifecycle configures expiration for objects tagged by Strata.
type S3Lifecycle struct {
	ExpirationDays int32 `json:"expirationDays" validate:"min=0"`
}

type StorageSettings struct {
	Storage Storage `json:"storage"`
	Log     Log     `json:"log"`
}

func LoadStorage(ctx context.Context, path string) (*StorageSettings, error) {
	return loadConfig[StorageSettings](ctx, path)
}

type DatabaseStorageSettings struct {
	Storage  Storage  `json:"storage"`
	Database Database `json:"database"`
	Log      Log      `json:"log"`
}

func LoadDatabaseStorage(ctx context.Context, path string) (*DatabaseStorageSettings, error) {
	return loadConfig[DatabaseStorageSettings](ctx, path)
}

type DatabaseSettings struct {
	Database Database `json:"database"`
	Log      Log      `json:"log"`
}

func LoadDatabase(ctx context.Context, path string) (*DatabaseSettings, error) {
	return loadConfig[DatabaseSettings](ctx, path)
}

// ThawSettings shares restore selection defaults without requiring local output settings.
type ThawSettings struct {
	Storage  Storage  `json:"storage"`
	Database Database `json:"database"`
	Log      Log      `json:"log"`
	Restore  struct {
		Mode string `json:"mode" default:"latest" validate:"oneof=latest merge"`
	} `json:"restore"`
}

func LoadThaw(ctx context.Context, path string) (*ThawSettings, error) {
	return loadConfig[ThawSettings](ctx, path)
}
