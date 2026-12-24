package config

import (
	"fmt"
	"time"

	"github.com/kochabx/strata/internal/strata"
)

// Database configures the PostgreSQL connection pool.
type Database struct {
	Host               string        `json:"host" default:"localhost"`
	Port               int           `json:"port" default:"5432" validate:"min=1,max=65535"`
	User               string        `json:"user" default:"admin"`
	Password           string        `json:"password" validate:"required"`
	Name               string        `json:"name" default:"strata"`
	SSLMode            string        `json:"sslMode" default:"disable"`
	TimeZone           string        `json:"timezone" default:"Asia/Shanghai"`
	MaxConns           int32         `json:"maxConns" validate:"min=0"`
	MinConns           int32         `json:"minConns" validate:"min=0"`
	SlowQueryThreshold time.Duration `json:"slowQueryThreshold" validate:"min=0"`
}

func (d Database) validate() error {
	if d.MaxConns > 0 && d.MinConns > d.MaxConns {
		return fmt.Errorf("%w: database.minConns (%d) must not exceed database.maxConns (%d)", strata.ErrInvalidInput, d.MinConns, d.MaxConns)
	}
	return nil
}

// Storage configures object storage.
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
