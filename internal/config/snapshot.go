package config

import (
	"context"
	"fmt"
	"strings"
	"sync"

	gv "github.com/go-playground/validator/v10"
	kitconfig "github.com/kochabx/kit/config"
	"github.com/kochabx/kit/x/defaults"
	"github.com/kochabx/kit/x/validate"
	"github.com/kochabx/strata/internal/strata"
	"github.com/spf13/viper"
)

var configValidator = sync.OnceValues(func() (*validate.Validator, error) {
	return validate.New(validate.WithValidation("strata_mode", func(field gv.FieldLevel) bool {
		mode := strata.Mode(field.Field().String())
		return mode.HasOnline() || mode.HasArchive()
	}))
})

type snapshotKey struct{}

type configSnapshot struct {
	path string
	v    *viper.Viper
	mu   sync.Mutex
	base *Config
}

// WithSnapshot reads and decodes the file once for all loaders in one command.
// Validation remains scoped to each loader.
func WithSnapshot(ctx context.Context, path string) (context.Context, error) {
	v, err := readConfig(path)
	if err != nil {
		return nil, err
	}
	return context.WithValue(ctx, snapshotKey{}, &configSnapshot{path: path, v: v}), nil
}

func readConfig(configPath string) (*viper.Viper, error) {
	v := viper.NewWithOptions(
		viper.ExperimentalBindStruct(),
		viper.WithDecoderRegistry(configDecoders{DecoderRegistry: viper.NewCodecRegistry()}),
	)
	if configPath != "" {
		v.SetConfigFile(configPath)
	} else {
		v.SetConfigName("config")
		v.AddConfigPath(".")
		v.AddConfigPath("/etc/strata")
	}
	v.SetEnvPrefix("STRATA")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()
	if err := v.ReadInConfig(); err != nil {
		return nil, err
	}
	return v, nil
}

func loadConfig(ctx context.Context, configPath string, scope Scope) (*Config, error) {
	if snapshot, ok := ctx.Value(snapshotKey{}).(*configSnapshot); ok && snapshot.path == configPath {
		return snapshot.load(ctx, scope)
	}
	v, err := readConfig(configPath)
	if err != nil {
		return nil, err
	}
	snapshot := &configSnapshot{path: configPath, v: v}
	return snapshot.load(ctx, scope)
}

func (s *configSnapshot) load(ctx context.Context, scope Scope) (*Config, error) {
	s.mu.Lock()
	base := s.base
	if base == nil {
		candidate, err := defaults.New[Config]()
		if err != nil {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: apply defaults: %w", kitconfig.ErrDecode, err)
		}
		if err := s.v.Unmarshal(&candidate, configureMapstructure); err != nil {
			s.mu.Unlock()
			return nil, fmt.Errorf("%w: unmarshal: %w", kitconfig.ErrDecode, err)
		}
		for i := range candidate.Sources {
			if err := defaults.Apply(&candidate.Sources[i]); err != nil {
				s.mu.Unlock()
				return nil, fmt.Errorf("%w: apply source defaults: %w", kitconfig.ErrDecode, err)
			}
		}
		base = &candidate
		s.base = base
	}
	s.mu.Unlock()

	cfg := base.cloneForValidation()
	if err := cfg.ValidateFor(ctx, scope); err != nil {
		return nil, fmt.Errorf("%w: %w", kitconfig.ErrValidation, err)
	}
	return cfg, nil
}
