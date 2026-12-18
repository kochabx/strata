package config

import (
	"context"
	"fmt"
	"strings"
	"sync"

	gv "github.com/go-playground/validator/v10"
	"github.com/go-viper/mapstructure/v2"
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
}

// WithSnapshot reads and checks the file once for all loaders in one command.
// Typed defaults and validation remain scoped to each loader.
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
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()
	if err := v.ReadInConfig(); err != nil {
		return nil, err
	}
	return v, nil
}

func loadConfig[T any](ctx context.Context, configPath string) (*T, error) {
	if snapshot, ok := ctx.Value(snapshotKey{}).(*configSnapshot); ok && snapshot.path == configPath {
		return snapshot.load[T](ctx)
	}
	v, err := readConfig(configPath)
	if err != nil {
		return nil, err
	}
	snapshot := &configSnapshot{path: configPath, v: v}
	return snapshot.load[T](ctx)
}

func (s *configSnapshot) load[T any](ctx context.Context) (*T, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Decode the already-read snapshot and apply command-specific validation.
	candidate, err := defaults.New[T]()
	if err != nil {
		return nil, fmt.Errorf("%w: apply defaults: %w", kitconfig.ErrDecode, err)
	}
	if err := s.v.Unmarshal(&candidate, func(c *mapstructure.DecoderConfig) {
		c.TagName = "json"
		c.Squash = true
		// Byte sizes such as "256MiB" from files and environment variables.
		c.DecodeHook = mapstructure.ComposeDecodeHookFunc(c.DecodeHook, mapstructure.TextUnmarshallerHookFunc(), compressionLevelHook)
	}); err != nil {
		return nil, fmt.Errorf("%w: unmarshal: %w", kitconfig.ErrDecode, err)
	}
	sources, validateSourceTags := sourcesForDefaults(&candidate)
	for i := range sources {
		if err := defaults.Apply(&sources[i]); err != nil {
			return nil, fmt.Errorf("%w: apply source defaults: %w", kitconfig.ErrDecode, err)
		}
	}
	validator, err := configValidator()
	if err != nil {
		return nil, err
	}
	if err := validator.Struct(ctx, &candidate); err != nil {
		return nil, fmt.Errorf("%w: tags: %w", kitconfig.ErrValidation, err)
	}
	if validateSourceTags {
		if err := validator.Var(ctx, sources, "dive"); err != nil {
			return nil, fmt.Errorf("%w: sources: %w", kitconfig.ErrValidation, err)
		}
	}
	if custom, ok := any(&candidate).(kitconfig.Validatable); ok {
		if err := custom.Validate(ctx); err != nil {
			return nil, fmt.Errorf("%w: custom: %w", kitconfig.ErrValidation, err)
		}
	}
	return &candidate, nil
}
