package config

import (
	"fmt"
	"maps"
	"reflect"
	"strconv"

	"github.com/go-viper/mapstructure/v2"
	"github.com/kochabx/strata/internal/strata"
	"github.com/spf13/viper"
)

// Use Viper's codecs and file discovery. The adapter only adds parsed-value
// expansion for capture templates and strict decoding of the complete schema.
type configDecoders struct{ viper.DecoderRegistry }

func (r configDecoders) Decoder(format string) (viper.Decoder, error) {
	decoder, err := r.DecoderRegistry.Decoder(format)
	if err != nil {
		return nil, err
	}
	return configDecoder{Decoder: decoder}, nil
}

type configDecoder struct{ viper.Decoder }

func (d configDecoder) Decode(data []byte, values map[string]any) error {
	if err := d.Decoder.Decode(data, values); err != nil {
		return err
	}
	expanded := expandConfigValues(values, "").(map[string]any)
	// Decode the raw map so unknown null/empty keys are checked before Viper
	// omits them from AllSettings. Business validation stays scope-specific.
	var schema Config
	decoder, err := mapstructure.NewDecoder(newDecoderConfig(&schema, true))
	if err != nil {
		return err
	}
	if err := decoder.Decode(expanded); err != nil {
		return err
	}
	clear(values)
	maps.Copy(values, expanded)
	return nil
}

func newDecoderConfig(result any, errorUnused bool) *mapstructure.DecoderConfig {
	return &mapstructure.DecoderConfig{
		Result:           result,
		TagName:          "json",
		Squash:           true,
		ErrorUnused:      errorUnused,
		WeaklyTypedInput: true,
		DecodeHook: mapstructure.ComposeDecodeHookFunc(
			mapstructure.StringToTimeDurationHookFunc(),
			mapstructure.StringToWeakSliceHookFunc(","),
			mapstructure.TextUnmarshallerHookFunc(),
			compressionLevelHook,
		),
	}
}

func configureMapstructure(c *mapstructure.DecoderConfig) {
	base := newDecoderConfig(c.Result, false)
	c.TagName = base.TagName
	c.Squash = base.Squash
	c.DecodeHook = mapstructure.ComposeDecodeHookFunc(c.DecodeHook, mapstructure.TextUnmarshallerHookFunc(), compressionLevelHook)
}

// Reject weak conversions such as true becoming compression level 1.
func compressionLevelHook(from, to reflect.Type, value any) (any, error) {
	if from == nil || to != reflect.TypeFor[CompressionLevel]() || from == to {
		return value, nil
	}
	switch from.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64, reflect.String:
		level, err := strconv.Atoi(fmt.Sprint(value))
		if err == nil && level >= 0 && level <= strata.MaxCompressionLevel {
			return CompressionLevel(level), nil
		}
	}
	return nil, fmt.Errorf("invalid zstd level: compression must be an integer from 0 to %d", strata.MaxCompressionLevel)
}
