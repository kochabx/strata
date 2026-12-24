package config

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/kochabx/strata/internal/strata"
)

// ByteSize is a byte count that also accepts human-readable sizes in YAML,
// environment variables and defaults: 268435456, "256MiB", "1GiB", "512KB".
// Binary units (Ki, Mi, Gi, Ti with optional B) are powers of 1024; decimal
// units (KB, MB, GB, TB) are powers of 1000. Units are case-insensitive.
type ByteSize int64

const (
	kibibyte = 1 << 10
	mebibyte = 1 << 20
	gibibyte = 1 << 30
	tebibyte = 1 << 40
)

var byteUnits = map[string]int64{
	"": 1, "b": 1,
	"kb": 1e3, "mb": 1e6, "gb": 1e9, "tb": 1e12,
	"k": kibibyte, "ki": kibibyte, "kib": kibibyte,
	"m": mebibyte, "mi": mebibyte, "mib": mebibyte,
	"g": gibibyte, "gi": gibibyte, "gib": gibibyte,
	"t": tebibyte, "ti": tebibyte, "tib": tebibyte,
}

// ParseByteSize parses a non-negative integer with an optional unit.
func ParseByteSize(text string) (ByteSize, error) {
	trimmed := strings.TrimSpace(text)
	split := strings.IndexFunc(trimmed, func(r rune) bool { return (r < '0' || r > '9') && r != '_' })
	if split < 0 {
		split = len(trimmed)
	}
	number := strings.ReplaceAll(trimmed[:split], "_", "")
	unit := strings.ToLower(strings.TrimSpace(trimmed[split:]))
	multiplier, ok := byteUnits[unit]
	if number == "" || !ok {
		return 0, fmt.Errorf("%w: invalid byte size %q (use e.g. 1048576, 512KiB, 256MiB or 1GiB)", strata.ErrInvalidInput, text)
	}
	n, err := strconv.ParseInt(number, 10, 64)
	if err != nil || n > math.MaxInt64/multiplier {
		return 0, fmt.Errorf("%w: invalid byte size %q", strata.ErrInvalidInput, text)
	}
	return ByteSize(n * multiplier), nil
}

func (b *ByteSize) UnmarshalText(text []byte) error {
	parsed, err := ParseByteSize(string(text))
	if err != nil {
		return err
	}
	*b = parsed
	return nil
}

// String formats exact multiples with the largest binary unit.
func (b ByteSize) String() string {
	for _, unit := range []struct {
		name string
		size int64
	}{{"TiB", tebibyte}, {"GiB", gibibyte}, {"MiB", mebibyte}, {"KiB", kibibyte}} {
		if b != 0 && int64(b)%unit.size == 0 {
			return strconv.FormatInt(int64(b)/unit.size, 10) + unit.name
		}
	}
	return strconv.FormatInt(int64(b), 10)
}

// Int64 returns the byte count.
func (b ByteSize) Int64() int64 { return int64(b) }
