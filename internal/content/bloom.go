package content

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"

	"github.com/kochabx/strata/internal/strata"
)

const (
	// BloomBytes is the fixed size of each 4-gram Bloom filter (32,768 bits).
	// Checking all (len-3) overlapping 4-grams of a literal query yields
	// exponentially low false-positive rates even on OR-merged file filters.
	BloomBytes = 4096
	bloomBits  = BloomBytes * 8
	bloomMask  = bloomBits - 1
	bloomGram  = 4
)

// Bloom is a fixed-size 4-gram Bloom filter using 3 double-hashed bit probes.
type Bloom [BloomBytes]byte

// AddBytes indexes every 4-byte sliding window in data that does not contain '\n'.
func (b *Bloom) AddBytes(data []byte) {
	if b == nil || len(data) < bloomGram {
		return
	}
	for len(data) >= bloomGram {
		nl := bytes.IndexByte(data, '\n')
		line := data
		if nl >= 0 {
			line = data[:nl]
			data = data[nl+1:]
		} else {
			data = nil
		}
		if len(line) < bloomGram {
			continue
		}
		limit := len(line) - bloomGram
		for i := 0; i <= limit; i++ {
			b.addGram(binary.LittleEndian.Uint32(line[i:]))
		}
	}
}

// addGram sets 3 bit positions derived from a fast 32-bit mix of g.
func (b *Bloom) addGram(g uint32) {
	h1 := mix32(g)
	h2 := mix32(h1 ^ 0x9e3779b9)
	p0 := h1 & bloomMask
	p1 := (h1 + h2) & bloomMask
	p2 := (h1 + 2*h2) & bloomMask
	b[p0>>3] |= 1 << (p0 & 7)
	b[p1>>3] |= 1 << (p1 & 7)
	b[p2>>3] |= 1 << (p2 & 7)
}

// hasGram reports whether all 3 bit positions for g are set.
func (b *Bloom) hasGram(g uint32) bool {
	h1 := mix32(g)
	h2 := mix32(h1 ^ 0x9e3779b9)
	p0 := h1 & bloomMask
	p1 := (h1 + h2) & bloomMask
	p2 := (h1 + 2*h2) & bloomMask
	return b[p0>>3]&(1<<(p0&7)) != 0 &&
		b[p1>>3]&(1<<(p1&7)) != 0 &&
		b[p2>>3]&(1<<(p2&7)) != 0
}

func mix32(x uint32) uint32 {
	x ^= x >> 16
	x *= 0x7feb352d
	x ^= x >> 15
	x *= 0x846ca68b
	x ^= x >> 16
	return x
}

// Merge ORs other into b.
func (b *Bloom) Merge(other *Bloom) {
	if b == nil || other == nil {
		return
	}
	for i := 0; i < BloomBytes; i += 8 {
		v := binary.LittleEndian.Uint64(b[i:]) | binary.LittleEndian.Uint64(other[i:])
		binary.LittleEndian.PutUint64(b[i:], v)
	}
}

// MayContainLiteral returns false only when lit is guaranteed absent from the
// indexed content. For literals shorter than bloomGram bytes it returns true.
func (b *Bloom) MayContainLiteral(lit []byte) bool {
	if b == nil || len(lit) < bloomGram {
		return true
	}
	for i := 0; i+bloomGram <= len(lit); i++ {
		g := uint32(lit[i]) | uint32(lit[i+1])<<8 | uint32(lit[i+2])<<16 | uint32(lit[i+3])<<24
		if !b.hasGram(g) {
			return false
		}
	}
	return true
}

// BloomMayContainLiteral checks a raw serialized Bloom filter slice without copying.
// Returns true if raw is empty or malformed so callers fail open (never miss data).
func BloomMayContainLiteral(raw, lit []byte) bool {
	if len(raw) != BloomBytes || len(lit) < bloomGram {
		return true
	}
	for i := 0; i+bloomGram <= len(lit); i++ {
		g := uint32(lit[i]) | uint32(lit[i+1])<<8 | uint32(lit[i+2])<<16 | uint32(lit[i+3])<<24
		h1 := mix32(g)
		h2 := mix32(h1 ^ 0x9e3779b9)
		p0 := h1 & bloomMask
		p1 := (h1 + h2) & bloomMask
		p2 := (h1 + 2*h2) & bloomMask
		if raw[p0>>3]&(1<<(p0&7)) == 0 ||
			raw[p1>>3]&(1<<(p1&7)) == 0 ||
			raw[p2>>3]&(1<<(p2&7)) == 0 {
			return false
		}
	}
	return true
}

// BloomByteProbes compiles lit into grouped (byte offset, bit mask) probes for
// PostgreSQL-side 4-gram Bloom pruning. Returns nil when lit is shorter than
// bloomGram bytes.
func BloomByteProbes(lit []byte) []strata.BloomProbe {
	if len(lit) < bloomGram {
		return nil
	}
	masks := make(map[int]byte, (len(lit)-bloomGram+1)*3)
	for i := 0; i+bloomGram <= len(lit); i++ {
		g := uint32(lit[i]) | uint32(lit[i+1])<<8 | uint32(lit[i+2])<<16 | uint32(lit[i+3])<<24
		h1 := mix32(g)
		h2 := mix32(h1 ^ 0x9e3779b9)
		p0 := h1 & bloomMask
		p1 := (h1 + h2) & bloomMask
		p2 := (h1 + 2*h2) & bloomMask
		masks[int(p0>>3)] |= 1 << (p0 & 7)
		masks[int(p1>>3)] |= 1 << (p1 & 7)
		masks[int(p2>>3)] |= 1 << (p2 & 7)
	}
	probes := make([]strata.BloomProbe, 0, len(masks))
	for off, mask := range masks {
		probes = append(probes, strata.BloomProbe{Offset: off, Mask: mask})
	}
	slices.SortFunc(probes, func(a, b strata.BloomProbe) int {
		return a.Offset - b.Offset
	})
	return probes
}

// ParseBloom decodes a serialized BloomBytes slice.
func ParseBloom(raw []byte) (*Bloom, error) {
	if len(raw) != BloomBytes {
		return nil, errors.New("invalid bloom filter size")
	}
	var b Bloom
	copy(b[:], raw)
	return &b, nil
}
