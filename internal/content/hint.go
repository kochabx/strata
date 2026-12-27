package content

import (
	"bytes"
	"regexp/syntax"
	"slices"
	"strings"
	"unicode/utf8"
	"unsafe"
)

// maxHintLiterals bounds the alternatives a hint checks per line.
const maxHintLiterals = 32

type hintBuckets struct {
	lits [26][][]byte // lowercase 'a'..'z' dispatch for multi-literal hints
	mask [256]bool    // true if a byte can start any literal (both cases when fold)
}

// hint is a cheap necessary condition for a pattern to match: every match
// contains at least one of lits (compared ASCII case-insensitively when fold,
// with lits lowercased). A zero hint always passes.
type hint struct {
	lits    [][]byte
	fold    bool
	buckets *hintBuckets
}

// newHint derives the literals every match of pattern must contain.
func newHint(pattern string) hint {
	re, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return hint{}
	}
	lits, fold, ok := requiredLiterals(re.Simplify())
	if !ok {
		return hint{}
	}
	h := hint{fold: fold}
	for _, lit := range lits {
		if fold {
			for _, b := range []byte(lit) {
				if b >= utf8.RuneSelf {
					return hint{} // non-ASCII folding is left to the regex
				}
			}
			lit = strings.ToLower(lit)
		}
		h.lits = append(h.lits, []byte(lit))
	}
	if len(h.lits) > 1 {
		var b hintBuckets
		allAlpha := true
		for _, lit := range h.lits {
			if len(lit) == 0 {
				allAlpha = false
				break
			}
			c := lit[0]
			b.mask[c] = true
			if h.fold && 'a' <= c && c <= 'z' {
				b.mask[c-'a'+'A'] = true
				b.lits[c-'a'] = append(b.lits[c-'a'], lit)
			} else if !h.fold && 'a' <= c && c <= 'z' {
				b.lits[c-'a'] = append(b.lits[c-'a'], lit)
			} else {
				allAlpha = false
			}
		}
		if allAlpha {
			h.buckets = &b
		}
	}
	return h
}

// avoids reports whether no literal contains any of chars.
func (h *hint) avoids(chars string) bool {
	for _, lit := range h.lits {
		if bytes.ContainsAny(lit, chars) {
			return false
		}
	}
	return true
}

// may reports whether line can match. view caches the folded line across
// hints; callers reset it whenever line changes.
func (h *hint) may(line []byte, view *foldView) bool {
	if h.lits == nil {
		return true
	}
	if h.buckets != nil && h.fold {
		return h.mayFoldBuckets(line)
	}
	if !h.fold {
		for _, lit := range h.lits {
			if bytes.Contains(line, lit) {
				return true
			}
		}
		return false
	}
	if containsFoldSpecial(line) {
		return true
	}
	for _, lit := range h.lits {
		if containsASCIIFold(line, lit) {
			return true
		}
	}
	return false
}

func (h *hint) mayFoldBuckets(line []byte) bool {
	hb := h.buckets
	for i := 0; i < len(line); i++ {
		b := line[i]
		if !hb.mask[b] {
			if b >= utf8.RuneSelf && containsFoldSpecial(line[i:]) {
				return true
			}
			continue
		}
		lb := b
		if 'A' <= lb && lb <= 'Z' {
			lb += 'a' - 'A'
		}
		for _, lit := range hb.lits[lb-'a'] {
			if i+len(lit) > len(line) {
				continue
			}
			matched := true
			for k := 1; k < len(lit); k++ {
				c := line[i+k]
				if 'A' <= c && c <= 'Z' {
					c += 'a' - 'A'
				}
				if c != lit[k] {
					matched = false
					break
				}
			}
			if matched {
				return true
			}
		}
	}
	return false
}

func containsFoldSpecial(line []byte) bool {
	// Quick check: Kelvin sign (0xE2 0x84 0xAA) and long s (0xC5 0xBF) both start with >= 0x80.
	for _, b := range line {
		if b >= utf8.RuneSelf {
			return bytes.Contains(line, foldSpecials[0]) || bytes.Contains(line, foldSpecials[1])
		}
	}
	return false
}

// containsASCIIFold reports whether line contains lowerLit ASCII case-insensitively.
// lowerLit must already be lowercased ASCII.
func containsASCIIFold(line, lowerLit []byte) bool {
	n := len(lowerLit)
	if n == 0 {
		return true
	}
	if n > len(line) {
		return false
	}
	c0 := lowerLit[0]
	u0 := c0
	if 'a' <= c0 && c0 <= 'z' {
		u0 = c0 - ('a' - 'A')
	}
	limit := len(line) - n + 1
	i := 0
	for i < limit {
		if u0 == c0 {
			j := bytes.IndexByte(line[i:limit], c0)
			if j < 0 {
				return false
			}
			i += j
		} else {
			jl := bytes.IndexByte(line[i:limit], c0)
			ju := bytes.IndexByte(line[i:limit], u0)
			if jl < 0 && ju < 0 {
				return false
			}
			switch {
			case jl < 0:
				i += ju
			case ju < 0:
				i += jl
			case jl < ju:
				i += jl
			default:
				i += ju
			}
		}
		matched := true
		for k := 1; k < n; k++ {
			b := line[i+k]
			if 'A' <= b && b <= 'Z' {
				b += 'a' - 'A'
			}
			if b != lowerLit[k] {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
		i++
	}
	return false
}

// requiredLiterals returns literals one of which every match of re contains.
func requiredLiterals(re *syntax.Regexp) ([]string, bool, bool) {
	switch re.Op {
	case syntax.OpLiteral:
		return []string{string(re.Rune)}, re.Flags&syntax.FoldCase != 0, len(re.Rune) > 0
	case syntax.OpCapture, syntax.OpPlus:
		return requiredLiterals(re.Sub[0])
	case syntax.OpRepeat:
		if re.Min >= 1 {
			return requiredLiterals(re.Sub[0])
		}
	case syntax.OpConcat:
		// First check for a tight optional-separator span like `api[_-]?key`,
		// which yields far more selective literals ("api_key","api-key","apikey")
		// than picking just "api".
		var best []string
		bestFold, bestLen := false, 0
		for i, sub := range re.Sub {
			lits, fold, ok := requiredLiterals(sub)
			if !ok {
				continue
			}
			shortest := shortestLen(lits)
			if shortest > bestLen {
				best, bestFold, bestLen = lits, fold, shortest
			}
			if i+2 < len(re.Sub) {
				if exp, eFold, eOK := expandOptionalLiteral(sub, re.Sub[i+1], re.Sub[i+2]); eOK {
					if eLen := shortestLen(exp); eLen > bestLen {
						best, bestFold, bestLen = exp, eFold, eLen
					}
				}
			}
		}
		return best, bestFold, best != nil
	case syntax.OpAlternate:
		var all []string
		anyFold := false
		for _, sub := range re.Sub {
			lits, fold, ok := requiredLiterals(sub)
			if !ok {
				return nil, false, false
			}
			for _, lit := range lits {
				if !slices.Contains(all, lit) {
					if len(all) >= maxHintLiterals {
						return nil, false, false
					}
					all = append(all, lit)
				}
			}
			anyFold = anyFold || fold
		}
		// Mixed case sensitivity folds everything: a superset is still safe.
		return all, anyFold, len(all) > 0
	}
	return nil, false, false
}

// shortestLen returns the length of the shortest string in lits.
func shortestLen(lits []string) int {
	n := len(lits[0])
	for _, lit := range lits[1:] {
		n = min(n, len(lit))
	}
	return n
}

// expandOptionalLiteral expands `lit1 + opt? + lit2` when opt is a single
// literal rune or a small character class (e.g. `api[_-]?key` -> `apikey`,
// `api_key`, `api-key`).
func expandOptionalLiteral(a, mid, b *syntax.Regexp) ([]string, bool, bool) {
	if a.Op != syntax.OpLiteral || len(a.Rune) == 0 || b.Op != syntax.OpLiteral || len(b.Rune) == 0 {
		return nil, false, false
	}
	if mid.Op != syntax.OpQuest || len(mid.Sub) != 1 {
		return nil, false, false
	}
	var middles []string
	middles = append(middles, "")
	m := mid.Sub[0]
	switch m.Op {
	case syntax.OpLiteral:
		middles = append(middles, string(m.Rune))
	case syntax.OpCharClass:
		count := 0
		for i := 0; i+1 < len(m.Rune); i += 2 {
			count += int(m.Rune[i+1]-m.Rune[i]) + 1
			if count > 4 {
				return nil, false, false
			}
			for r := m.Rune[i]; r <= m.Rune[i+1]; r++ {
				middles = append(middles, string(r))
			}
		}
	default:
		return nil, false, false
	}
	prefix, suffix := string(a.Rune), string(b.Rune)
	out := make([]string, 0, len(middles))
	for _, sep := range middles {
		out = append(out, prefix+sep+suffix)
	}
	fold := a.Flags&syntax.FoldCase != 0 || b.Flags&syntax.FoldCase != 0 || m.Flags&syntax.FoldCase != 0
	return out, fold, true
}

// foldView lazily lowercases one line (ASCII only) for case-insensitive
// hints. ASCII folding is exact for RE2: the only non-ASCII runes that
// case-fold to ASCII letters are the Kelvin sign and long s, and a line
// holding one is always passed on to the regex.
type foldView struct {
	lower   []byte
	special bool
	ready   bool
}

var foldSpecials = [][]byte{[]byte("\u212a"), []byte("\u017f")}

// reset forgets the folded line but keeps its buffer.
func (v *foldView) reset() { v.ready = false }

func (v *foldView) of(line []byte) *foldView {
	if !v.ready {
		v.lower = append(v.lower[:0], line...)
		hasHigh := false
		for i, b := range v.lower {
			if 'A' <= b && b <= 'Z' {
				v.lower[i] = b + 'a' - 'A'
			} else if b >= utf8.RuneSelf {
				hasHigh = true
			}
		}
		v.special = hasHigh && (bytes.Contains(line, foldSpecials[0]) || bytes.Contains(line, foldSpecials[1]))
		v.ready = true
	}
	return v
}

// bytesOf views s as bytes without copying; the result must not be modified.
func bytesOf(s string) []byte { return unsafe.Slice(unsafe.StringData(s), len(s)) }
