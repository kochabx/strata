package content

import (
	"bytes"
	"regexp/syntax"
	"strings"
	"unicode/utf8"
	"unsafe"
)

// maxHintLiterals bounds the alternatives a hint checks per line.
const maxHintLiterals = 16

// hint is a cheap necessary condition for a pattern to match: every match
// contains at least one of lits (compared ASCII case-insensitively when fold,
// with lits lowercased). A zero hint always passes.
type hint struct {
	lits [][]byte
	fold bool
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
	return h
}

// avoids reports whether no literal contains any of chars.
func (h hint) avoids(chars string) bool {
	for _, lit := range h.lits {
		if bytes.ContainsAny(lit, chars) {
			return false
		}
	}
	return true
}

// may reports whether line can match. view caches the folded line across
// hints; callers reset it whenever line changes.
func (h hint) may(line []byte, view *foldView) bool {
	if h.lits == nil {
		return true
	}
	s := line
	if h.fold {
		if view.of(line).special {
			return true
		}
		s = view.lower
	}
	for _, lit := range h.lits {
		if bytes.Contains(s, lit) {
			return true
		}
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
		// Any element's requirement holds for the whole match; keep the most
		// selective one (longest shortest literal).
		var best []string
		bestFold, bestLen := false, 0
		for _, sub := range re.Sub {
			lits, fold, ok := requiredLiterals(sub)
			if !ok {
				continue
			}
			shortest := len(lits[0])
			for _, lit := range lits[1:] {
				shortest = min(shortest, len(lit))
			}
			if shortest > bestLen {
				best, bestFold, bestLen = lits, fold, shortest
			}
		}
		return best, bestFold, best != nil
	case syntax.OpAlternate:
		var all []string
		anyFold := false
		for _, sub := range re.Sub {
			lits, fold, ok := requiredLiterals(sub)
			if !ok || len(all)+len(lits) > maxHintLiterals {
				return nil, false, false
			}
			all, anyFold = append(all, lits...), anyFold || fold
		}
		// Mixed case sensitivity folds everything: a superset is still safe.
		return all, anyFold, len(all) > 0
	}
	return nil, false, false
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
