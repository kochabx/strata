package content

import (
	"bytes"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/kochabx/strata/internal/strata"
)

// maskFill replaces the hidden middle of a partially kept value. Its length is
// fixed so the mask does not reveal how long the value is.
const maskFill = "****"

// RedactRule is a serializable redaction rule; servers send them to agents.
type RedactRule = strata.RedactRule

// BuiltinRules are enabled by name through query.redact.builtins.
var BuiltinRules = map[string]RedactRule{
	strata.RedactBearer:     {Name: strata.RedactBearer, Pattern: `(?i)(bearer\s+)[A-Za-z0-9._~+/=-]{8,}`, Replacement: "${1}[REDACTED]"},
	strata.RedactKVSecret:   {Name: strata.RedactKVSecret, Pattern: `(?i)((?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|secret[_-]?key)["']?\s*[=:]\s*["']?)[^\s"',;&]+`, Replacement: "${1}[REDACTED]"},
	strata.RedactAWSKey:     {Name: strata.RedactAWSKey, Pattern: `\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`, Replacement: "[REDACTED]"},
	strata.RedactPrivateKey: {Name: strata.RedactPrivateKey, Pattern: `-----BEGIN [A-Z ]*PRIVATE KEY-----.*`, Replacement: "[REDACTED PRIVATE KEY]"},
}

type compiledRule struct {
	RedactRule
	re    *regexp.Regexp
	hint  hint // skips the regex on lines that cannot match
	value int  // index of the (?P<value>...) group, or 0 for the whole match
	// screens: hint alone tells whether the rule can fire on a raw line
	// (it has literals and none holds a mask character).
	screens bool
}

func (r compiledRule) keeps() bool { return r.KeepPrefix > 0 || r.KeepSuffix > 0 }

// Redactor applies RE2 rules (linear time, no ReDoS). A nil Redactor is a no-op.
type Redactor struct {
	rules       []compiledRule
	sourceBound bool
}

// NewRedactor compiles builtins by name and custom rules.
func NewRedactor(builtins []string, rules []RedactRule) (*Redactor, error) {
	all := make([]RedactRule, 0, len(builtins)+len(rules))
	for _, name := range builtins {
		rule, ok := BuiltinRules[name]
		if !ok {
			return nil, fmt.Errorf("unknown redact builtin %q", name)
		}
		all = append(all, rule)
	}
	all = append(all, rules...)
	if len(all) == 0 {
		return nil, nil
	}
	r := &Redactor{}
	for _, rule := range all {
		re, err := regexp.Compile(rule.Pattern)
		if err != nil {
			return nil, fmt.Errorf("redact rule %q: %w", rule.Name, err)
		}
		if rule.KeepPrefix < 0 || rule.KeepSuffix < 0 {
			return nil, fmt.Errorf("redact rule %q: keepPrefix and keepSuffix must not be negative", rule.Name)
		}
		compiled := compiledRule{RedactRule: rule, re: re, hint: newHint(rule.Pattern)}
		compiled.screens = compiled.hint.lits != nil && compiled.hint.avoids(maskChars)
		if compiled.keeps() {
			if rule.Replacement != "" {
				return nil, fmt.Errorf("redact rule %q: replacement cannot be combined with keepPrefix/keepSuffix", rule.Name)
			}
			compiled.value = max(re.SubexpIndex("value"), 0)
		} else if compiled.Replacement == "" {
			compiled.Replacement = "[REDACTED]"
		}
		r.rules = append(r.rules, compiled)
	}
	return r, nil
}

// ForSource returns a Redactor pre-bound to rules applying to source (or nil if none).
func (r *Redactor) ForSource(source string) *Redactor {
	if r == nil {
		return nil
	}
	var bound []compiledRule
	for _, rule := range r.rules {
		if rule.applies(source) {
			bound = append(bound, rule)
		}
	}
	if len(bound) == 0 {
		return nil
	}
	return &Redactor{rules: bound, sourceBound: true}
}

// Rules returns the effective rules for shipping to agents.
func (r *Redactor) Rules() []RedactRule {
	if r == nil {
		return nil
	}
	out := make([]RedactRule, len(r.rules))
	for i, rule := range r.rules {
		out[i] = rule.RedactRule
	}
	return out
}

func (r compiledRule) applies(source string) bool {
	return len(r.Sources) == 0 || slices.Contains(r.Sources, source)
}

func (r *Redactor) hasRewrite(source string) bool {
	if r == nil {
		return false
	}
	for _, rule := range r.rules {
		if rule.applies(source) {
			return true
		}
	}
	return false
}

// Output masks text with all rules, so a returned line is always fully redacted.
func (r *Redactor) Output(source, text string) string {
	if r == nil {
		return text
	}
	var view foldView
	return r.apply(source, r.apply(source, text, false, &view), true, &view)
}

// views returns the text a search matches and the fully masked line shown
// for it.
func (r *Redactor) views(source, text string, literal bool, view *foldView) (match, out string) {
	if r == nil {
		return text, text
	}
	match = r.apply(source, text, false, view)
	out = r.apply(source, match, true, view)
	if literal {
		return match, out
	}
	return out, out
}

const maskChars = "*?"

// anyCanCreate reports whether any replacement rule in r (for source) could
// synthesize one of the literals in qHint. Computed once per file scan.
func (r *Redactor) anyCanCreate(source string, qHint hint) bool {
	if r == nil {
		return false
	}
	for _, rule := range r.rules {
		if (!r.sourceBound && !rule.applies(source)) || rule.keeps() {
			continue
		}
		if rule.canCreate(qHint) {
			return true
		}
	}
	return false
}

// mayRewrite reports whether masking raw could create any literal required by
// qHint: whether any replacement rule whose output can overlap qHint might fire.
func (r *Redactor) mayRewrite(source string, raw []byte, qHint hint, view *foldView) bool {
	if r == nil {
		return false
	}
	for _, rule := range r.rules {
		if (!r.sourceBound && !rule.applies(source)) || rule.keeps() || !rule.canCreate(qHint) {
			continue
		}
		if !rule.screens || rule.hint.may(raw, view) {
			return true
		}
	}
	return false
}

// canCreate reports whether inserting rule.Replacement could ever synthesize
// one of the literals in h that was absent from the raw line.
func (r compiledRule) canCreate(h hint) bool {
	if h.lits == nil {
		return true
	}
	// Strip leading/trailing capture group references like "${1}[REDACTED]" or "$1[REDACTED]".
	rep := r.Replacement
	for len(rep) > 0 && rep[0] == '$' {
		i := 1
		if i < len(rep) && rep[i] == '{' {
			end := strings.IndexByte(rep[i:], '}')
			if end < 0 {
				return true
			}
			i += end + 1
		} else {
			for i < len(rep) && (('0' <= rep[i] && rep[i] <= '9') || ('a' <= rep[i] && rep[i] <= 'z') || ('A' <= rep[i] && rep[i] <= 'Z') || rep[i] == '_') {
				i++
			}
		}
		rep = rep[i:]
	}
	// If any capture reference remains inside the literal barrier, be conservative.
	if rep == "" || strings.ContainsRune(rep, '$') {
		return true
	}
	if h.fold {
		rep = strings.ToLower(rep)
	}
	first, last := rep[0], rep[len(rep)-1]
	repBytes := []byte(rep)
	for _, lit := range h.lits {
		if bytes.IndexByte(lit, first) >= 0 || bytes.IndexByte(lit, last) >= 0 || bytes.Contains(repBytes, lit) {
			return true
		}
	}
	return false
}

func (r *Redactor) apply(source, text string, searchable bool, view *foldView) string {
	if r == nil {
		return text
	}
	view.reset()
	for _, rule := range r.rules {
		if rule.Searchable != searchable || (!r.sourceBound && !rule.applies(source)) {
			continue
		}
		if !rule.hint.may(bytesOf(text), view) {
			continue
		}
		var updated string
		if rule.keeps() {
			updated = rule.mask(text)
		} else {
			updated = rule.re.ReplaceAllString(text, rule.Replacement)
		}
		if updated != text {
			text = updated
			view.reset()
		}
	}
	return text
}

// mask keeps KeepPrefix and KeepSuffix runes of each match (or of its value
// group) and replaces the middle with maskFill.
func (r compiledRule) mask(text string) string {
	matches := r.re.FindAllStringSubmatchIndex(text, -1)
	if len(matches) == 0 {
		return text
	}
	var b strings.Builder
	last := 0
	for _, m := range matches {
		start, end := m[2*r.value], m[2*r.value+1]
		if start < 0 {
			continue // optional value group did not participate
		}
		b.WriteString(text[last:start])
		b.WriteString(keepEnds(text[start:end], r.KeepPrefix, r.KeepSuffix))
		last = end
	}
	b.WriteString(text[last:])
	return b.String()
}

// keepEnds returns prefix runes + maskFill + suffix runes; values too short to
// keep anything hidden are masked entirely.
func keepEnds(value string, prefix, suffix int) string {
	runes := []rune(value)
	if len(runes) <= prefix+suffix {
		return maskFill
	}
	return string(runes[:prefix]) + maskFill + string(runes[len(runes)-suffix:])
}
