package content

import (
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/kochabx/strata/internal/strata"
)

// Rules are unsearchable by default: they mask before any matching, so a
// secret's value can never be found. A literal (text) search must match the
// raw line and the line masked by unsearchable rules, so searchable rules let
// it find the complete original value, while text that exists only after
// masking (such as "[REDACTED]") is never found. Regex searches see the fully
// masked text, so a pattern cannot enumerate the hidden part. Returned lines
// are always fully masked.

// maskFill replaces the hidden middle of a partially kept value. Its length is
// fixed so the mask does not reveal how long the value is.
const maskFill = "****"

// RedactRule is a serializable redaction rule; servers send them to agents.
type RedactRule = strata.RedactRule

// BuiltinRules are enabled by name through query.redact.builtins.
var BuiltinRules = map[string]RedactRule{
	"bearer":      {Name: "bearer", Pattern: `(?i)(bearer\s+)[A-Za-z0-9._~+/=-]{8,}`, Replacement: "${1}[REDACTED]"},
	"kv_secret":   {Name: "kv_secret", Pattern: `(?i)((?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|secret[_-]?key)["']?\s*[=:]\s*["']?)[^\s"',;&]+`, Replacement: "${1}[REDACTED]"},
	"aws_key":     {Name: "aws_key", Pattern: `\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`, Replacement: "[REDACTED]"},
	"private_key": {Name: "private_key", Pattern: `-----BEGIN [A-Z ]*PRIVATE KEY-----.*`, Replacement: "[REDACTED PRIVATE KEY]"},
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
	rules []compiledRule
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

// Output masks text with all rules, so a returned line is always fully redacted.
func (r *Redactor) Output(source, text string) string {
	return r.apply(source, r.apply(source, text, false), true)
}

// views returns the text a search matches and the fully masked line shown
// for it. A literal search matches the line masked by unsearchable rules
// only, so a searchable value (a phone number) is found by its original
// value; a regex matches the fully masked line, so a pattern cannot probe
// the hidden part.
func (r *Redactor) views(source, text string, literal bool) (match, out string) {
	match = r.apply(source, text, false)
	out = r.apply(source, match, true)
	if literal {
		return match, out
	}
	return out, out
}

// maskChars are the characters masking adds that a raw line may lack: the
// keep fill "*" and the "?" that replaces invalid UTF-8 before masking. Every
// substring of a masked line without them is a substring of the raw line,
// unless a replacement rule fired.
const maskChars = "*?"

// mayRewrite reports whether masking raw could create text the raw line does
// not contain: whether any replacement rule might fire. Keep rules only cut
// a value and insert "****", so they never create text without "*".
func (r *Redactor) mayRewrite(source string, raw []byte, view *foldView) bool {
	if r == nil {
		return false
	}
	for _, rule := range r.rules {
		if !rule.applies(source) || rule.keeps() {
			continue
		}
		if !rule.screens || rule.hint.may(raw, view) {
			return true
		}
	}
	return false
}

func (r *Redactor) apply(source, text string, searchable bool) string {
	if r == nil {
		return text
	}
	var view foldView
	for _, rule := range r.rules {
		if rule.Searchable != searchable || !rule.applies(source) {
			continue
		}
		if !rule.hint.may(bytesOf(text), &view) || !rule.re.MatchString(text) {
			continue
		}
		if rule.keeps() {
			text = rule.mask(text)
		} else {
			text = rule.re.ReplaceAllString(text, rule.Replacement)
		}
		view.reset()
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
