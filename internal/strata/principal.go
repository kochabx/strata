package strata

import (
	"context"
	"fmt"
	"slices"
	"strings"
)

// Principal is an authenticated caller and its policy.
type Principal struct {
	Name           string
	AllowedSources []string // empty allows every source
}

// CheckSource enforces the source allowlist. A restricted principal must name
// an allowed source. A nil principal (local CLI, auth disabled) allows all.
func (p *Principal) CheckSource(source string) error {
	if p == nil || len(p.AllowedSources) == 0 || slices.Contains(p.AllowedSources, source) {
		return nil
	}
	allowed := strings.Join(p.AllowedSources, ", ")
	if source == "" {
		return fmt.Errorf("%w: source is required; allowed sources: %s", ErrForbidden, allowed)
	}
	return fmt.Errorf("%w: source %q is not allowed; allowed sources: %s", ErrForbidden, source, allowed)
}

// Sources filters names down to the allowed ones.
func (p *Principal) Sources(names []string) []string {
	if p == nil || len(p.AllowedSources) == 0 {
		return names
	}
	return slices.DeleteFunc(slices.Clone(names), func(name string) bool { return !slices.Contains(p.AllowedSources, name) })
}

type principalKey struct{}

func WithPrincipal(ctx context.Context, p *Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// PrincipalFrom returns the caller, or nil when the request was not authenticated.
func PrincipalFrom(ctx context.Context) *Principal {
	p, _ := ctx.Value(principalKey{}).(*Principal)
	return p
}
