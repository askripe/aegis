package closure_test

import (
	"context"

	"github.com/askripe/aegis/internal/effectrt"
)

// ResolverFunc adapts a function to effectrt.Resolver.
type ResolverFunc func(context.Context, string) (effectrt.TargetResolution, error)

// ResolveTarget implements effectrt.Resolver.
func (f ResolverFunc) ResolveTarget(ctx context.Context, target string) (effectrt.TargetResolution, error) {
	return f(ctx, target)
}
