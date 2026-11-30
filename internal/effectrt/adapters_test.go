package effectrt

import "context"

// ResolverFunc adapts a function to Resolver.
type ResolverFunc func(context.Context, string) (TargetResolution, error)

// ResolveTarget implements Resolver.
func (f ResolverFunc) ResolveTarget(ctx context.Context, target string) (TargetResolution, error) {
	return f(ctx, target)
}
