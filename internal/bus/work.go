package bus

import "context"

// workContextKey carries the context that bounds the handlers of a consumer.
type workContextKey struct{}

// ContextWithWork attaches the work context to a consumer's fetch context. Under HST-6 the
// consumer stops fetching first and already-fetched handlers can finish until the work context
// ends.
func ContextWithWork(ctx, work context.Context) context.Context {
	return context.WithValue(ctx, workContextKey{}, work)
}

// HandlerContext returns the context one handler call runs on: the values of
// the fetch context ctx with the cancellation of its attached work context.
// Without an attached work context it returns ctx itself, so the handler ends
// with the fetch context as before.
func HandlerContext(ctx context.Context) (context.Context, context.CancelFunc) {
	work, ok := ctx.Value(workContextKey{}).(context.Context)
	if !ok || work == nil {
		return ctx, func() {}
	}
	handlerCtx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	if work.Err() != nil {
		cancel(context.Cause(work))
	}
	stop := context.AfterFunc(work, func() { cancel(context.Cause(work)) })
	return handlerCtx, func() {
		stop()
		cancel(context.Canceled)
	}
}
