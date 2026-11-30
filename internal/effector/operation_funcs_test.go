package effector

import "context"

// OperationFuncs is a convenient operation adapter for tests.
type OperationFuncs struct {
	IdentifyFunc  func(Command) (Identity, *Error)
	ExecuteFunc   func(context.Context, Request) AttemptResult
	ReconcileFunc func(context.Context, Request) ReconcileResult
}

func (o OperationFuncs) Identify(cmd Command) (Identity, *Error) {
	if o.IdentifyFunc != nil {
		return o.IdentifyFunc(cmd)
	}
	return identityFromArgs(cmd), nil
}

func (o OperationFuncs) Execute(ctx context.Context, request Request) AttemptResult {
	if o.ExecuteFunc == nil {
		return AttemptResult{Failure: Failure(ClassPermanent, CodeOperationFailed)}
	}
	return o.ExecuteFunc(ctx, request)
}

func (o OperationFuncs) Reconcile(ctx context.Context, request Request) ReconcileResult {
	if o.ReconcileFunc == nil {
		return ReconcileResult{Failure: Failure(ClassTransient, CodeOperationFailed)}
	}
	return o.ReconcileFunc(ctx, request)
}
