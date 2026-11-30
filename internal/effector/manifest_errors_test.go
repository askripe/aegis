package effector

import (
	"reflect"
	"sort"
	"testing"
)

func requireProcessorErrorPairs(t *testing.T, actual []ErrorDescriptor, expected ...string) {
	t.Helper()
	pairs := make([]string, 0, len(actual))
	for _, descriptor := range actual {
		pairs = append(pairs, string(descriptor.Class)+"/"+descriptor.Code)
	}
	sort.Strings(pairs)
	sortedExpected := append([]string(nil), expected...)
	sort.Strings(sortedExpected)
	if !reflect.DeepEqual(pairs, sortedExpected) {
		t.Fatalf("processor errors = %v, expected %v", pairs, sortedExpected)
	}
}

func TestProcessorManifestErrorsExact(t *testing.T) {
	read := []string{
		"invalid/args_schema", "invalid/depth_exceeded", "invalid/invalid_envelope", "invalid/unknown_operation",
		"timeout/timeout", "expired/expired", "expired/cancelled", "exhausted/delivery_exhausted",
		"limit/too_large", "permanent/operation_failed",
	}
	requireProcessorErrorPairs(t, ProcessorErrorDescriptors(Read), read...)
	for _, class := range []OperationClass{WriteIdempotent, WriteNonIdempotent} {
		requireProcessorErrorPairs(t, ProcessorErrorDescriptors(class), append(read, "permanent/write_not_confirmed")...)
	}
	combined := ManifestErrors(Read,
		ErrorDescriptor{Class: ClassTimeout, Code: CodeTimeout},
		ErrorDescriptor{Class: ClassTransient, Code: CodeStoreUnavailable},
	)
	requireProcessorErrorPairs(t, combined, append(read, "transient/store_unavailable")...)
}

func TestProcessorSanitizedFailuresAreDeclared(t *testing.T) {
	for _, test := range []struct {
		name     string
		class    OperationClass
		failure  *Error
		expected ErrorDescriptor
	}{
		{name: "read uncertain", class: Read, failure: &Error{Class: ClassUncertain, Code: "legacy"}, expected: ErrorDescriptor{Class: ClassPermanent, Code: CodeOperationFailed}},
		{name: "write uncertain", class: WriteIdempotent, failure: &Error{Class: ClassUncertain, Code: "legacy"}, expected: ErrorDescriptor{Class: ClassPermanent, Code: CodeWriteNotConfirmed}},
		{name: "invalid adapter failure", class: Read, failure: &Error{Class: "not valid", Code: "not valid"}, expected: ErrorDescriptor{Class: ClassPermanent, Code: CodeOperationFailed}},
	} {
		t.Run(test.name, func(t *testing.T) {
			processor := &Processor{manifest: OperationManifest{Class: test.class}}
			failure := processor.sanitizeFailure(test.failure)
			actual := ErrorDescriptor{Class: failure.Class, Code: failure.Code}
			if actual != test.expected {
				t.Fatalf("sanitized failure = %+v, expected %+v", actual, test.expected)
			}
			for _, descriptor := range ProcessorErrorDescriptors(test.class) {
				if descriptor == actual {
					return
				}
			}
			t.Fatalf("sanitized failure %+v is not declared", actual)
		})
	}
}
