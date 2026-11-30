package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/registry"
)

func TestEffectorCoreManifestErrorsExact(t *testing.T) {
	for _, registered := range registry.CoreManifests("host-a", "2.0.0", time.Unix(100, 0).UTC()) {
		manifest := effectorCoreManifest(registered)
		for name, operation := range manifest.Ops {
			t.Run(manifest.Target+"."+name, func(t *testing.T) {
				expected := processorManifestErrorPairs(operation.Class)
				expected = append(expected, "transient/store_unavailable")
				if manifest.Target == "objects" {
					expected = append(expected, "precondition/name_conflict")
				}
				requireManifestErrorPairs(t, operation.Errors, expected...)
			})
		}
	}
}

func TestCoreReturnedFailuresSurviveManifestConversion(t *testing.T) {
	manifests := registry.CoreManifests("host-a", "2.0.0", time.Unix(100, 0).UTC())
	converted := make(map[string]effector.Manifest, len(manifests))
	for _, manifest := range manifests {
		converted[manifest.Target] = effectorCoreManifest(manifest)
	}
	tests := []struct {
		name          string
		err           error
		target, op    string
		expectedClass effector.ErrorClass
		expectedCode  string
	}{
		{name: "invalid arguments", err: &registry.CallError{Class: "invalid", Code: "args_schema"}, target: "store", op: "get", expectedClass: effector.ClassInvalid, expectedCode: "args_schema"},
		{name: "deadline", err: context.DeadlineExceeded, target: "store", op: "scan", expectedClass: effector.ClassTimeout, expectedCode: "timeout"},
		{name: "store unavailable", err: errors.New("loopback store unavailable"), target: "objects", op: "put", expectedClass: effector.ClassTransient, expectedCode: "store_unavailable"},
		{name: "name conflict", err: &registry.CallError{Class: "precondition", Code: "name_conflict"}, target: "objects", op: "put", expectedClass: effector.ClassPrecondition, expectedCode: "name_conflict"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			failure := coreEffectError(test.err)
			if failure == nil || failure.Class != test.expectedClass || failure.Code != test.expectedCode {
				t.Fatalf("converted failure = %+v, want %s/%s", failure, test.expectedClass, test.expectedCode)
			}
			for _, descriptor := range converted[test.target].Ops[test.op].Errors {
				if descriptor.Class == failure.Class && descriptor.Code == failure.Code {
					return
				}
			}
			t.Fatalf("returned failure %s/%s is not declared", failure.Class, failure.Code)
		})
	}
}
