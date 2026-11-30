package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// TestHostRuntimeEnvironmentWiring guards the composition root of the host
// role: the runtime environment must enable membership compaction (STR-9,
// finding F-34: a running host has passed the STR-8 TTL check), carry the
// host instance id for synthetic hooks (ING-10) and the role metrics (OBS-9).
func TestHostRuntimeEnvironmentWiring(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "v2_host.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	ast.Inspect(file, func(node ast.Node) bool {
		literal, ok := node.(*ast.CompositeLit)
		if !ok {
			return true
		}
		selector, ok := literal.Type.(*ast.SelectorExpr)
		if !ok || selector.Sel.Name != "RuntimeEnvironment" {
			return true
		}
		found++
		fields := map[string]ast.Expr{}
		for _, element := range literal.Elts {
			if pair, ok := element.(*ast.KeyValueExpr); ok {
				if key, ok := pair.Key.(*ast.Ident); ok {
					fields[key.Name] = pair.Value
				}
			}
		}
		if value, ok := fields["Compact"].(*ast.Ident); !ok || value.Name != "true" {
			t.Errorf("host.RuntimeEnvironment does not set Compact: true")
		}
		if value, ok := fields["Instance"].(*ast.Ident); !ok || value.Name != "instance" {
			t.Errorf("host.RuntimeEnvironment does not pass the host instance id")
		}
		if _, ok := fields["Metrics"]; !ok {
			t.Errorf("host.RuntimeEnvironment does not pass the role metrics")
		}
		return true
	})
	if found != 1 {
		t.Fatalf("found %d host.RuntimeEnvironment literals in v2_host.go, want 1", found)
	}
}
