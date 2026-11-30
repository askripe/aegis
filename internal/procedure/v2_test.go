package procedure

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeProcedureTree(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, content := range files {
		file := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func busProcedure(name, subject, steps string) string {
	return "name: " + name + "\nlisten: {subject: " + subject + "}\nsteps:\n" + steps
}

const computeStep = "  - do: compute\n    value: '\"ok\"'\n"

func TestPRC2ProcedureTrigger(t *testing.T) {
	t.Run("procedure declares two triggers", func(t *testing.T) {
		root := writeProcedureTree(t, map[string]string{"both.yaml": "name: both\nlisten: {subject: aegis.in.x, http: /v1/x}\nsteps:\n" + computeStep})
		if _, err := Load(root); !errors.Is(err, ErrInvalid) {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("reserved listener subjects and consumer names", func(t *testing.T) {
		for _, subject := range []string{"aegis.cmd.grafana.render_panel", "aegis.res.x", "aegis.timer.x", "aegis.sig.x", "aegis.dlq.x"} {
			root := writeProcedureTree(t, map[string]string{"bad.yaml": busProcedure("bad", subject, computeStep)})
			if _, err := Load(root); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), subject) {
				t.Errorf("subject %s: %v", subject, err)
			}
		}
		for _, name := range []string{"proc-link", "eff-grafana"} {
			root := writeProcedureTree(t, map[string]string{"bad.yaml": busProcedure(name, "aegis.in.x", computeStep)})
			if _, err := Load(root); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), name) {
				t.Errorf("name %s: %v", name, err)
			}
		}
	})
	t.Run("bus procedure name is durable consumer name", func(t *testing.T) {
		root := writeProcedureTree(t, map[string]string{"linking.yaml": busProcedure("linking", "aegis.in.alert", computeStep)})
		set, err := Load(root)
		if err != nil {
			t.Fatal(err)
		}
		procedure := set.Procedure("linking")
		if procedure == nil || procedure.Name != "linking" || procedure.Subject != "aegis.in.alert" || procedure.HTTPPath != "" {
			t.Fatalf("procedure: %+v", procedure)
		}
	})
}

func TestPRC7OrderedCELRemainsClosed(t *testing.T) {
	for _, expression := range []string{"[1].filter(x, x == 1)", "\"x\".upperAscii()", "input", "input[\"data\"]", "uint(1)", "now()"} {
		t.Run(expression, func(t *testing.T) {
			root := writeProcedureTree(t, map[string]string{"bad.yaml": busProcedure("bad", "aegis.in.x", "  - do: compute\n    value: '"+expression+"'\n")})
			if _, err := Load(root); !errors.Is(err, ErrInvalid) {
				t.Fatalf("%s compiled: %v", expression, err)
			}
		})
	}
	t.Run("allowed constructs still compile", func(t *testing.T) {
		root := writeProcedureTree(t, map[string]string{"ok.yaml": busProcedure("ok", "aegis.in.x", "  - do: compute\n    value: 'has(input.data) && size(input.raw) >= 0'\n")})
		if _, err := Load(root); err != nil {
			t.Fatal(err)
		}
	})
}

func TestPRC9EmitForbiddenInActions(t *testing.T) {
	module := `module: helpers
actions:
  write:
    steps:
      - do: emit
        key: '"ticket_created.SRE-12"'
        subject: aegis.ticket
        msg_id: '"ticket-created:SRE-12"'
        data: '{"ticket":"SRE-12"}'
`
	root := writeProcedureTree(t, map[string]string{"modules/helpers.yaml": module})
	if _, err := Load(root); !errors.Is(err, ErrInvalid) || !strings.Contains(err.Error(), "emit inside an action") {
		t.Fatalf("got %v", err)
	}
}

func TestPRC18HTTPTriggeredRunRetired(t *testing.T) {
	httpProcedure := "name: youtrack\nlisten: {http: /v1/youtrack}\nsteps:\n" + computeStep
	t.Run("HTTP file is warned about and skipped only by host loader", func(t *testing.T) {
		root := writeProcedureTree(t, map[string]string{"youtrack.yaml": httpProcedure, "ticket.yaml": busProcedure("ticket", "aegis.link", computeStep)})
		var logs bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&logs, nil))
		set, err := LoadHost(root, logger)
		if err != nil {
			t.Fatal(err)
		}
		if set.Procedure("youtrack") != nil || len(set.HTTPProcedures()) != 0 || set.Procedure("ticket") == nil {
			t.Fatalf("host set: %+v", set.Procedures)
		}
		if !strings.Contains(logs.String(), `"level":"WARN"`) || !strings.Contains(logs.String(), "procedure retired") || !strings.Contains(logs.String(), "youtrack.yaml") {
			t.Fatalf("retirement log: %s", logs.String())
		}
		v1, err := Load(root)
		if err != nil || v1.Procedure("youtrack") == nil {
			t.Fatalf("v1 migration path changed: %v", err)
		}
	})
	t.Run("two triggers and invalid bus procedures still fail", func(t *testing.T) {
		root := writeProcedureTree(t, map[string]string{"bad.yaml": "name: bad\nlisten: {subject: aegis.in.x, http: /v1/x}\nsteps:\n" + computeStep})
		if _, err := LoadHost(root, nil); !errors.Is(err, ErrInvalid) {
			t.Fatalf("got %v", err)
		}
		root = writeProcedureTree(t, map[string]string{"bad.yaml": busProcedure("bad", "aegis.in.x", "  - do: unknown\n")})
		if _, err := LoadHost(root, nil); !errors.Is(err, ErrInvalid) {
			t.Fatalf("got %v", err)
		}
	})
}

func TestPRC19ConsumerDerivationAndOrder(t *testing.T) {
	t.Run("closure starts before ticket and ties use names", func(t *testing.T) {
		closure := &Procedure{Name: "closure", Subject: "aegis.youtrack"}
		ticket := &Procedure{Name: "ticket", Subject: "aegis.link", Publishes: []string{"aegis.youtrack"}}
		linking := &Procedure{Name: "linking", Subject: "aegis.alert", Publishes: []string{"aegis.link"}}
		set := &Set{Procedures: []*Procedure{ticket, linking, closure}}
		order := ConsumerOrder(set)
		if len(order) != 3 || order[0] != linking || order[1] != closure || order[2] != ticket {
			names := []string{}
			for _, procedure := range order {
				names = append(names, procedure.Name)
			}
			t.Fatalf("order: %v", names)
		}
		secondHost := ConsumerOrder(&Set{Procedures: []*Procedure{closure, ticket, linking}})
		for i := range order {
			if order[i].Name != secondHost[i].Name || order[i].Name == "" {
				t.Fatalf("host order differs at %d", i)
			}
		}
	})
	t.Run("emit participates in listener before publisher order", func(t *testing.T) {
		root := &Procedure{Name: "root", Subject: "aegis.input", Publishes: []string{"aegis.intermediate"}}
		publisher := &Procedure{Name: "publisher", Subject: "aegis.intermediate", Publishes: []string{"aegis.created"}}
		listener := &Procedure{Name: "listener", Subject: "aegis.created"}
		order := ConsumerOrder(&Set{Procedures: []*Procedure{publisher, listener, root}})
		if len(order) != 3 || order[0] != root || order[1] != listener || order[2] != publisher {
			t.Fatalf("order: %+v", order)
		}
	})
}
