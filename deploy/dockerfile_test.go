package deploy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

type dockerInstruction struct {
	stage int
	name  string
	args  string
}

func TestDockerfileBuildsStaticRoleBinary(t *testing.T) {
	instructions := parseDockerfile(t)
	var stages []dockerInstruction
	for _, instruction := range instructions {
		if instruction.name == "FROM" {
			stages = append(stages, instruction)
		}
	}
	if len(stages) != 2 {
		t.Fatalf("Dockerfile has %d stages, want build and runtime", len(stages))
	}
	if stages[0].args != "golang:1.26.10-alpine AS build" {
		t.Errorf("build stage = %q", stages[0].args)
	}
	if stages[1].args != "alpine:3.20" {
		t.Errorf("runtime stage = %q", stages[1].args)
	}

	var buildCommand string
	for _, instruction := range instructions {
		if instruction.stage == 0 && instruction.name == "RUN" && strings.Contains(instruction.args, "go build") {
			buildCommand = instruction.args
		}
	}
	if buildCommand == "" {
		t.Fatal("Dockerfile has no go build command")
	}
	for _, fragment := range []string{"CGO_ENABLED=0", "go build", "-trimpath", "-o /aegis", "./cmd/aegis", `-ldflags="-s -w"`} {
		if !strings.Contains(buildCommand, fragment) {
			t.Errorf("build command lacks %q: %s", fragment, buildCommand)
		}
	}
	if strings.Contains(buildCommand, "CGO_ENABLED=1") || strings.Contains(buildCommand, "go run") {
		t.Errorf("build command is not the static v2 build: %s", buildCommand)
	}

	assertDockerInstruction(t, instructions, 0, "COPY", "go.mod go.sum ./")
	assertDockerInstruction(t, instructions, 0, "COPY", "cmd ./cmd")
	assertDockerInstruction(t, instructions, 0, "COPY", "internal ./internal")
	assertDockerInstruction(t, instructions, 1, "COPY", "--from=build /aegis /usr/local/bin/aegis")
	assertDockerInstruction(t, instructions, 1, "COPY", "procedures/ /etc/aegis/procedures/")
	assertDockerInstruction(t, instructions, 1, "USER", "10001")
	var runtimeInstall string
	for _, instruction := range instructions {
		if instruction.stage == 1 && instruction.name == "RUN" && strings.Contains(instruction.args, "apk add") {
			runtimeInstall = instruction.args
		}
	}
	for _, fragment := range []string{"apk add --no-cache", "ca-certificates", "tzdata", "adduser -D -u 10001 aegis"} {
		if !strings.Contains(runtimeInstall, fragment) {
			t.Errorf("runtime package/user setup lacks %q: %s", fragment, runtimeInstall)
		}
	}

	var entrypoint string
	var exposes []string
	for _, instruction := range instructions {
		if instruction.stage != 1 {
			continue
		}
		switch instruction.name {
		case "ENTRYPOINT":
			entrypoint = instruction.args
		case "EXPOSE":
			exposes = append(exposes, strings.Fields(instruction.args)...)
		case "ADD":
			t.Errorf("runtime uses ADD instead of an explicit local COPY: %s", instruction.args)
		}
	}
	var command []string
	if err := json.Unmarshal([]byte(entrypoint), &command); err != nil {
		t.Fatalf("ENTRYPOINT %q is not a JSON command: %v", entrypoint, err)
	}
	assertStringsEqual(t, command, []string{"aegis"})
	assertStringsEqual(t, exposes, []string{"8080", "8081"})
}

func TestDockerfileHasNoSecretsOrLegacyEntrypoint(t *testing.T) {
	content := string(readParentFile(t, "Dockerfile"))
	for _, forbidden := range []string{
		"NATS_PASSWORD=", "YOUTRACK_TOKEN=", "GRAFANA_TOKEN=", "Authorization:",
		"cmd/core", "aegis-core", "go run", "image:latest", "aegis:latest",
	} {
		if strings.Contains(content, forbidden) {
			t.Errorf("Dockerfile contains forbidden legacy or secret content %q", forbidden)
		}
	}
	for _, instruction := range parseDockerfile(t) {
		if instruction.name != "ENV" {
			continue
		}
		upper := strings.ToUpper(instruction.args)
		for _, forbidden := range []string{"PASSWORD", "TOKEN", "SECRET", "AUTHORIZATION"} {
			if strings.Contains(upper, forbidden) {
				t.Errorf("Dockerfile ENV contains credential-related setting %q", instruction.args)
			}
		}
	}
	for _, required := range []string{"role-capable v2", "--roles", "/etc/aegis/aegis.yaml", "/etc/aegis/procedures"} {
		if !strings.Contains(content, required) {
			t.Errorf("Dockerfile does not document %q", required)
		}
	}
}

func parseDockerfile(t *testing.T) []dockerInstruction {
	t.Helper()
	content := readParentFile(t, "Dockerfile")
	scanner := bufio.NewScanner(bytes.NewReader(content))
	var instructions []dockerInstruction
	var logical string
	stage := -1
	flush := func(line string) {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			return
		}
		name := strings.ToUpper(fields[0])
		args := strings.TrimSpace(strings.TrimPrefix(line, fields[0]))
		if name == "FROM" {
			stage++
		}
		instructions = append(instructions, dockerInstruction{stage: stage, name: name, args: args})
	}
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || (logical == "" && strings.HasPrefix(line, "#")) {
			continue
		}
		continued := strings.HasSuffix(line, "\\")
		line = strings.TrimSpace(strings.TrimSuffix(line, "\\"))
		logical = strings.TrimSpace(logical + " " + line)
		if !continued {
			flush(logical)
			logical = ""
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan Dockerfile: %v", err)
	}
	if logical != "" {
		t.Fatal("Dockerfile ends with an unfinished continuation")
	}
	if len(instructions) == 0 {
		t.Fatal("Dockerfile has no instructions")
	}
	return instructions
}

func assertDockerInstruction(t *testing.T, instructions []dockerInstruction, stage int, name, args string) {
	t.Helper()
	for _, instruction := range instructions {
		if instruction.stage == stage && instruction.name == name && instruction.args == args {
			return
		}
	}
	t.Errorf("missing Dockerfile stage %d instruction %s %s", stage, name, args)
}
