package main

import (
	"bufio"
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
)

var (
	hashCommented = map[string]bool{".sh": true, ".yaml": true, ".yml": true, ".toml": true, "Makefile": true, "Dockerfile": true, ".gitignore": true, ".dockerignore": true, ".tool-versions": true}
	pinnedAction  = regexp.MustCompile(`@[0-9a-f]{40} # v[0-9][^ ]*$`)
	hashPragmas   = []string{"#!", "# syntax=", "# yaml-language-server:"}
)

func main() {
	out, err := exec.Command("git", "ls-files", "--cached", "--others", "--exclude-standard").Output()
	if err != nil {
		fail(err)
	}

	var found []string
	for path := range strings.FieldsSeq(string(out)) {
		src, err := os.ReadFile(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			fail(err)
		}
		switch {
		case strings.HasSuffix(path, ".go"):
			found = append(found, goComments(path, src)...)
		case hashCommented[filepath.Ext(path)] || hashCommented[filepath.Base(path)]:
			found = append(found, hashComments(path, src)...)
		}
	}

	for _, f := range found {
		fmt.Println(f)
	}
	if len(found) > 0 {
		fmt.Printf("%d comments found; keep only license headers, directives, and links to external constraints\n", len(found))
		os.Exit(1)
	}
}

func goComments(path string, src []byte) []string {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, src, parser.ParseComments)
	if err != nil {
		fail(err)
	}
	if ast.IsGenerated(file) {
		return nil
	}

	var found []string
	for _, group := range file.Comments {
		if group.End() < file.Package && strings.Contains(group.Text(), "License") {
			continue
		}
		for _, c := range group.List {
			if !strings.HasPrefix(c.Text, "//go:") && !strings.HasPrefix(c.Text, "//nolint:") && !strings.Contains(c.Text, "https://") {
				found = append(found, fmt.Sprintf("%s: %s", fset.Position(c.Pos()), c.Text))
			}
		}
	}

	return found
}

func hashComments(path string, src []byte) []string {
	var found []string
	scanner := bufio.NewScanner(bytes.NewReader(src))
	for line := 1; scanner.Scan(); line++ {
		text := scanner.Text()
		trimmed := strings.TrimSpace(text)
		yaml := strings.HasSuffix(path, ".yaml") || strings.HasSuffix(path, ".yml")
		switch {
		case strings.HasPrefix(trimmed, "#") && !isPragma(trimmed, line):
		case yaml && strings.Contains(text, " #") && !pinnedAction.MatchString(text):
		default:
			continue
		}
		found = append(found, fmt.Sprintf("%s:%d: %s", path, line, trimmed))
	}

	return found
}

func isPragma(text string, line int) bool {
	for _, prefix := range hashPragmas {
		if strings.HasPrefix(text, prefix) && (prefix != "#!" || line == 1) {
			return true
		}
	}

	return false
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(2)
}
