package statemachine_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Check exactly what a reader copies, including imports and displayed output.
func TestReadmePrograms(t *testing.T) {
	readme, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	text := strings.ReplaceAll(string(readme), "\r\n", "\n")
	programs := 0
	for _, block := range strings.Split(text, "```go\n")[1:] {
		if !strings.HasPrefix(block, "package main\n") {
			continue
		}
		programs++
		t.Run(fmt.Sprintf("program-%d", programs), func(t *testing.T) {
			program, _, closed := strings.Cut(block, "\n```")
			_, output, ok := strings.Cut(program, "\n// Output:\n")
			if !closed || !ok {
				t.Fatal("Go example must be a complete program with expected output")
			}
			file := filepath.Join(t.TempDir(), "main.go")
			if err := os.WriteFile(file, []byte(program), 0600); err != nil {
				t.Fatal(err)
			}
			got, err := exec.CommandContext(t.Context(), "go", "run", file).CombinedOutput()
			if err != nil {
				t.Fatalf("go run: %v\n%s", err, got)
			}
			lines := strings.Split(output, "\n")
			for i, line := range lines {
				lines[i] = strings.TrimPrefix(line, "// ")
			}
			want := strings.Join(lines, "\n") + "\n"
			if actual := strings.ReplaceAll(string(got), "\r\n", "\n"); actual != want {
				t.Fatalf("output = %q, want %q", actual, want)
			}
		})
	}
	if programs < 2 {
		t.Fatalf("found only %d runnable Go examples", programs)
	}
}
