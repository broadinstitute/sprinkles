package sprinkles

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestEnvList(t *testing.T) {
	got := EnvList([]EnvVar{{Name: "A", Value: "1"}, {Name: "B", Value: "x=y"}, {Name: "C", Value: ""}})
	want := []string{"A=1", "B=x=y", "C="}
	if len(got) != len(want) {
		t.Fatalf("EnvList = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("EnvList[%d] = %q, want %q", i, got[i], want[i])
		}
	}
}

// The task's env must reach the command and override the worker's own
// environment.
func TestExecuteCommandDirectSetsEnv(t *testing.T) {
	t.Setenv("SPRINKLES_TEST_OVERRIDE", "worker")
	tel, _ := openTestEventLog(t)
	defer tel.Close()

	workDir := t.TempDir()
	env := EnvList([]EnvVar{
		{Name: "SPRINKLES_TEST_VAR", Value: "hello world"},
		{Name: "SPRINKLES_TEST_OVERRIDE", Value: "task"},
	})
	cmd := []string{"sh", "-c", `printf '%s|%s' "$SPRINKLES_TEST_VAR" "$SPRINKLES_TEST_OVERRIDE" > out.txt`}
	if _, err := executeCommandDirect(context.Background(), "", cmd, env, workDir, nil, tel); err != nil {
		t.Fatalf("executeCommandDirect: %v", err)
	}
	out, err := os.ReadFile(filepath.Join(workDir, "out.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(out), "hello world|task"; got != want {
		t.Errorf("command saw %q, want %q", got, want)
	}
}
