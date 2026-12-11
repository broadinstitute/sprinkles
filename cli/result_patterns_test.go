package sprinkles

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestShouldUploadResult(t *testing.T) {
	cases := []struct {
		name    string
		path    string
		include []string
		exclude []string
		want    bool
	}{
		{"default includes top-level file", "out.txt", nil, nil, true},
		{"default includes nested file", "a/b/c.txt", nil, nil, true},
		{"default includes dotfile", ".hidden", nil, nil, true},
		{"explicit default", "a/b.txt", []string{"**/*"}, nil, true},
		{"exclude by extension anywhere", "src/pkg/mod.py", nil, []string{"**/*.py"}, false},
		{"exclude by extension at top level", "main.py", nil, []string{"**/*.py"}, false},
		{"exclude leaves other files", "out.csv", nil, []string{"**/*.py"}, true},
		{"exclude directory", "src/deep/file.txt", nil, []string{"src/**"}, false},
		{"exclude pycache", "pkg/__pycache__/m.pyc", nil, []string{"**/__pycache__/**"}, false},
		{"include narrows", "results/a.csv", []string{"results/**"}, nil, true},
		{"include narrows out", "other/a.csv", []string{"results/**"}, nil, false},
		{"exclude wins over include", "results/a.py", []string{"results/**"}, []string{"**/*.py"}, false},
		{"multiple includes", "b.json", []string{"*.csv", "*.json"}, nil, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, ShouldUploadResult(tc.path, tc.include, tc.exclude))
		})
	}
}

func TestValidateResultPatterns(t *testing.T) {
	require.NoError(t, ValidateResultPatterns(nil))
	require.NoError(t, ValidateResultPatterns([]string{"**/*", "a/{b,c}/*.txt"}))
	require.Error(t, ValidateResultPatterns([]string{"ok", "[unclosed"}))
}

func TestUploadResults_Patterns(t *testing.T) {
	workDir := t.TempDir()
	taskWorkDir := filepath.Join(workDir, "work")
	for rel, body := range map[string]string{
		"result.csv":            "r",
		"src/lib.py":            "p",
		"src/__pycache__/l.pyc": "c",
		"code.tar":              "localized",
		"nested/out.txt":        "o",
	} {
		full := filepath.Join(taskWorkDir, rel)
		require.NoError(t, os.MkdirAll(filepath.Dir(full), 0755))
		require.NoError(t, os.WriteFile(full, []byte(body), 0644))
	}
	logPath := filepath.Join(workDir, "output.log")
	require.NoError(t, os.WriteFile(logPath, []byte("log"), 0644))

	paths := &TaskPaths{
		workDir:        workDir,
		taskWorkDir:    taskWorkDir,
		logPath:        logPath,
		localizedFiles: []string{filepath.Join(taskWorkDir, "code.tar")},
	}

	upload := func(include, exclude []string) map[string][]byte {
		tc := newMockTransferClient()
		require.NoError(t, uploadResults(context.Background(), tc, paths, "gs://b/r", "gs://b/r/stdout.txt", include, exclude))
		return tc.files
	}

	t.Run("defaults upload everything except localized files", func(t *testing.T) {
		got := upload(nil, nil)
		require.Contains(t, got, "gs://b/r/stdout.txt")
		require.Contains(t, got, "gs://b/r/result.csv")
		require.Contains(t, got, "gs://b/r/src/lib.py")
		require.Contains(t, got, "gs://b/r/src/__pycache__/l.pyc")
		require.Contains(t, got, "gs://b/r/nested/out.txt")
		require.NotContains(t, got, "gs://b/r/code.tar")
	})

	t.Run("exclude drops matching files but always keeps the log", func(t *testing.T) {
		got := upload(nil, []string{"src/**", "**/*.py"})
		require.Contains(t, got, "gs://b/r/stdout.txt")
		require.Contains(t, got, "gs://b/r/result.csv")
		require.Contains(t, got, "gs://b/r/nested/out.txt")
		require.NotContains(t, got, "gs://b/r/src/lib.py")
		require.NotContains(t, got, "gs://b/r/src/__pycache__/l.pyc")
	})

	t.Run("include restricts upload", func(t *testing.T) {
		got := upload([]string{"*.csv"}, nil)
		require.Contains(t, got, "gs://b/r/result.csv")
		require.NotContains(t, got, "gs://b/r/nested/out.txt")
		require.Contains(t, got, "gs://b/r/stdout.txt")
	})
}
