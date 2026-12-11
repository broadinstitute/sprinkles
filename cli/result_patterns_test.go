package sprinkles

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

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
		_, err := uploadResults(context.Background(), tc, paths, "gs://b/r", include, exclude)
		require.NoError(t, err)
		return tc.files
	}

	t.Run("defaults upload everything except localized files", func(t *testing.T) {
		got := upload(nil, nil)
		require.Contains(t, got, "gs://b/r/result.csv")
		require.Contains(t, got, "gs://b/r/src/lib.py")
		require.Contains(t, got, "gs://b/r/src/__pycache__/l.pyc")
		require.Contains(t, got, "gs://b/r/nested/out.txt")
		require.NotContains(t, got, "gs://b/r/code.tar")
	})

	t.Run("exclude drops matching files", func(t *testing.T) {
		got := upload(nil, []string{"src/**", "**/*.py"})
		require.Contains(t, got, "gs://b/r/result.csv")
		require.Contains(t, got, "gs://b/r/nested/out.txt")
		require.NotContains(t, got, "gs://b/r/src/lib.py")
		require.NotContains(t, got, "gs://b/r/src/__pycache__/l.pyc")
	})

	t.Run("include restricts upload", func(t *testing.T) {
		got := upload([]string{"*.csv"}, nil)
		require.Contains(t, got, "gs://b/r/result.csv")
		require.NotContains(t, got, "gs://b/r/nested/out.txt")
	})

	t.Run("stats account for every file scanned", func(t *testing.T) {
		tc := newMockTransferClient()
		stats, err := uploadResults(context.Background(), tc, paths, "gs://b/r", nil, []string{"src/**"})
		require.NoError(t, err)
		require.Equal(t, 5, stats.filesScanned)
		require.Equal(t, 2, stats.filesUploaded) // result.csv, nested/out.txt
		require.Equal(t, int64(len("r")+len("o")), stats.bytesUploaded)
		require.Equal(t, 1, stats.skippedLocalized) // code.tar
		require.Equal(t, 2, stats.skippedByPatterns)
		require.Equal(t, stats.filesScanned, stats.filesUploaded+stats.skippedLocalized+stats.skippedByPatterns)
		require.Equal(t, 4, stats.dirsScanned) // work, src, src/__pycache__, nested
		require.GreaterOrEqual(t, stats.scanDuration, time.Duration(0))
	})
}

func TestUploadStatsSummary(t *testing.T) {
	s := &uploadStats{
		dirsScanned: 842, filesScanned: 12431, filesUploaded: 3, bytesUploaded: 14*1024*1024 + 200*1024,
		skippedLocalized: 2, skippedByPatterns: 12426,
		scanDuration: 1234 * time.Millisecond, uploadDuration: 1900 * time.Millisecond,
	}
	require.Equal(t, `
--- Results upload ---
Scanned 12431 files in 842 directories (1.2s)
Uploaded 3 files, 14.2 MiB (1.9s)
Skipped 12428 files: 12426 excluded by the job's result patterns, 2 were input files provided with the job
`, s.summary(nil))

	one := &uploadStats{dirsScanned: 1, filesScanned: 1, filesUploaded: 1, bytesUploaded: 5}
	require.Equal(t, `
--- Results upload ---
Scanned 1 file in 1 directory (0s)
Uploaded 1 file, 5 B (0s)
`, one.summary(nil))
	require.Contains(t, one.summary(errors.New("boom")), "Upload of results FAILED: boom")
}
