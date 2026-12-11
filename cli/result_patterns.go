package sprinkles

import (
	"fmt"

	"github.com/bmatcuk/doublestar/v4"
)

// DefaultResultIncludePatterns is what a task uploads when no include patterns
// are given: every file under the work dir, at any depth.
var DefaultResultIncludePatterns = []string{"**/*"}

// ValidateResultPatterns reports the first malformed glob in patterns.
func ValidateResultPatterns(patterns []string) error {
	for _, p := range patterns {
		if !doublestar.ValidatePattern(p) {
			return fmt.Errorf("invalid glob pattern %q", p)
		}
	}
	return nil
}

// ShouldUploadResult reports whether the file at relPath (slash-separated,
// relative to the task's work dir) should be uploaded to the task's result
// path: it must match at least one include pattern and no exclude pattern. An
// empty include list means DefaultResultIncludePatterns, so tasks written
// before these fields existed keep uploading everything.
func ShouldUploadResult(relPath string, include, exclude []string) bool {
	if len(include) == 0 {
		include = DefaultResultIncludePatterns
	}
	matches := func(patterns []string) bool {
		for _, p := range patterns {
			if ok, err := doublestar.Match(p, relPath); err == nil && ok {
				return true
			}
		}
		return false
	}
	return matches(include) && !matches(exclude)
}
