package sprinkles

import (
	"fmt"
	"strings"
	"time"
)

// uploadStats records what uploadResults did with the files under a task's
// work dir. Its summary is appended to the task's log so that a slow or
// surprising "writing" phase can be explained from the log alone.
type uploadStats struct {
	dirsScanned       int
	filesScanned      int
	filesUploaded     int
	bytesUploaded     int64
	skippedLocalized  int // inputs the worker itself localized into the work dir
	skippedByPatterns int // excluded by the task's result include/exclude patterns

	// scanDuration is the time spent walking the tree and matching patterns;
	// uploadDuration the time spent copying files to cloud storage. The two are
	// interleaved in a single walk but timed separately.
	scanDuration   time.Duration
	uploadDuration time.Duration
}

// summary renders the stats as a short block for the end of the task log.
func (s *uploadStats) summary(uploadErr error) string {
	var b strings.Builder
	b.WriteString("\n--- Results upload ---\n")
	fmt.Fprintf(&b, "Scanned %s in %s (%s)\n",
		plural(s.filesScanned, "file"), plural(s.dirsScanned, "directory"), formatDuration(s.scanDuration))
	fmt.Fprintf(&b, "Uploaded %s, %s (%s)\n",
		plural(s.filesUploaded, "file"), formatBytes(s.bytesUploaded), formatDuration(s.uploadDuration))
	if skipped := s.skippedLocalized + s.skippedByPatterns; skipped > 0 {
		var reasons []string
		if s.skippedByPatterns > 0 {
			reasons = append(reasons, fmt.Sprintf("%d excluded by the job's result patterns", s.skippedByPatterns))
		}
		if s.skippedLocalized > 0 {
			reasons = append(reasons, fmt.Sprintf("%d were input files provided with the job", s.skippedLocalized))
		}
		fmt.Fprintf(&b, "Skipped %s: %s\n", plural(skipped, "file"), strings.Join(reasons, ", "))
	}
	if uploadErr != nil {
		fmt.Fprintf(&b, "Upload of results FAILED: %v\n", uploadErr)
	}
	return b.String()
}

func plural(n int, noun string) string {
	switch {
	case n == 1:
		return "1 " + noun
	case strings.HasSuffix(noun, "y"):
		return fmt.Sprintf("%d %sies", n, strings.TrimSuffix(noun, "y"))
	default:
		return fmt.Sprintf("%d %ss", n, noun)
	}
}

func formatDuration(d time.Duration) string {
	if d < time.Second {
		return d.Round(time.Millisecond).String()
	}
	return d.Round(100 * time.Millisecond).String()
}

func formatBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}
