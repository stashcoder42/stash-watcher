// Package version reports the build version of stash-watcher.
package version

import "fmt"

// Set at build time with -ldflags "-X github.com/stashcoder42/stash-watcher/internal/version.Commit=...".
var (
	Version = "dev"
	Commit  = "unknown"
)

// String returns the version and commit in one line.
func String() string {
	return fmt.Sprintf("stash-watcher %s (%s)", Version, Commit)
}
