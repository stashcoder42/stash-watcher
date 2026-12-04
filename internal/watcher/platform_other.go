//go:build !linux

package watcher

// SystemMaxWatches returns 0: only Linux has a single watch-count limit.
// On macOS fsnotify uses kqueue, which costs one descriptor per watched
// directory and per file in it, so the open-file limit applies instead.
func SystemMaxWatches() (int, error) {
	return 0, nil
}

// WatchLimitHint says how to raise the limit when IsWatchLimitError fires.
const WatchLimitHint = "raise the open-file limit (ulimit -n)"
