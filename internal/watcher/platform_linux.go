//go:build linux

package watcher

import (
	"os"
	"strconv"
	"strings"
)

// SystemMaxWatches returns inotify's per-user watch limit.
func SystemMaxWatches() (int, error) {
	data, err := os.ReadFile("/proc/sys/fs/inotify/max_user_watches")
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(strings.TrimSpace(string(data)))
}

// WatchLimitHint says how to raise the limit when IsWatchLimitError fires.
const WatchLimitHint = "raise fs.inotify.max_user_watches on the node (sysctl)"
