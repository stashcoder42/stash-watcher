#!/usr/bin/env bash
# Integration test: start a scratch stash, run the integration tests against
# it, then stop it. STASH_BIN must point at a stash binary built from the
# stashcoder42-main branch of the stashcoder42 stash fork.
#
# The scratch instance lives in .it/ (removed on each run), listens on
# STASH_IT_PORT (default 9988, never the dev server's 9999), has no
# credentials, and has the in-core watcher disabled. On macOS it runs under a
# pty (BSD script) so stash does not start a tray icon; Linux builds have no
# tray (stash internal/desktop/systray_nixes.go), so there it runs directly.
# It is stopped by its own PID. Runs on macOS and Linux (CI).
set -euo pipefail

: "${STASH_BIN:?set STASH_BIN to a stash binary built from stashcoder42-main}"
STASH_BIN="$(cd "$(dirname "$STASH_BIN")" && pwd -P)/$(basename "$STASH_BIN")"
PORT="${STASH_IT_PORT:-9988}"
REPO="$(cd "$(dirname "$0")/.." && pwd -P)"
WORK="$REPO/.it"

# port_open reports whether something listens on PORT (bash /dev/tcp, no nc).
port_open() { (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; }

if port_open; then
	echo "port $PORT is already in use; set STASH_IT_PORT" >&2
	exit 1
fi

rm -rf "$WORK"
mkdir -p "$WORK/library" "$WORK/media" "$WORK/data/generated" "$WORK/data/cache" "$WORK/data/blobs"
CFG="$WORK/data/config.yml"
cat >"$CFG" <<YAML
database: $WORK/data/stash-go.sqlite
generated: $WORK/data/generated
cache: $WORK/data/cache
blobs_path: $WORK/data/blobs
blobs_storage: FILESYSTEM
plugins_path: $WORK/data/plugins
scrapers_path: $WORK/data/scrapers
host: 127.0.0.1
port: $PORT
nobrowser: true
no-version-check: true
parallel_tasks: 1
loglevel: Debug
watcher:
  scan_mode: DISABLED
stash:
  - path: $WORK/library
    excludeaudio: false
    excludeimage: false
    excludevideo: false
YAML

# Six clips with different content, so stash fingerprints them apart.
ffmpeg -loglevel error -f lavfi -i "testsrc=duration=2:size=160x120:rate=10" -pix_fmt yuv420p "$WORK/media/sample.mp4"
ffmpeg -loglevel error -f lavfi -i "testsrc=duration=3:size=160x120:rate=10" -pix_fmt yuv420p "$WORK/media/sample-b.mp4"
ffmpeg -loglevel error -f lavfi -i "smptebars=duration=2:size=160x120:rate=10" -pix_fmt yuv420p "$WORK/media/sample-c.mp4"
ffmpeg -loglevel error -f lavfi -i "testsrc2=duration=2:size=160x120:rate=10" -pix_fmt yuv420p "$WORK/media/sample-d.mp4"
ffmpeg -loglevel error -f lavfi -i "rgbtestsrc=duration=2:size=160x120:rate=10" -pix_fmt yuv420p "$WORK/media/sample-e.mp4"
ffmpeg -loglevel error -f lavfi -i "testsrc=duration=4:size=160x120:rate=10" -pix_fmt yuv420p "$WORK/media/sample-f.mp4"

stash_pid() { pgrep -f "[s]tash --config $CFG" || true; }
stop_stash() {
	local pid
	pid="$(stash_pid)"
	if [ -n "$pid" ]; then
		kill $pid 2>/dev/null || true
		for _ in $(seq 50); do
			[ -z "$(stash_pid)" ] && break
			sleep 0.2
		done
	fi
	# port_open reports whether something listens on PORT (bash /dev/tcp, no nc).
port_open() { (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; }

if port_open; then
		echo "stash on port $PORT did not stop" >&2
	fi
}
trap stop_stash EXIT

if [ "$(uname -s)" = Darwin ]; then
	(cd "$WORK/data" && script -q /dev/null "$STASH_BIN" --config "$CFG" --nobrowser >"$WORK/stash.log" 2>&1 </dev/null) &
else
	(cd "$WORK/data" && exec "$STASH_BIN" --config "$CFG" --nobrowser >"$WORK/stash.log" 2>&1 </dev/null) &
fi

for _ in $(seq 150); do
	curl -sf "http://127.0.0.1:$PORT/graphql" -H 'Content-Type: application/json' \
		-d '{"query":"{ systemStatus { status } }"}' 2>/dev/null | grep -q '"OK"' && break
	sleep 0.2
done
if ! curl -sf "http://127.0.0.1:$PORT/graphql" -H 'Content-Type: application/json' \
	-d '{"query":"{ systemStatus { status } }"}' | grep -q '"OK"'; then
	echo "scratch stash did not come up; log:" >&2
	tail -50 "$WORK/stash.log" >&2
	exit 1
fi

cd "$REPO"
STASH_IT_URL="http://127.0.0.1:$PORT" STASH_IT_LIBRARY="$WORK/library" STASH_IT_MEDIA="$WORK/media/sample.mp4" STASH_IT_MEDIA_DIR="$WORK/media" \
	go test -race -tags integration -count=1 -timeout 5m -v ./internal/it/
