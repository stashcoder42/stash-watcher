# stash-watcher

A sidecar that watches a [stash](https://github.com/stashapp/stash) library for
file changes and asks stash to scan the changed directories. It talks to stash
only over GraphQL (`metadataScan`, `metadataIdentify`, `verifyPaths`,
`purgeMissing`) and runs as a second container in the stash pod.

It replaces the in-core watcher on the fork branch `stashcoder42/file-watcher`,
which over-scans. Upstream declined an in-core watcher (stashapp/stash#6299),
and stash plugins cannot run as services (stashapp/stash#5118).

Status: the watch engine and the scan pipeline are in. The engine watches
every stash library path and reports a directory once its changed files have
settled (30s with no events, 15s with unchanged size and mtime, 30 min cap).
Ready directories become one `metadataScan` at a time with stash's saved scan
defaults; directories that settle while a job runs are merged into the next
scan. After a scan job finishes, `metadataIdentify` runs on the same paths
with the saved identify defaults, when they name a source. Removals are
reported but not acted on yet; `/healthz` and `/status` arrive in later
tickets.

## Configuration

| Env | Flag | Default | |
|---|---|---|---|
| `STASH_URL` | `-stash-url` | `http://localhost:9999` | stash base URL |
| `STASH_API_KEY` | | | sent as the `ApiKey` header |
| `WATCH_IDENTIFY` | `-identify` | `true` | identify after each scan |
| `WATCH_DRY_RUN` | `-dry-run` | `false` | log scan/identify calls instead of making them |
| `WATCH_CONFIG_INTERVAL` | `-config-interval` | `60s` | how often stash's configuration is re-read |
| `WATCH_QUIET` / `WATCH_SETTLE` / `WATCH_MAX_WAIT` | `-quiet` / `-settle` / `-max-wait` | `30s` / `15s` / `30m` | settle timings |
| | `-ignore-path`, `-ignore-name` | | extra ignores (repeatable) |

Library paths, stash's generated/cache/blobs paths (ignored) and the exclude
patterns come from stash's configuration. Stash skips a whole directory only
when it matches the video, audio and image excludes at once; the audio list is
not in the GraphQL API, so a directory is left unwatched only in libraries
that exclude audio, for patterns in both the video and image lists.

## Design

The design lives in the epic `stash-watcher` (697d3bc) in the git-issues
tracker of the stashcoder42 stash fork, with the over-scan research in that
repo's `notes/file-watcher-upstream.md`.

## Build

    make vet test lint   # gates
    STASH_BIN=/path/to/stash make it   # integration test against a scratch stash (needs ffmpeg)
    make build           # static binary in bin/
    make docker          # local image, runs as uid 1000

CI (`.github/workflows/ci.yml`) runs vet, `go test -race` and golangci-lint,
then on `main` pushes `ghcr.io/stashcoder42/stash-watcher:sha-<7>` and `:latest`.
