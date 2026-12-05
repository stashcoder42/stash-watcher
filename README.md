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
A directory created while watching (a release copied or moved in) is reported
whole. Files that change directly in a directory that was already there (a
loose file dropped into a library root) are reported one by one, so the rest
of that directory is not scanned or identified again. Ready directories and
files become one `metadataScan` at a time with stash's saved scan defaults;
paths that settle while a job runs are merged into the next scan. After a scan
job finishes, `metadataIdentify` runs with the saved identify defaults, when
they name a source: on the same directories by path, and on the unorganized
scenes of the files by scene id (stash matches identify paths as folders
only). When files or
directories are deleted or moved away, `verifyPaths` (with `purgeMissing:
false`) checks the directories that lost them, so stash marks the files
missing and keeps their scenes; a moved file is re-linked by the scan of its
new directory. Stash finds files to verify by their folder, so a deleted file
is checked through its directory and that directory's subtree. When the
watcher starts and then once a day, `purgeMissing` deletes what has been
missing for longer than `WATCH_PURGE_DAYS`. Verifies go before scans, and the
purge goes last; only one job of ours runs at a time. `/healthz` and
`/status` report on the watcher over HTTP.

## Configuration

| Env | Flag | Default | |
|---|---|---|---|
| `STASH_URL` | `-stash-url` | `http://localhost:9999` | stash base URL |
| `STASH_API_KEY` | | | sent as the `ApiKey` header |
| `WATCH_IDENTIFY` | `-identify` | `true` | identify after each scan |
| `WATCH_DRY_RUN` | `-dry-run` | `false` | log scan, identify, verify and purge calls instead of making them |
| `WATCH_PURGE_DAYS` | `-purge-days` | `14` | at start and once a day, purge files missing for longer than this many days; `0` turns the purge off |
| `WATCH_CONFIG_INTERVAL` | `-config-interval` | `10m` | how often stash's configuration is re-read (a failed read is retried after 10s) |
| `WATCH_QUIET` | `-quiet` | `30s` | a directory is ready after this long with no events... |
| `WATCH_SETTLE` | `-settle` | `15s` | ...and once its changed files have kept the same size and mtime this long |
| `WATCH_MAX_WAIT` | `-max-wait` | `30m` | a directory still changing after this long is scanned anyway |
| `WATCH_HTTP_ADDR` | `-http-addr` | `:9998` | listen address for `/healthz` and `/status` (stash uses 9999) |
| `WATCH_LOG_LEVEL` | `-log-level` | `info` | `debug`, `info`, `warn` or `error` |
| `WATCH_LOG_FORMAT` | `-log-format` | `text` | `text` (logfmt) or `json`; logs go to stderr via slog |
| | `-ignore-path`, `-ignore-name` | | extra ignores (repeatable) |
| | `-version` | | print the version and exit |

A flag overrides its env var.

Library paths, stash's generated/cache/blobs paths (ignored) and the exclude
patterns come from stash's configuration. Stash skips a whole directory only
when it matches the video, audio and image excludes at once; the audio list is
not in the GraphQL API, so a directory is left unwatched only in libraries
that exclude audio, for patterns in both the video and image lists.

## HTTP endpoints

`GET /healthz` answers `200 ok` once the watches are added and stash answered
the last configuration read, and `503` with the reason otherwise. It has no
age window: a read older than any probe period does not make it fail.
Reads happen every `WATCH_CONFIG_INTERVAL`, and every 10s after a failed
one, so it goes `503` up to one interval after stash goes down and back to
`200` within about 10s of stash answering again. Use it as a readiness or
startup probe; as a liveness probe it restarts the sidecar whenever stash
restarts.

`GET /status` returns JSON:

| Field | |
|---|---|
| `version`, `dryRun`, `healthy` | build, `WATCH_DRY_RUN`, and the `/healthz` verdict |
| `watchedDirs` | directories with a watch |
| `pendingBatches` | directories and files waiting: still settling, or ready and queued for the next scan |
| `queuedPaths` | the ready directories and files queued for the next scan |
| `queuedVerify` | the directories queued to be checked for deleted files |
| `inFlight` | the job of ours stash is running (`kind`, `id`, `paths`, `started`), or null |
| `lastScan`, `lastIdentify`, `lastVerify`, `lastPurge` | how the last job of each kind ended (`at`, `job`, `paths`, `status`), or null; `status` is stash's job status, `GONE` (left stash's job list unseen) or `DRY_RUN` |
| `lastError` | the latest error (`at`, `source`, `message`) from stash, a job or the watches, or null |
| `stash` | `reachable`, `lastContact`, `lastError` of the configuration reads |
| `watch` | the engine: roots, watched and pending counts, event count, watch-limit flag, its last error |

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
and `make it` against the stash binary from `ghcr.io/stashcoder42/stash:latest`
(the fork's stashcoder42-main), so a schema change there fails CI. When both
pass, on `main` it pushes `ghcr.io/stashcoder42/stash-watcher:sha-<7>` and `:latest`.
