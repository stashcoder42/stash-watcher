# stash-watcher

A sidecar that watches a [stash](https://github.com/stashapp/stash) library for
file changes and asks stash to scan the changed directories. It talks to stash
only over GraphQL (`metadataScan`, `metadataIdentify`, `verifyPaths`,
`purgeMissing`) and runs as a second container in the stash pod.

It replaces the in-core watcher on the fork branch `stashcoder42/file-watcher`,
which over-scans. Upstream declined an in-core watcher (stashapp/stash#6299),
and stash plugins cannot run as services (stashapp/stash#5118).

Status: skeleton. The watcher, write-settle batching, scan scheduling and
`/healthz` + `/status` arrive in later tickets.

## Design

The design lives in the epic `stash-watcher` (697d3bc) in the git-issues
tracker of the stashcoder42 stash fork, with the over-scan research in that
repo's `notes/file-watcher-upstream.md`.

## Build

    make vet test lint   # gates
    make build           # static binary in bin/
    make docker          # local image, runs as uid 1000

CI (`.github/workflows/ci.yml`) runs vet, `go test -race` and golangci-lint,
then on `main` pushes `ghcr.io/stashcoder42/stash-watcher:sha-<7>` and `:latest`.
