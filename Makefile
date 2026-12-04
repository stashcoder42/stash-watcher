COMMIT  ?= $(shell git rev-parse --short=7 HEAD 2>/dev/null || echo unknown)
VERSION ?= dev
LDFLAGS := -s -w \
	-X github.com/stashcoder42/stash-watcher/internal/version.Version=$(VERSION) \
	-X github.com/stashcoder42/stash-watcher/internal/version.Commit=$(COMMIT)

.PHONY: all build vet test lint it docker clean

all: vet test lint build

build:
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o bin/stash-watcher ./cmd/stash-watcher

vet:
	go vet ./...
	go vet -tags integration ./internal/it/

test:
	go test -race ./...

lint:
	golangci-lint run ./...

# Integration test against a scratch stash; needs STASH_BIN (a stash binary
# built from stashcoder42-main) and ffmpeg.
it:
	scripts/it.sh

docker:
	docker build --build-arg COMMIT=$(COMMIT) --build-arg VERSION=$(VERSION) -t stash-watcher:$(COMMIT) .

clean:
	rm -rf bin .it
