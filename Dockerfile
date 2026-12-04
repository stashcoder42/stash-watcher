# syntax=docker/dockerfile:1
FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod ./
RUN go mod download
COPY . .
ARG VERSION=dev
ARG COMMIT=unknown
RUN CGO_ENABLED=0 go build -trimpath \
      -ldflags "-s -w -X github.com/stashcoder42/stash-watcher/internal/version.Version=${VERSION} -X github.com/stashcoder42/stash-watcher/internal/version.Commit=${COMMIT}" \
      -o /out/stash-watcher ./cmd/stash-watcher

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/stash-watcher /usr/local/bin/stash-watcher
# uid/gid 1000 matches the stash container in the stash-0 pod.
USER 1000:1000
ENTRYPOINT ["/usr/local/bin/stash-watcher"]
