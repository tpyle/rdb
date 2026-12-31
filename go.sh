#!/bin/sh
# Runs a command in the Go toolchain container, from the repository root.
# Usage: ./go.sh go test ./...    (set CGO=1 for -race)
cd "$(dirname "$0")" || exit 1
mkdir -p .tmp
exec podman run --rm -v "$PWD":/src:z -v gomodcache:/go/pkg/mod -v gobuildcache:/root/.cache/go-build \
	-w /src -e CGO_ENABLED="${CGO:-0}" -e GOTOOLCHAIN=auto -e TMPDIR=/src/.tmp -e GOFLAGS=-buildvcs=false \
	docker.io/library/golang:1.27 "$@"
