#!/bin/sh
set -eu

# FlyButter runs workers inside an Alpine (musl) container, so every worker is
# built as a static linux/amd64 binary regardless of the build host.
export CGO_ENABLED=0 GOOS=linux GOARCH=amd64

cd "$(dirname "$0")/.."

build() {
	manifest_version=$(sed -n 's/.*"version":[[:space:]]*"\([^"]*\)".*/\1/p' "packages/$1/manifest.json" | head -n1)
	code_version=$(sed -n 's/^[[:space:]]*pluginVersion[[:space:]]*=[[:space:]]*"\([^"]*\)".*/\1/p' "cmd/$2/main.go" | head -n1)
	if [ -z "$manifest_version" ] || [ "$manifest_version" != "$code_version" ]; then
		printf '%s: manifest version %s, pluginVersion %s\n' "$1" "$manifest_version" "$code_version" >&2
		exit 1
	fi
	mkdir -p "packages/$1/bin"
	go build -trimpath -ldflags="-s -w" -o "packages/$1/bin/worker" "./cmd/$2"
	chmod 0755 "packages/$1/bin/worker"
	printf 'built %s %s\n' "$1" "$manifest_version"
}

build flow.script flow-script-plugin
