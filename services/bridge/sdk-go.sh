#!/bin/sh
# Дополнения Go SDK v2.16.0: SDP DD, слои SVC и publisher без медиатреков.
# Не изменять общий кэш модулей: Recorder использует исходный SDK.
set -eu
cd "$(dirname "$0")"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
sdk=github.com/livekit/server-sdk-go/v2
go mod download "$sdk"
cp -R "$(go list -m -f '{{.Dir}}' "$sdk")" "$tmp/sdk"
chmod -R u+w "$tmp/sdk"
git -C "$tmp/sdk" apply --no-index -p0 < livekit.patch
cp go.mod "$tmp/bridge.mod"
cp go.sum "$tmp/bridge.sum"
go mod edit -modfile="$tmp/bridge.mod" -replace="$sdk=$tmp/sdk"
GOFLAGS="${GOFLAGS:-} -modfile=$tmp/bridge.mod" go "$@"
