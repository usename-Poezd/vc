#!/bin/sh
set -eu
cd "$(dirname "$0")"
root=$PWD
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export GOTOOLCHAIN=${GOTOOLCHAIN:-go1.26.12}
sdk=github.com/livekit/server-sdk-go/v2
module=$sdk@v2.20.1
sum='h1:JqpwZ5wWEHvmamwxQ9Geau34+LfR/oiQDBpfP6+pKd8='
cd "$work"
go mod download -json "$module" >source.json || {
    cat source.json >&2
    exit 1
}
grep -Fq "\"Sum\": \"$sum\"" source.json || {
    echo 'LiveKit SDK source checksum mismatch' >&2
    exit 1
}
cp -R "$(go env GOMODCACHE)/$module" sdk
chmod -R u+w sdk
cd sdk
for patch in livekit livekit-header-extensions livekit-relay-track-info; do
    git apply --no-index "$root/patches/$patch.patch"
done
cd "$root"
cp go.mod "$work/bridge.mod"
cp go.sum "$work/bridge.sum"
go mod edit -modfile="$work/bridge.mod" -replace="$sdk=$work/sdk"
export GOFLAGS="${GOFLAGS:-} -modfile=$work/bridge.mod -mod=readonly"
go "$@"
