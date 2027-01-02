#!/bin/sh
set -eu
cd "$(dirname "$0")"
root=$PWD
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export GOTOOLCHAIN=${GOTOOLCHAIN:-go1.26.12}
sdk=github.com/livekit/server-sdk-go/v2
module=$sdk@v2.16.0
sum='h1:xbr6PLprgasruzEk4Qv2sHVcK6r+cebUvaHxeE4UsZs='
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
(cd sdk && git apply --no-index "$root/patches/livekit.patch")
cd "$root"
cp go.mod "$work/bridge.mod"
cp go.sum "$work/bridge.sum"
go mod edit -modfile="$work/bridge.mod" -replace="$sdk=$work/sdk"
export GOFLAGS="${GOFLAGS:-} -modfile=$work/bridge.mod -mod=readonly"
go "$@"
