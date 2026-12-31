#!/bin/sh
# Патчи применяем только к временной копии, не к общему кэшу Go.
set -eu
cd "$(dirname "$0")"
root=$PWD
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export GOTOOLCHAIN=${GOTOOLCHAIN:-go1.26.12}
# v1.14.1, коммит 8a74bad9688b94282ffb8f511a1f6645738886d1
module=github.com/livekit/livekit-server@v1.14.1
sum='h1:UuU2WK68ponc0LPBgeTQtwX1clbmyeSHFevI3Dm9ffM='
cd "$work"
go mod download -json "$module" >source.json || {
    cat source.json >&2
    exit 1
}
grep -Fq "\"Sum\": \"$sum\"" source.json || {
    echo 'LiveKit source checksum mismatch' >&2
    exit 1
}
cp -R "$(go env GOMODCACHE)/$module" server
chmod -R u+w server
cd server
for feature in shared audio-slots vp9-relay dd-padding bridge-metrics room-control; do
    sh "$root/$feature/build.sh"
done
export GOFLAGS="${GOFLAGS:-} -mod=readonly"
go "$@"
