#!/bin/sh
# Build in a private module tree. Never patch the shared Go module cache.
set -eu
cd "$(dirname "$0")"
root=$PWD
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export GOTOOLCHAIN=${GOTOOLCHAIN:-go1.26.12}
# v1.14.1, commit 8a74bad9688b94282ffb8f511a1f6645738886d1
module=github.com/livekit/livekit-server@v1.14.1
sum='h1:UuU2WK68ponc0LPBgeTQtwX1clbmyeSHFevI3Dm9ffM='
cd "$work"
go mod download -json "$module" > source.json || { cat source.json >&2; exit 1; }
grep -Fq "\"Sum\": \"$sum\"" source.json || { echo 'LiveKit source checksum mismatch' >&2; exit 1; }
cp -R "$(go env GOMODCACHE)/$module" server
chmod -R u+w server
cd server
for patch in audio-slots room-control vp9-relay dd-padding; do
    git apply --no-index --unidiff-zero "$root/patches/$patch.patch"
done
for pkg in audio roomcontrol rtc service sfu sfu/videolayerselector sfu/datachannel; do
    mkdir -p "pkg/$pkg"
    cp "$root/$pkg/"*.go "pkg/$pkg/"
done
export GOFLAGS="${GOFLAGS:-} -mod=readonly"
go "$@"
