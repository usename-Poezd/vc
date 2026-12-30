#!/bin/sh
set -eu
dir=$(dirname "$0")
git apply --no-index --unidiff-zero "$dir/bridge-metrics.patch"
for pkg in routing service rtc telemetry telemetry/prometheus sfu/rtpstats; do
    for src in "$dir/$pkg"/vc_bridge*.go; do
        dst="pkg/$pkg/${src##*/}"
        if [ -e "$dst" ] || [ -L "$dst" ]; then
            echo "bridge-metrics: file already exists: $dst" >&2
            exit 1
        fi
        cp "$src" "pkg/$pkg/"
    done
done
