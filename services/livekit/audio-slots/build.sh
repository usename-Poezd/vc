#!/bin/sh
set -eu
dir=$(dirname "$0")
git apply --no-index --unidiff-zero "$dir/audio-slots.patch"
mkdir -p pkg/audio
cp "$dir"/audio/*.go pkg/audio/
cp "$dir"/rtc/*.go pkg/rtc/
