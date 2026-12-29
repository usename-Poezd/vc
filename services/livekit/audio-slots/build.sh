#!/bin/sh
set -eu
dir=$(dirname "$0")
git apply --no-index --unidiff-zero "$dir/audio-slots.patch"
cp "$dir"/rtc/*.go "$dir"/tests/*_test.go pkg/rtc/
