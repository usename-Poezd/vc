#!/bin/sh
set -eu
dir=$(dirname "$0")
git apply --no-index "$dir/room-control.patch"
cp "$dir"/rtc/*.go pkg/rtc/
cp -R "$dir/api/proto/generated" pkg/roomcontrol
