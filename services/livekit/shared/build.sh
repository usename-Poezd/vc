#!/bin/sh
set -eu
dir=$(dirname "$0")
cp "$dir/identity.go" pkg/rtc/
