#!/bin/sh
set -eu
dir=$(dirname "$0")
git apply --no-index --unidiff-zero "$dir/vp9-relay.patch"
cp "$dir/vp9_relay_test.go" pkg/sfu/videolayerselector/
