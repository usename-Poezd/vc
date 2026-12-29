#!/bin/sh
set -eu
dir=$(dirname "$0")
git apply --no-index --unidiff-zero "$dir/dd-padding.patch"
cp "$dir/dd_padding_test.go" pkg/sfu/
