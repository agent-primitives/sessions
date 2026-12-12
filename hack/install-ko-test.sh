#!/usr/bin/env bash
set -euo pipefail

bin="$(mktemp -d)"
trap 'rm -rf "${bin}"' EXIT

GOBIN="${bin}" hack/install-ko.sh
metadata="$(go version -m "${bin}/ko")"
grep -q "go1.27.5" <<<"${metadata}"
grep -q $'\tdep\tgolang.org/x/net\tv0.64.0\t' <<<"${metadata}"
