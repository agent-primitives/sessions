#!/usr/bin/env bash
set -euo pipefail

# No released ko version contains the December 2026 x/net fixes yet. Build an immutable upstream
# revision under the repository's patched Go toolchain and override only x/net until ko releases it.
readonly KO_VERSION=v0.19.2-0.20261202214604-c207c9c16be4
readonly X_NET_VERSION=v0.64.0
readonly GOTOOLCHAIN=go1.27.5
export GOTOOLCHAIN

work="$(mktemp -d "${TMPDIR:-/tmp}/sessions-ko.XXXXXX")"
trap 'rm -rf "${work}"' EXIT

module="$(go env GOMODCACHE)/github.com/google/ko@${KO_VERSION}"
(cd "${work}" && GOWORK=off go mod download "github.com/google/ko@${KO_VERSION}")
cp -R "${module}/." "${work}/"
chmod -R u+w "${work}"
(
	cd "${work}"
	export GOWORK=off
	go mod edit -require="golang.org/x/net@${X_NET_VERSION}"
	go mod download
	go install -mod=mod .
)

bin="$(go env GOBIN)"
if [[ -z "${bin}" ]]; then
	bin="$(go env GOPATH)/bin"
fi
metadata="$(go version -m "${bin}/ko")"
test "${metadata%%$'\n'*}" = "${bin}/ko: ${GOTOOLCHAIN}"
grep -q $'\tdep\tgolang.org/x/net\tv0.64.0\t' <<<"${metadata}"
