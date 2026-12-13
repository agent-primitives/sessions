#!/usr/bin/env bash
set -euo pipefail

# GoReleaser invokes ko as a library, so its binary must carry the same patched ko dependency graph.
readonly GORELEASER_VERSION=v2.20.6
readonly GORELEASER_COMMIT=2d96a9c89438b9655b82562b95d986f40caee54c
readonly KO_VERSION=v0.19.2-0.20261202214604-c207c9c16be4
readonly X_NET_VERSION=v0.64.0
readonly GOTOOLCHAIN=go1.27.5
export GOTOOLCHAIN

work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT

module="$(go env GOMODCACHE)/github.com/goreleaser/goreleaser/v2@${GORELEASER_VERSION}"
(cd "${work}" && GOWORK=off go mod download "github.com/goreleaser/goreleaser/v2@${GORELEASER_VERSION}")
cp -R "${module}/." "${work}/"
chmod -R u+w "${work}"
(
	cd "${work}"
	export GOWORK=off
	go mod edit \
		-require="github.com/google/ko@${KO_VERSION}" \
		-require="golang.org/x/net@${X_NET_VERSION}"
	go mod download
	go install -mod=mod -ldflags="-s -w -X main.version=${GORELEASER_VERSION#v} -X main.commit=${GORELEASER_COMMIT} -X main.builtBy=sessions" .
)

bin="$(go env GOBIN)"
if [[ -z "${bin}" ]]; then
	bin="$(go env GOPATH)/bin"
fi
metadata="$(go version -m "${bin}/goreleaser")"
test "${metadata%%$'\n'*}" = "${bin}/goreleaser: ${GOTOOLCHAIN}"
grep -q $'\tdep\tgithub.com/google/ko\t'"${KO_VERSION}"$'\t' <<<"${metadata}"
grep -q $'\tdep\tgolang.org/x/net\t'"${X_NET_VERSION}"$'\t' <<<"${metadata}"
version="$("${bin}/goreleaser" --version)"
grep -q "GitVersion: *${GORELEASER_VERSION#v}" <<<"${version}"
grep -q "GitCommit: *${GORELEASER_COMMIT}" <<<"${version}"
