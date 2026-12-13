#!/usr/bin/env bash
set -euo pipefail

bin="$(mktemp -d "${TMPDIR:-/tmp}/sessions-ko-test.XXXXXX")"
trap 'rm -rf "${bin}"' EXIT

worktree_state() {
	git status --porcelain=v1 --untracked-files=all
	git diff --no-ext-diff --binary HEAD --
}

before="$(worktree_state)"
GOBIN="${bin}" hack/install-ko.sh
after="$(worktree_state)"
test "${after}" = "${before}"

metadata="$(go version -m "${bin}/ko")"
grep -q "go1.27.5" <<<"${metadata}"
grep -q $'\tdep\tgolang.org/x/net\tv0.64.0\t' <<<"${metadata}"
