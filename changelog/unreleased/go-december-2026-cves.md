---
category: Security
---

- Update Go toolchains to 1.26.12 and 1.27.5 and `golang.org/x/net` to 0.64.0, fixing
  GO-2026-7037, GO-2026-7038, GO-2026-7039, GO-2026-7049, GO-2026-7051 and GO-2026-7052 in the
  standard library and HTTP/2 dependencies used by the host, integrations and examples. Release,
  conformance and demo builds also compile `ko` from an immutable upstream revision with the patched
  `x/net`. Release builds compile GoReleaser with that same patched ko dependency graph rather than
  using the vulnerable libraries in its released binary.
