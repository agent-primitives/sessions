---
category: Compatibility
---

- `routertls.Load` now refuses a client certificate whose spiffe URI SAN is not a valid SPIFFE ID,
  such as the opaque `spiffe:cluster.local/ns/x/sa/y` (no `//`), an uppercase scheme
  (`SPIFFE://...`), an uppercase trust domain or a trailing `/`, and names the SAN as written in the
  certificate in the error. Such a certificate was accepted before but could never match the
  router's allowlist, which is validated as SPIFFE IDs and matched exactly, so it failed at the
  first connection instead. A rotated certificate is checked the same way: the handshake is refused
  and the last good certificate's `SPIFFEID()` is kept.
