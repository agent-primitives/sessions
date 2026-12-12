---
category: Security
---

- Hash-chain failures now require host-owned verification provenance before mapping to `DATA_LOSS`,
  preventing Runtime, harness and executor diagnostics that wrap the exported tamper sentinel from
  being returned to clients. Genuine verification failures use fixed host-owned response text.
