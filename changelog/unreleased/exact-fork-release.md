---
category: Fixed
---

- Failed Substrate forks now attempt to release actors and fork tags by provider UID, without
  suspending the actor or deleting a replacement under the same name. Uncertain outcomes keep
  ownership evidence for reconciliation. Custom runtimes need `api.ResourceReleaseRuntime` for
  host-side fork rollback; it no longer calls `Stop`. `DeleteSession` still records intent only.
