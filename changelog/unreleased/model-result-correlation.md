---
category: Fixed
---

- Provider-result `OUTPUT` records for new model calls name the durable `MODEL_CALL` they answer, so
  replay and recovery do not reinterpret direct fallback output as provider success.
