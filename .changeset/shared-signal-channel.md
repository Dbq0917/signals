---
"@preact/signals-core": minor
---

Add `sharedSignal` and `SharedChannel` for generation-ordered state sync between the main thread and Workers. Writes carry a node id and monotonic generation with a retained record, stale generations are dropped, out-of-order frames are flushed in order, duplicate remote frames never re-run subscribers, and new contexts bootstrap from versioned snapshots that also read legacy formats.
