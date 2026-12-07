---
"@preact/signals-core": patch
---

Cache model action wrapping plans by object shape so repeated model construction doesn't re-walk the same descriptors or recreate prototype action wrappers.
