# Changelog

### Breaking Changes

### New Features

### Bug Fixes

- APs: reading an AP whose operators exchange a value through a ResultType node (any chain, such as a saved composition) lost that node's `input` and `output` edges: `GET /aps/{id}` answered 500 (the AP failed its own connectivity check) and the AP list returned it without them. The edges and their mappings are read back now.

### Performance
