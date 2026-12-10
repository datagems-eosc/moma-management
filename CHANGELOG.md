# Changelog

### Breaking Changes

### New Features

### Bug Fixes

- Evaluations: `POST /aps/{id}/evaluations` stored nothing and answered 500 against a real Neo4j. The node's `type` and `executionId` reached the driver as an enum and a UUID, and the AP read back to append the Evaluation could not be stored again (its edges were never validated). Both are fixed; a storage test now runs the endpoint's path against Neo4j.

### Performance
