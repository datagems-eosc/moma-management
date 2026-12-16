# Changelog

### Breaking Changes

### New Features

### Bug Fixes

- Evaluations: `POST /aps/{id}/evaluations` stored nothing and answered 500 against a real Neo4j. The node's `type` and `executionId` reached the driver as an enum and a UUID, and the AP read back to append the Evaluation could not be stored again (its edges were never validated). Both are fixed; a storage test now runs the endpoint's path against Neo4j.
- APs, with authorization on: the access checks looked up the datasets of the *operators* an `input` edge points to, instead of the data it comes from. `POST /aps/` answered 404 "Referenced input dataset(s) not found" for every AP with an input, admins included, even when its only input is a ResultType passed between two operators (such as text2sql: NLQ, then SQL); `GET` and `DELETE /aps/{id}` and the evaluation endpoints answered 404 for every stored AP with inputs. They now check the datasets of the data the AP reads, as the create validation already did.
- APs: reading an AP whose operators exchange a value through a ResultType node (any chain, such as a saved composition) lost that node's `input` and `output` edges: `GET /aps/{id}` answered 500 (the AP failed its own connectivity check) and the AP list returned it without them. The edges and their mappings are read back now.

### Performance
