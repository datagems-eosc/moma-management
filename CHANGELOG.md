# Changelog

### Breaking Changes

- Datasets: the `sc:Dataset` properties of #31 follow schema.org. `contentSizeBytes` is now `size` (still a number of bytes, read from the profile's `size.value`) and `encodingFormats` is now `encodingFormat`. `GET /datasets?properties=contentSizeBytes` or `properties=encodingFormats` is rejected with a 422. Values already stored under the old names are not moved by MoMa: the profiler's backfill rewrites them.

### New Features

- Datasets: `GET /datasets` sorts by size with `orderBy=size`. Datasets without a size come last, in both directions.

### Bug Fixes

### Performance
