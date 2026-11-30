# Changelog

### Breaking Changes

### New Features

- Datasets: `GET /datasets` accepts `minSizeBytes` and `maxSizeBytes`, inclusive bounds in bytes on `contentSizeBytes`. A dataset without a size never matches them. With `mimeTypes`, this answers "datasets with PDF files under 100 MB": `?mimeTypes=application/pdf&maxSizeBytes=100000000`.

### Bug Fixes

### Performance
