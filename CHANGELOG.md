# Changelog

## Unreleased

### Added

- A runnable example that reads a paginated HTTP API with retries.

## 2.1.0 (2026-12-23)

### Added

- `isolateBadRecords` option for `load`, which splits a failed batch to set aside only the records that cause the failure.

## 2.0.0 (2026-12-22)

See [MIGRATION.md](MIGRATION.md) for how to update version 1 code.

### Changed (breaking)

- Records stream through the pipeline one at a time instead of being held in memory together.
- `load` receives records in batches, 100 at a time unless you set `batchSize`.
- Transforms can change the record type, and TypeScript checks each step against the one before it.
- Steps must be added in order, and each returns a new pipeline.
- `result.data` and the `extract` and `transform` events are gone.
- Only `etlkit` itself can be imported, not files inside it such as `etlkit/dist/pipeline`.
- `stats.errors` is replaced by `stats.failed`, the number of records given to `onBadRecord`.

### Added

- A runnable example that loads a messy CSV file into SQLite.
- `filter` and `pipe` steps.
- Retries with increasing waits, and timeouts, for `transform`, `filter` and `load`.
- A `retry` function for requests inside `extract`.
- `onBadRecord` and `maxBadRecords`, to set broken records aside instead of stopping the run.
- `failedStep` in results and `error` events.
- Sources are closed properly when a run fails or stops early.

## 1.0.1 (2026-12-22)

### Fixed

- A listener that throws no longer marks a successful run as failed or makes `run()` reject.
- Rejections from async listeners are caught instead of becoming unhandled rejections.
- The failure log message now says which step failed.
- The README quick start compiles in strict TypeScript, and the context example no longer relies on a counter that was overwritten.

## 1.0.0 (2026-06-05)

- Initial release.
