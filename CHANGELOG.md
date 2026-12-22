# Changelog

## 1.0.1

### Fixed

- A listener that throws no longer marks a successful run as failed or makes `run()` reject.
- Rejections from async listeners are caught instead of becoming unhandled rejections.
- The failure log message now says which step failed.
- The README quick start compiles in strict TypeScript, and the context example no longer relies on a counter that was overwritten.

## 1.0.0

- Initial release.
