# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased](https://github.com/zarrs/zarrs_zip/compare/v0.5.2...HEAD)

### Added
- Implement `Debug` for `ZipStorageAdapter`
- Add a `deflate` feature for DEFLATE-compressed entries

### Changed
- Bump `zarrs_storage` to 0.4.4

### Fixed
- Preserve earlier blocks when decompressing an entry and clamp oversized suffix reads

## [0.5.2](https://github.com/zarrs/zarrs_zip/releases/tag/v0.5.2) - 2026-06-10

### Fixed
- Build `docs.rs` docs with all features

## [0.5.1] - 2026-01-29

### Added
- Enable `doc_cfg` feature on `docs.rs`
- Add `zarrs` version compatibility matrix to documentation

## [0.5.0] - 2026-01-13

### Added
- Add async support
- Add `zip_array_write_read_async` example

### Changed
- Switch to the `rc-zip` crate internally from `zip`
- **Breaking**: Add `InvalidStoreKey` and `InvalidStorePrefix` errors to `ZipStorageAdapterCreateError`
  - These catch node names and symlinks

### Fixed
- Improve performance: support concurrent reading of multiple zip entries

## [0.4.0] - 2025-11-04

### Added
- Add trusted publishing

### Changed
- **Breaking**: bump MSRV to 1.86
- Move to new repository: https://github.com/zarrs/zarrs_zip
- Bump `zip` to 6.0.0

## [0.3.0] - 2025-09-18

### Changed
- **Breaking**: Bump `zarrs_storage` to 0.4.0

### Fixed
- Use `ZipFileSeek` instead of `ZipFile`, avoiding unnecessary reads

## [0.2.3] - 2025-06-19

## Changed
- Bump `zip` to 4.0.0

## [0.2.2] - 2025-05-16

## Changed
- Update URLs to point to new `zarrs` GitHub organisation
- Bump `zip` to 3.0.0

## [0.2.1] - 2025-04-26

## Changed
- Bump `itertools` to 0.14
- Bump `derive_more` to 2.0.0
- Bump `thiserror` to 2.0.12
- Bump `zarrs_storage` to 0.3.3

## [0.2.0] - 2024-11-15

### Changed
 - Bump `zarrs_storage` to 0.3.0-dev
 - **Breaking**: Bump MSRV to 1.77 (21 March, 2024)

## [0.1.0] - 2024-09-15

### Added
 - Split from the `zarrs_storage` crate

[0.5.1]: https://github.com/zarrs/zarrs_zip/releases/tag/v0.5.1
[0.5.0]: https://github.com/zarrs/zarrs_zip/releases/tag/v0.5.0
[0.4.0]: https://github.com/zarrs/zarrs_zip/releases/tag/v0.4.0
[0.3.0]: https://github.com/zarrs/zarrs/releases/tag/zarrs_zip-v0.3.0
[0.2.3]: https://github.com/zarrs/zarrs/releases/tag/zarrs_zip-v0.2.3
[0.2.2]: https://github.com/zarrs/zarrs/releases/tag/zarrs_zip-v0.2.2
[0.2.1]: https://github.com/zarrs/zarrs/releases/tag/zarrs_zip-v0.2.1
[0.2.0]: https://github.com/zarrs/zarrs/releases/tag/zarrs_zip-v0.2.0
[0.1.0]: https://github.com/zarrs/zarrs/releases/tag/zarrs_zip-v0.1.0
