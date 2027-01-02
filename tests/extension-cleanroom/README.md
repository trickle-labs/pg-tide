# Extension clean room

This harness is the authoritative PostgreSQL extension test environment for
v0.48.0. It builds a PostgreSQL 18.0 Bookworm image with Rust 1.97.1 and
`cargo-pgrx` 0.18.0, then runs the complete `pg-tide-ext` suite as the
non-root `pgtide` user.

Run it locally with:

```bash
just test-extension-clean
```

Docker is required. The command exits non-zero when Docker is unavailable,
when the image cannot be built, or when any extension test fails. A run writes
`target/extension-cleanroom/result.json`, the complete test log, the test
listing, version metadata, and any PostgreSQL logs found by pgrx. The result
records the source commit, exact changed/added/untracked paths before the image
build and after each stage, image ID, generated output path, command, first
failure, and skipped-test count. The required-test gate rejects unknown, dirty,
or commit-mismatched source provenance. Ignored build output is listed as an
artifact and does not count as a source modification. It never retries a test.
The runner disables Python bytecode output before importing the manifest helper;
that import had created an untracked `scripts/__pycache__/` path before the
checkout snapshot and set `environment.dirty` to true.

The Docker build context excludes Git metadata and `target/`; no sibling
checkout or developer PostgreSQL installation is visible to the container.
The image tag is versioned in `environment.toml`; the result records the
content-addressed local image ID used for that run.
