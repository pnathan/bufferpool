# AGENTS.md

Guidance for AI agents working on this repository.

## Project Overview

Multi-language buffer pool implementations. Rust is the reference implementation;
Go, Python, and Common Lisp are targets for high-performance ports.

## CI Gates (MUST PASS)

All changes to the Rust code must pass these gates before merging:

```sh
cd rust
cargo clippy --all-targets --all-features -- -D warnings
cargo test
cargo fmt --all -- --check
```

These correspond to the GitHub Actions workflows in `.github/workflows/`:
- `clippy.yml` — Clippy with `-D warnings`
- `test.yml` — `cargo test` and `cargo test --all-features`
- `fmt.yml` — `cargo fmt --check`

## Repository Structure

- `rust/` — Reference implementation (Cargo workspace)
  - `rust/src/framepool/` — Frame storage backends (MemPool, DiskPool, FileBackend)
  - `rust/src/bufferpool/` — BufferPool, eviction strategies, SlabMapper
  - `rust/src/unique_stack/` — LRU tracking data structure
- `go/` — Go implementation (has known correctness issues)
- `bufferpool.py` / `test_bufferpool.py` — Python prototype
- `readme.org` / `README.md` — Project documentation

## Known Issues

See GitHub issues #10-#18 for known defects in the Rust implementation.
High-severity issues are being fixed via individual PRs.

## Commit Conventions

- One PR per issue/fix
- Include `Closes #N` in the PR body to auto-close issues
- Run all CI gates locally before pushing
