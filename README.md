# bufferpool

High-performance buffer pool implementations in multiple languages, designed around prior experiences with "larger than memory" problems: data analysis, append-only databases, etc.

## Goal

High-performance buffer pool implementations in **Go**, **Python**, and **Common Lisp**. Rust serves as the reference implementation for correctness and performance characteristics.

## Implementations

| Language | Role | Status |
|----------|------|--------|
| **Rust** | Reference implementation | Most complete. `Arc<T>` copy-on-write, pluggable eviction, `MemPool`/`DiskPool` backends, iterator support, benchmarking |
| **Python** | Target: high-performance | Prototype for testing ideas. Pure stdlib, no third-party dependencies |
| **Go** | Target: high-performance | Has correctness issues that need addressing |
| **Common Lisp** | Target: high-performance | Early experimental implementation on `issue-2-common-lisp` branch |

## Rust (Reference Implementation)

The Rust implementation is the most complete and serves as the reference for correctness and performance.

### Features

- **Flexible storage backends**: Memory-based (`MemPool`) and disk-based (`DiskPool`) frame pools
- **Pluggable eviction strategies**: Bottom (LRU) and random eviction algorithms
- **Copy-on-write semantics**: Efficient data sharing with `Arc`-based memory management
- **Thread safety**: Safe concurrent access with proper synchronization
- **Iterator support**: Transparent caching during iteration
- **Comprehensive testing**: Integration tests with forced cache evictions and benchmarking

### Quick Start

```rust
use std::sync::Arc;
use bufferpool::bufferpool::BufferPool;
use bufferpool::framepool::{MemPool, FramePool};

// Create a memory-based frame pool
let mut frame_pool = MemPool::new();
frame_pool.resize(100).unwrap();

// Initialize with data
for i in 0..10 {
    let data = Arc::new(format!("Item {}", i));
    frame_pool.put_frame(i, data).unwrap();
}

// Create a buffer pool with 3 slots using bottom eviction
let mut buffer_pool = BufferPool::new(
    3,
    &mut frame_pool,
    bufferpool::bufferpool::bottom_evictor
);

// Access pages - caching and eviction happen transparently
for i in 0..5 {
    if let Some(page) = buffer_pool.get_page(i) {
        println!("Page {}: {}", i, page.data());
    }
}
```

### Building and Testing

```sh
cd rust
cargo build
cargo test
cargo clippy --all-targets --all-features
cargo fmt --all -- --check
```

### Benchmarking

```sh
cd rust
cargo run --bin benchmark_runner
cargo bench
```

## Python

Target: high-performance. Currently a prototype for testing ideas. Pure stdlib, no third-party dependencies.

```sh
python3 -m unittest test_bufferpool.py -v
```

## Go

Target: high-performance. The current implementation has correctness issues that need to be addressed. See `go/src/bufferpool/`.

## Common Lisp

Target: high-performance. An early experimental implementation exists on the `issue-2-common-lisp` branch.

## CI/CD

GitHub Actions run on every push and pull request:

- **Test**: `cargo test` on stable Rust
- **Clippy**: `cargo clippy --all-targets --all-features -- -D warnings`
- **Format**: `cargo fmt --all -- --check`

## License

(C) Affero GPL v 3.0 - https://www.gnu.org/licenses/agpl-3.0.en.html

This means, in short, you MUST share all source code this is linked or associated with.

Contact me if you want to use it commercially: paul@nathan.house

## References

- [CMU 15-445: Buffer Pool Notes](https://15445.courses.cs.cmu.edu/fall2020/notes/05-bufferpool.pdf)
