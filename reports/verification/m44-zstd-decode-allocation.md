# M44 — Zstd block decode allocation disposition

## Pinned scope

This review is against Praxor `main` at `022406c762da89f7221490c0ba5c323c2953dfb6` (2026-12-03). No source code was changed. The source locator still exists at `src/io/compression.rs:16` (the issue's `:17` was one line off): `decode_block` dispatches Zstd input to `zstd::bulk::decompress(bytes, 128 * 1024 * 1024)`.

The audit phrase “Zstd decompression allows 128MB allocation” is directionally reproducible at this generic accelerator boundary, but the claim is not true as a statement that every decode allocates 128 MB. The argument is `134217728` bytes (128 MiB), not 128,000,000 bytes. Praxor enables zstd's `experimental` feature (`cargo tree --locked -e features -i zstd`), so in locked zstd `0.13.3` the call first uses `Decompressor::upper_bound(data)` when available and chooses `min(upper_bound.unwrap_or(capacity), capacity)`. It then constructs `Vec::with_capacity` at that size. The locked crate implementation is `~/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/zstd-0.13.3/src/bulk/decompressor.rs:96-109,125-143`; the public API docs at `src/bulk/mod.rs:50-55` state that capacity is the maximum decompressed output size. Thus 128 MiB is both an output cap and a possible eager reservation when the computed bound is unavailable or at least that large—not a guarantee that every small input requests 128 MiB.

There is a distinct, bounded segment path at `src/segments/codec.rs:145-184`, introduced by Praxor commit `b4c7991b92d146763ed0adc61602af5c59c9678d`. It checks the Zstd frame content size against the outer segment block length when present, streams through a fixed 8192-byte stack buffer, permits at most one byte beyond the declared outer length to detect overflow, and grows output only as decoded bytes arrive up to `expected`. That path does not call `src/io/compression.rs::decode_block`; it is not evidence that the generic accelerator boundary is bounded the same way.

The source line at `src/io/compression.rs:16` is present in the pinned current source and is blamed to the repository initialization commit `ab21f055c2fefa15a8c9edad3ba42884cfd6fe86`. The historical audit citation available in #164 is `Astraive/poiesis FULL_AUDIT_REPORT.md:L211 §Praxor Engine (M36–M50), audit M44`, SHA-256 `194A32648A22CBC14227A50533C78BEBC09CAB9151C5B0F5F390412C6FC4C577`; the historical report/source revision was not independently available to this review, so no historical before-state or allocation measurement is claimed.

## Focused evidence

- Minimal existing fixture: the 32-byte input `b"praxis-cpu-accelerator-roundtrip"`, passed through the existing CPU accelerator roundtrip test (which encodes and decodes Zstd along with the other codecs).
- Command: `CARGO_TARGET_DIR=/tmp/praxor-target-m0 CARGO_BUILD_JOBS=2 cargo test --locked --test accel_cpu cpu_accelerator_roundtrips_blocks -- --exact`
- Expected: decoding the Zstd-encoded fixture returns the original 32 bytes.
- Observed: `1 passed; 0 failed; 2 filtered out` on the pinned source. This validates the ordinary roundtrip, not the allocator behavior.
- Direct allocation evidence is the locked zstd implementation above: selected capacity is passed to `Vec::with_capacity` before decoding. No runtime allocator instrumentation, adversarial unknown-bound frame, or exact observed allocation count was run. Consequently the report does not claim that this small test fixture itself requested 128 MiB, nor claim a measured 128 MiB allocation.

## Disposition and remaining boundary

The generic Zstd decoder's fixed 128 MiB ceiling and preallocation strategy remain current; the separate segment decoder has a stricter outer-length boundary. A focused implementation follow-up is [#836](https://github.com/Astraive/praxor/issues/836), dependent on the canonical owner prerequisite [POI-DEP-F955C6EA-006](https://github.com/Astraive/poiesis/issues/70). It asks the owner to settle generic accelerator output/memory semantics and then add a regression, rather than reusing the segment policy without authorization. No additional fix issue was found before opening #836. #164 remains open with its existing dependency and parent relationships unchanged.

## Acceptance criteria evidence

1. **Pinned disposition:** current source commit, locked API and feature configuration, focused roundtrip command/result, and limitations are recorded above. The generic boundary is still present; the segment-specific decoder is a distinct bounded implementation.
2. **Owning follow-up:** #836 tracks the generic decoder policy/regression and names [POI-DEP-F955C6EA-006](https://github.com/Astraive/poiesis/issues/70) as the canonical prerequisite; this report distinguishes it from the segment path and does not claim a fix or measured allocator result.
