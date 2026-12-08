# C22 — current IVF routing evidence

Issue: [PRX-AUD-C22 #153](https://github.com/Astraive/praxor/issues/153)  
Evidence revision: `e8a1a521c72edb63dce6cba44ada22c976e8c3b3` (`origin/main` at branch sync, verified 2026-12-09; previous pin `022406c762da89f7221490c0ba5c323c2953dfb6`)  
Disposition: **source-level skew demonstrated; quality contract and user-visible impact remain unresolved**.

## Current source owner

The current implementation is [`src/index/ivf.rs`](https://github.com/Astraive/praxor/blob/e8a1a521c72edb63dce6cba44ada22c976e8c3b3/src/index/ivf.rs#L17-L83). The `ivf.rs` blob is unchanged at the new pin (`e9027eaecaee00022a450d010b511a88a59309bf`); `route` remains at L79-82. `insert` rejects a vector whose length differs from the configured dimension, then stores it in the list returned by private `route`. `route` reads only `vector.first()`, converts that `f32` to its IEEE-754 bits, casts to `usize`, and takes the remainder modulo the number of lists. `IvfFlatIndex::new` clamps the list count to at least one.

There is no centroid/training step, no comparison of the vector against centroids, and no use of later vector coordinates in list assignment. The source has no comment or contract explaining whether this is an intentional hash/projection or a placeholder. The route is private; the public API does not expose per-list counts.

## Minimal source-derived example

**[INFERENCE — exact arithmetic derived from the pinned source; not executed as Rust]**

```text
index = IvfFlatIndex::new(dimension=2, list_count=4)
insert RecordId(1), [0.0, 0.0]
insert RecordId(2), [1.0, 1.0]
insert RecordId(3), [2.0, 2.0]
```

The first-coordinate `f32` bit patterns are `0x00000000`, `0x3f800000`, and `0x40000000`. Each is divisible by four, so the source formula gives route indices `[0, 0, 0]` and the four-list histogram `[3, 0, 0, 0]`. This is a concrete skew case; it does not establish a representative-workload skew percentage or latency impact. The inputs satisfy the configured dimension check.

`search_exact([0.0, 0.0], 3)` is likewise **[INFERENCE — source-derived, not executed]**:

```text
[(RecordId(1), 0.0), (RecordId(2), 2.0), (RecordId(3), 8.0)]
```

`search_exact_by` flattens every list, scores every entry using [`squared_l2_distance`](https://github.com/Astraive/praxor/blob/e8a1a521c72edb63dce6cba44ada22c976e8c3b3/src/accel/gpu/kernels.rs#L1-L15), sorts by score, and truncates. Thus the observed source supports a routing-imbalance concern, but **does not demonstrate search recall/correctness loss in the current exact-search API**. No approximate/probe-limited search method exists on `IvfFlatIndex` in this source.

## API, callers, and existing tests

`IvfFlatIndex` is re-exported from the crate root (`src/lib.rs:71-78`). It offers exact, exact-filtered, and predicate-filtered searches. A repository-wide source search found no internal production caller of this type beyond its module/export; the direct users are the two integration tests and `benches/vector/ivf_search_bench.rs`. The separate `VectorStrategy` enum in `src/index/vector_query.rs` contains only `Flat` and `Hnsw`; the query planner's `hnsw_or_ivf` label is not an implementation callsite.

`tests/vector/ivf_test.rs` covers nearest-vector ranking and deterministic filtering. It does not inspect list occupancy or define a distribution, quality, or recall expectation. The exact-search benchmark also does not report a list histogram. At branch sync, the local `vector_ivf` rerun (below) proved ranking/filtering only; no benchmark or runtime reproduction of the source-derived fixture was performed.

## Contract and native tracking

- [PRX-F09-013 #574](https://github.com/Astraive/praxor/issues/574) is the open draft owner task for the IVF contract, including dimensions, metric, exact-versus-approximate guarantees, filtering, provenance, and limits. It is not an approved routing specification; native blockers are Poiesis #55 and #98.
- [PRX-VEC-03 #738](https://github.com/Astraive/praxor/issues/738) is the open measurement task that already plans a shared-first-coordinate histogram and exact-top-10 fixture. Its “all-coordinate hash” statement conflicts with the pinned implementation above and is not an approved contract; native blockers are #507 and #508. Reuse its fixture/evidence rather than duplicate a test.
- GitHub native edges were checked: #153 is a sub-issue of #107 and is blocked by Poiesis #69. C22-specific follow-up [#854](https://github.com/Astraive/praxor/issues/854) is a native child of #153, blocked by #69 and #574. The follow-up links the existing contract and measurement work instead of proposing routing semantics.

The hosted C22 source note is [issue comment 7375630758](https://github.com/Astraive/praxor/issues/153#issuecomment-7375630758). The original audit claim alone is not treated as a metric or proof of correctness loss. C22 must remain open until its owner accepts the source disposition and the IVF contract/oracle is approved; any algorithm change needs a separately scoped implementation task after that decision.

## Verification status and limits

- At branch sync, local `origin/main` resolved to `e8a1a521c72edb63dce6cba44ada22c976e8c3b3`; the merge commit syncing it into this branch is `4e24500e16771570de6eac5dcee5e5632ef97f1c`. The previous pin was `022406c762da89f7221490c0ba5c323c2953dfb6`; `src/index/ivf.rs` is blob-identical between the two pins.
- Source, API, existing tests/benchmark, and native issue relationships were inspected. The example's bit patterns and scores are source-derived calculations, not Rust output.
- **Rust tests/builds/benchmarks:** local reruns at `4e24500e16771570de6eac5dcee5e5632ef97f1c`: `cargo test --locked --jobs 2 --test vector_ivf` passed (2 passed); `cargo fmt --check` passed. These prove ranking/filtering only, not routing distribution; no runtime reproduction of the fixture and no benchmark claim is made.
- **Local governance:** `python scripts/governance.py check --base e8a1a521c72edb63dce6cba44ada22c976e8c3b3 --head HEAD` passed at `4e24500e16771570de6eac5dcee5e5632ef97f1c`; `python scripts/governance.py self-test` passed (8 tests). These checks validate repository documentation/commit policy, not IVF behavior.
- **Hosted CI:** exact-head CI pending at refresh time — see PR checks; no CI result is claimed in this file.
- **Independent review and issue-owner acceptance:** pending for the synced head.

## Delivery checklist

- [x] Pin current source and preserve exact source-derived route/search example with inference status.
- [x] State exact-search no-loss scope and limits; make no quality/recall guarantee.
- [x] Verify parent, blocker, and #854 native relationships; link existing #574/#738 owners.
- [ ] C22 owner acceptance of this bounded disposition.
- [ ] Approved IVF routing/quality contract and independent oracle.
- [ ] Execute/reuse #738's histogram and exact-top-10 verification after prerequisites; record an actual pinned runtime result.
- [ ] Independent review and hosted required checks before any issue closure.
