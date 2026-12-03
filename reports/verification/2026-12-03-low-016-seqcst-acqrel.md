# LOW-016 snapshot ordering evidence — 2026-12-03

Disposition: **reproduced as a source-level ordering observation; no correctness regression or approved weaker-ordering contract established.** At the pinned current main, the five historical sequence-publication operations still use `Ordering::SeqCst`. This does not prove that `AcqRel` suffices or that the current behavior violates a contract. No production code or test was changed; no failing fixture was manufactured.

## Pinned baseline and ownership

- Repository: `Astraive/praxor`; `git ls-remote origin refs/heads/main` reported `022406c762da89f7221490c0ba5c323c2953dfb6`. The isolated worktree HEAD and `origin/main` matched that SHA before investigation.
- Historical source: #159 cites `Astraive/poiesis/FULL_AUDIT_REPORT.md:L295`, audit LOW-016, SHA-256 `194A32648A22CBC14227A50533C78BEBC09CAB9151C5B0F5F390412C6FC4C577`.
- Current owner: `src/memory/snapshot.rs::SnapshotManager` (re-exported by `src/memory/mod.rs`), called by the core engine in `src/engine/core/engine.rs`. The snapshot API provides published sequence views and RAII pins; issue #29 documents the separate process-local retained-record snapshot contract. No repository documentation establishes the required Rust atomic ordering for these counters.

## Observed source behavior

At `022406c762da89f7221490c0ba5c323c2953dfb6`, `src/memory/snapshot.rs` uses SeqCst in the five historical sequence-publication operations:

1. `next_sequence`: `reserved_sequence.fetch_add(1, ...)` (line 25).
2. `observe`: `reserved_sequence.fetch_max(sequence, ...)` (line 29).
3. `observe`: `latest_sequence.load(...)` before its update loop (line 30).
4. `observe`: `latest_sequence.compare_exchange(...)`, with SeqCst success and failure orderings (lines 32–36).
5. `snapshot`: `latest_sequence.load(...)` (line 46).

The same file also uses SeqCst for the separate `next_pin_id` counter in `try_pin` (lines 59 and 63) and in pin-exhaustion tests. That counter is outside the historical five sequence-operation claim. The code and current tests establish pin exhaustion and concurrent pin-ID uniqueness; they do not state an independent expected inter-thread publication ordering for `next_sequence`/`observe`/`snapshot` or establish that weakening any operation preserves it. No before/after result exists because no ordering change was made.

The historical observation is therefore present at the current source level, but the phrase “where AcqRel suffices” is not verified: there is no approved access/ordering contract or independent schedule oracle supporting that conclusion. Since `observe` participates in engine sequence publication and `snapshot` supplies reader views, changing orderings without that contract would be an unsupported semantic decision.

## Executed validation

Attempted from the isolated worktree at the pinned main SHA:

```text
cargo test --locked --jobs 2 --lib memory::snapshot::tests
```

Observed: exit 0; `3 passed; 0 failed; 0 ignored; 760 filtered out`. Dependency compilation preceded the test run. These existing tests cover pin exhaustion, concurrent pin-ID uniqueness and allocating engine routes; they do not independently establish the required ordering of sequence publication or that weaker ordering suffices. No benchmark or failing fixture is claimed.

## Follow-up and limits

Opened [#846, Specify snapshot atomic ordering contract](https://github.com/Astraive/praxor/issues/846) as a native child of #159 and blocked by upstream Poiesis #69. It asks for an approved ordering/ownership contract and independent concurrency oracles before any separate implementation task is considered. It does not assume that AcqRel is correct or authorize a source change.

LOW-016 acceptance remains open: this report neither proves a correctness failure nor establishes the proposed weaker ordering, and no fix/regression task is yet supportable. No before/after comparison applies because nothing was changed. The current source finding, focused passing baseline, absent contract, and required next gate are recorded explicitly; no temporary fixture or scratch file was retained. Production source and tests are unchanged.