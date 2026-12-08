# LOW-016 snapshot ordering evidence — 2026-12-03

Disposition: **reproduced as a source-level ordering observation; no correctness regression or approved weaker-ordering contract established.** At the pinned current main, five historical sequence-counter operations still use `Ordering::SeqCst`: two reserve/advance the reservation watermark, one reads and one updates latest-sequence publication state, and one reads the latest-sequence snapshot. This does not prove that `AcqRel` suffices or that current behavior violates a contract. No production code or test was changed; no failing fixture was manufactured.

## Pinned baseline and ownership

- Repository: `Astraive/praxor`; at branch sync, `origin/main` resolved to `0ebd13563649af7db4ed7c3d5c3bef37f0b4f1ac`, synced into this branch by merge commit `994ad12780f6e422e12b98101fcdb763c16c8cdf`. The previous pin was `022406c762da89f7221490c0ba5c323c2953dfb6`; `src/memory/snapshot.rs` is blob-identical (`3f13272af62ee2aa3b01527b24b1be45c3f29273`) between the two pins, and the diff between them for that file is empty.
- Historical source: #159 cites `Astraive/poiesis/FULL_AUDIT_REPORT.md:L295`, audit LOW-016, SHA-256 `194A32648A22CBC14227A50533C78BEBC09CAB9151C5B0F5F390412C6FC4C577`.
- Current owner: `src/memory/snapshot.rs::SnapshotManager` (re-exported by `src/memory/mod.rs`), called by the core engine in `src/engine/core/engine.rs`. The snapshot API provides published sequence views and RAII pins; issue #29 documents the separate process-local retained-record snapshot contract. No repository documentation establishes the required Rust atomic ordering for these counters.

## Observed source behavior

At `0ebd13563649af7db4ed7c3d5c3bef37f0b4f1ac` (previous pin `022406c762da89f7221490c0ba5c323c2953dfb6`, blob-identical for this file), `src/memory/snapshot.rs` uses SeqCst in the five historical sequence-counter operations:

1. `next_sequence` reserves the next value: `reserved_sequence.fetch_add(1, ...)` (line 25).
2. `observe` advances the reservation watermark: `reserved_sequence.fetch_max(sequence, ...)` (line 29).
3. `observe` reads the latest-sequence publication state before its update loop: `latest_sequence.load(...)` (line 30).
4. `observe` publishes a higher latest sequence with `latest_sequence.compare_exchange(...)`, using SeqCst success and failure orderings (lines 32–36).
5. `snapshot` reads the latest sequence: `latest_sequence.load(...)` (line 46).

Thus the historical five include reservation and watermark operations as well as latest-sequence publication and reads; they are not five publication operations.

The same file also uses SeqCst for the separate `next_pin_id` counter in `try_pin` (lines 59 and 63) and in pin-exhaustion tests. That counter is outside the historical five sequence-counter operations. The code and current tests establish pin exhaustion and concurrent pin-ID uniqueness; they do not state an independent expected ordering between reservation/watermark operations and latest-sequence publication/reads, or establish that weakening any operation preserves it. No before/after result exists because no ordering change was made.

The historical observation is therefore present at the current source level, but the phrase “where AcqRel suffices” is not verified: there is no approved access/ordering contract or independent schedule oracle supporting that conclusion. `fetch_add` reserves sequence values, `fetch_max` advances the reservation watermark, `observe` updates latest-sequence publication state, and `snapshot` reads that state. Changing orderings across these roles without the contract would be an unsupported semantic decision.

## Executed validation

Attempted from the isolated worktree at the pinned main SHA:

```text
cargo test --locked --jobs 2 --lib memory::snapshot::tests
```

Observed at the original pin: exit 0; `3 passed; 0 failed; 0 ignored; 760 filtered out`. Dependency compilation preceded the test run. These existing tests cover pin exhaustion, concurrent pin-ID uniqueness and allocating engine routes; they do not independently establish ordering requirements for reservation/watermark operations or latest-sequence publication/reads, nor that weaker ordering suffices. No benchmark or failing fixture is claimed.

Refresh rerun at merge head `994ad12780f6e422e12b98101fcdb763c16c8cdf` (synced tree, before this refresh edit): `cargo test --locked --jobs 2 --lib memory::snapshot::tests` exited 0 with `3 passed; 0 failed; 0 ignored; 761 filtered out` (filter count reflects the synced main). At the same merge head, `python scripts/governance.py check --base 022406c762da89f7221490c0ba5c323c2953dfb6 --head HEAD` passed, `python scripts/governance.py self-test` passed (8 tests), and `cargo fmt --check` passed. Hosted CI at the refreshed head was pending at refresh time — see the PR checks; no hosted CI result is claimed in this file. This refresh changes pins and rerun results only; the disposition and site descriptions above are unchanged.

## Follow-up and limits

Opened [#846, Specify snapshot atomic ordering contract](https://github.com/Astraive/praxor/issues/846) as a native child of #159 and blocked by upstream Poiesis #69. It asks for an approved ordering/ownership contract and independent concurrency oracles before any separate implementation task is considered. It does not assume that AcqRel is correct or authorize a source change.

LOW-016 acceptance remains open: this report neither proves a correctness failure nor establishes the proposed weaker ordering, and no fix/regression task is yet supportable. No before/after comparison applies because nothing was changed. The current source finding, focused passing baseline, absent contract, and required next gate are recorded explicitly; no temporary fixture or scratch file was retained. Production source and tests are unchanged.