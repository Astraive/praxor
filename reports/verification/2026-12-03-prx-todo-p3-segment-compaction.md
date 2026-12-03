# PRX-TODO-P3 — segment index compaction disposition

**Disposition:** Superseded as a current bug claim on Praxor `main` at `022406c762da89f7221490c0ba5c323c2953dfb6`. The current complete-source compaction rebuilds and installs the in-memory segment index from the replacement segment. The focused current lifecycle oracle passed; it did not reproduce loss. This is bounded evidence for the exercised normal rewrite/reopen paths, not proof against every crash or I/O-failure schedule.

## Provenance and issue relationships

- Praxor [#157](https://github.com/Astraive/praxor/issues/157) is canonical `PRX-TODO-P3`; its historical description is “Fix entire segment index lost during compaction.”
- Parent: [Praxor #107](https://github.com/Astraive/praxor/issues/107). GitHub's `GET /repos/Astraive/praxor/issues/157/parent` returns #107.
- Blocker: [Poiesis #70](https://github.com/Astraive/poiesis/issues/70). GitHub's `GET /repos/Astraive/praxor/issues/157/dependencies/blocked_by` returns #70. Its issue is an upstream governance gate; it does not establish a Praxor defect or satisfy its own requirements.
- The ticket cites historical `AUDIT_TODO.md` §Phase 1, line 52, P3, SHA-256 `72B4CF429F50D5B8F1A829209C6ACC252108F38D5E2527D7C8CD6B6F20BE52AC`. I checked that preserved source separately: the file is absent from the local Poiesis `HEAD` (`git show HEAD:AUDIT_TODO.md` reports path missing), and GitHub's contents endpoint for `Astraive/poiesis/AUDIT_TODO.md` returns HTTP 404. Thus the old line/hash/wording are documented by the ticket, but the historical file contents could not be independently re-read or re-hashed. No claim is made that the old observation was false when written.

## Current owner and behavior

At the pinned commit, current ownership is `src/engine/core/engine.rs`:

- `269–304`: opening reconstructs the `segment_index` map by reading manifest segments and grouping versions.
- `1401–1461`: `compact_with_strategy` flushes, captures all installed source segment IDs (the implementation comment explicitly says it rewrites the entire resident segment index), and builds compacted entries from that map.
- `1594–1725`: the shared complete-source installer writes and reads the replacement segment into a fresh map. If the compacted output is empty, it retires the source segments and clears the map. Otherwise, after saving the replacement manifest, it swaps in the rebuilt map. This describes the ordinary successful path; the separate `reclaim_record_snapshot_history` caller also uses this installer.

## Minimal fixture and exact oracle

Existing fixture: `src/engine/core/engine/record_tests.rs:345–493`, test `hand_computed_mixed_group_oracle_survives_all_lifecycle_paths`. It checks an explicit mixed record/index oracle, flushes, performs actual non-empty rewrites under Leveled, Tiered, and Universal strategies, checks the oracle after each rewrite and garbage collection, verifies backup/restore, then reopens the same database twice and checks again. `check_oracle` at lines 221–343 contains the expected record/index reads and assertions. The fixture tests the consumer-visible state; it does not directly assert a private `segment_index` map length.

Raw focused command and result on the clean worktree at the pinned commit:

```text
$ cargo test --locked --jobs 1 --lib engine::core::engine::record_tests::hand_computed_mixed_group_oracle_survives_all_lifecycle_paths -- --exact
cargo test: 1 passed (1 suite, 762 filtered, 0.32s)
```

No source/test changes were made. No whole-suite, format, lint, crash-injection, or CI run was performed. The focused test passed after a one-job dependency build; repeat/reopen and backup/restore evidence is within that test, not a separate clean-checkout experiment.

## Limits and next decision

This evidence does not cover failed manifest writes, process termination at each install boundary, damaged/missing replacement files, or the unavailable original historical fixture. Therefore it supports “no current defect reproduced; old action is superseded by the current complete-source rewrite implementation” with the stated limits, not an unconditional statement that all compaction schedules are correct. Do not open a code-fix child from this evidence alone. The independent review and upstream #70 gate remain pending; parent #107 retains the acceptance decision.
