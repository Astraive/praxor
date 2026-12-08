# B-tree page-manager audit LOW-015 evidence

## Disposition

At pinned Praxor main `0d7187ce39aa1f95d746604f04ade5b01b2c88c8` (current `origin/main` synced into this evidence branch; originally observed at `022406c762da89f7221490c0ba5c323c2953dfb6`, with zero drift in `src/index/btree/`, `src/index/mod.rs`, `src/lib.rs`, `tests/sql/btree_page_manager_test.rs`, and `tests/index_snapshot_retention.rs` between the two revisions), the narrow historical claim remains true: `BTreePageManager` is exported as a module and can allocate/insert/split in-memory leaf pages, but `BTreeIndex` does not use it. This is a verified source relationship, not by itself a demonstrated user-visible correctness defect. The current index owns an ordered map of version histories and regenerates key-chunk metadata; it snapshots that state to `.btidx`. The manager has a separate map of `BTreePage` values and no manager-level index persistence/reopen path.

No production or test source was changed. The issue does not establish whether the manager is supposed to be integrated, superseded, or remain a standalone primitive, and current `BTreeIndex` tests do not state that contract. Therefore this report leaves #158 acceptance open, without claiming a repair. A specification spike was opened as [#848](https://github.com/Astraive/praxor/issues/848), natively parented under #158 and blocked by [Poiesis #69](https://github.com/Astraive/poiesis/issues/69). Existing [#137](https://github.com/Astraive/praxor/issues/137) covers incremental B-tree page edits and [#709](https://github.com/Astraive/praxor/issues/709) owns the broader B-tree index specification; #848 is limited to settling the manager/index ownership and persistence contract so it does not duplicate either implementation scope.

## Historical claim and pinned comparison

- The imported audit claim is recorded by [#158](https://github.com/Astraive/praxor/issues/158): 2026-05-30 `FULL_AUDIT_REPORT.md:L294`, audit LOW-015, SHA-256 `194A32648A22CBC14227A50533C78BEBC09CAB9151C5B0F5F390412C6FC4C577`.
- The page manager was introduced by `23dc1e57398bc221f17f12a28d3d1385776cd4f5` (`feat: add btree page manager`, 2026-05-07). Its change added `pub mod manager;`, `manager.rs`, and an isolated page-manager test; it did not replace the existing `BTreeIndex` implementation.
- At pinned main `0d7187ce39aa1f95d746604f04ade5b01b2c88c8`, `src/index/btree/mod.rs:49-56` defines `BTreeIndex` with `entries: BTreeMap<Vec<u8>, Vec<VersionedRid>>` and `pages: Vec<BTreePageMetadata>`. `:60-93` loads its own `.btidx` snapshot and rebuilds page metadata. `:125-146` derives metadata by chunking sorted live keys. `:204-218` flushes the entries and metadata as a binary snapshot.
- At the same revision, `src/index/btree/manager.rs:14-17,19-68` defines a separate `BTreePageManager` (`new:20`, `allocate_leaf:27`, `insert_leaf:35`, `page:47`, `page_mut:51`, `page_count:57`, `split_leaf:61`) owning `BTreeMap<u64, BTreePage>` with allocate, insert, access, count and split methods. There is no call from `BTreeIndex` to the manager, and no manager-level persistence/reopen method. A `git grep BTreePageManager` over `*.rs` at this revision returns only that definition and the sole test caller below.
- `src/index/btree/mod.rs:4` (`pub mod manager;`) publicly declares the manager module, reachable via the module path with no root re-export (`src/index/mod.rs:32` re-exports only `BTreeIndex`). `tests/sql/btree_page_manager_test.rs:1-25` imports and exercises the manager directly (`:1` import, `:6` `BTreePageManager::new()`); it is not a `BTreeIndex` integration test.
- `tests/index_snapshot_retention.rs:332-349` exercises the `BTreeIndex` metadata path separately: after compacting a tombstoned key, `page_metadata()` is empty while a historical read remains visible.

## Observed focused execution

Environment: Linux, pinned checkout above, locked dependencies, dedicated worktree `CARGO_TARGET_DIR`.

Original runs at `022406c762da89f7221490c0ba5c323c2953dfb6`:

1. `cargo test --locked --jobs 2 --test sql_btree_page_manager` — exit 0; `1 passed, 0 failed`.
2. `cargo test --locked --jobs 2 --test index_snapshot_retention current_metadata_does_not_gate_tombstoned_historical_keys` — exit 0; `1 passed, 0 failed, 10 filtered out`.

Refresh runs at synced head `54a782e1edee6aef02e7ad482f101b7e13a0da24` (merge of `0d7187ce39aa1f95d746604f04ade5b01b2c88c8` into this branch; this refresh commit on top is docs-only, so the tested source tree is unchanged):

1. `cargo test --locked --jobs 2 --test sql_btree_page_manager --test sql_btree_page` — exit 0; `sql_btree_page_manager`: `1 passed, 0 failed`; `sql_btree_page`: `4 passed, 0 failed`.
2. `cargo test --locked --jobs 2 --test index_snapshot_retention current_metadata_does_not_gate_tombstoned_historical_keys` — exit 0; `1 passed, 0 failed, 10 filtered out`.
3. `cargo fmt --check` — exit 0. `python scripts/governance.py check` — exit 0 (`Governance checks passed.`). `python scripts/governance.py self-test` — exit 0 (8 tests OK).

These tests confirm the current standalone manager primitive and the distinct `BTreeIndex` metadata/snapshot behavior. They do not test `BTreePageManager` integration, page-manager durability, crash recovery, or a production caller. No full suite, benchmark, or fault/restart test was run. CI for the refreshed head was pending at the time of this refresh; no CI result for this exact head is claimed here, and a skipped `ignored-stress` job would not count as a pass.

## Limits and next decision

The evidence does not choose whether page objects or the ordered-map snapshot are the canonical B-tree representation, define expected split/merge semantics for `BTreeIndex`, or settle persistence/migration compatibility. Do not wire, retire, or recreate the manager based on this audit alone. The proposed #848 spike must settle these owner and compatibility decisions before any implementation issue is treated as ready. Until that is reviewed and accepted, LOW-015 remains an open evidence/contract gate.