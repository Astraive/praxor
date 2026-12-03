# PRX-TODO-P2 segment-index flush disposition

Issue: [Praxor #156](https://github.com/Astraive/praxor/issues/156), canonical ID `PRX-TODO-P2`. Pinned source revision: [`022406c762da89f7221490c0ba5c323c2953dfb6`](https://github.com/Astraive/praxor/commit/022406c762da89f7221490c0ba5c323c2953dfb6), verified as both this worktree's `HEAD` and `origin/main` on 2026-12-03. This is an evidence-only, report-only disposition; no implementation or tests were changed.

## Disposition

The historical wording “segment index rebuilt from disk after every flush (2x I/O)” does not describe the current flush path at the pinned revision. The current owner is `EngineInner.segment_index`, a volatile `BTreeMap<(ColumnFamily, Key), Vec<VersionedValue>>` used by the core engine's key-version lookup and range scan—not the standalone `BTreeIndex` or its manager.

On engine open, `open_owned` walks the manifest's existing segments and calls `SegmentReader::read` to build this in-memory map (`src/engine/core/engine.rs:269-304`; owner field: `src/engine/core/state.rs:17,21-32`). This is a rebuild on open/reopen. In the normal flush path, the engine writes the new segment, saves the updated manifest, then appends the flushed entries to the existing in-memory map (`src/engine/core/engine.rs:1341-1355,1360-1379`). The flush path does not read the existing segments back or reconstruct the map from disk after each flush.

Accordingly, the historical per-flush rebuild prescription is **superseded for the current flush implementation**. The source supports the control-flow distinction, but does not establish the historical measured “2x I/O” magnitude or the behavior of older revisions. No quantitative I/O comparison is claimed. Reopening still rebuilds the map by reading manifest segments; its cost is outside this per-flush disposition. Compaction has a separate path that reads its newly written replacement segment and swaps a rebuilt map (`engine.rs:1640-1665,1690-1714`); that is not the ordinary flush path and is not evidence for the historical per-flush claim.

## Reproduction / evidence

At the pinned commit, the focused source query and revision check were:

```text
rg -n 'SegmentReader::read|segment_index: RwLock|segment_index\\.write\\(|index\\.entry\\(\\(entry\\.cf, entry\\.key\\)\\)' src/engine/core/engine.rs src/engine/core/state.rs
src/engine/core/engine.rs:273:            let entries = SegmentReader::read(
src/engine/core/engine.rs:406:                segment_index: RwLock::new(segment_index),
src/engine/core/engine.rs:1180:            let mut si = self.inner.segment_index.write();
src/engine/core/engine.rs:1371:            let mut index = self.inner.segment_index.write();
src/engine/core/engine.rs:1623:            self.inner.segment_index.write().clear();
src/engine/core/engine.rs:1660:        let loaded = SegmentReader::read(
src/engine/core/engine.rs:1713:            *self.inner.segment_index.write() = rebuilt;
src/engine/core/state.rs:31:    pub(crate) segment_index: RwLock<SegmentIndex>,

git rev-parse HEAD origin/main
022406c762da89f7221490c0ba5c323c2953dfb6
022406c762da89f7221490c0ba5c323c2953dfb6

git ls-remote origin refs/heads/main
022406c762da89f7221490c0ba5c323c2953dfb6	refs/heads/main
```

The line-1371 write is the ordinary flush's in-memory install; the read at line 273 belongs to engine open. The other `SegmentReader::read` shown above is the replacement-segment validation/rebuild in compaction, not a whole-index read after flush. No test, benchmark, syscall counter, or runtime I/O probe was run; source inspection is the oracle here, so this disposition neither measures the factor nor asserts a latency or total-I/O improvement.

## Ownership and relationships

The native GitHub relationship APIs report #156 as a sub-issue of [Praxor #107](https://github.com/Astraive/praxor/issues/107), and blocked by [Poiesis #70](https://github.com/Astraive/poiesis/issues/70). No remaining ordinary-flush defect was found in the scoped claim, so this report creates no duplicate implementation task and changes no relationships. The upstream blocker and parent acceptance remain open; this evidence does not resolve them.

## Delivery checklist

- [x] Pinned current source revision and verified it against remote `main`.
- [x] Named the current owner/interface and distinguished it from `BTreeIndex`.
- [x] Recorded the exact current flush/reopen behavior and limitations of the historical I/O claim.
- [x] Verified native parent and blocker relationships; no remaining scoped defect to link to another owner.
- [x] Report-only diff; no tests or benchmarks run and no runtime or performance result claimed.
