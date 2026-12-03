# M41 index persistence revalidation

Issue: [Praxor #163](https://github.com/Astraive/praxor/issues/163), PRX-AUD-M41. Source revision: [`022406c762da89f7221490c0ba5c323c2953dfb6`](https://github.com/Astraive/praxor/commit/022406c762da89f7221490c0ba5c323c2953dfb6), which was both the worktree `HEAD` and `origin/main` at inspection. This is an evidence-only disposition; no Praxor source or tests were changed.

## Historical claim and current disposition

The historical audit cited in #163 says “R-tree, Bitmap, Graph, Bm25, Scalar, Vector indexes have no persistence” (Astraive/poiesis `FULL_AUDIT_REPORT.md:L208`, source SHA-256 `194A32648A22CBC14227A50533C78BEBC09CAB9151C5B0F5F390412C6FC4C577`). That statement is not sufficiently scoped to current canonical types. The current raw URL `https://raw.githubusercontent.com/Astraive/poiesis/main/FULL_AUDIT_REPORT.md` returned **HTTP 404** on 2026-12-03; this is historical citation unavailability, not evidence that the original audit text was false.

The claim is **partly still true for named standalone in-memory helper types, but false as an unqualified statement about all persistence in these index families**. In particular, `InvertedIndex`, `AdjacencyIndex`, `HnswIndex`, and the storage engine's WAL/replay path persist related index data. These are distinct types/contracts and do not silently confer persistence on `Bm25Index`, `GraphIndex`, `VectorIndex`, or `PackedRTreeIndex`.

## Persistence boundary

- **Index metadata:** `CatalogSnapshot` persists catalog descriptions such as index `name`/`kind`/`pointer_target`, vector model metadata, full-text analyzer/language, and graph edge metadata. `CatalogStore::save/load` persists/reloads that catalog metadata ([catalog entries and snapshot](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/catalog/mod.rs#L70-L128), [store API](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/catalog/mod.rs#L130-L165)). Metadata is not index contents.
- **Primary values:** `IndexPlugin` explicitly holds `key → RecordId` mappings, not value bytes ([trait contract](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/mod.rs#L98-L107)); primary payload bytes belong to `RecordStore`. A persisted record or catalog entry alone does not prove index reconstruction.
- **Registry and reconstruction:** `StorageEngine` keeps plugins in an in-memory `HashMap`; `register_index` receives a caller-constructed plugin, stores its namespace in the manifest, and replays that index type's WAL records ([registry and registration](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/store/engine.rs#L102-L120), [registration/replay](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/store/engine.rs#L339-L364), [replay implementation](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/store/engine.rs#L1057-L1085)). The manifest/WAL mechanism is not an automatic plugin factory or proof that every helper type is catalog-activated on open.
- **Serialization:** derives on a leaf value/type are not by themselves an index snapshot format. A save/open or engine replay boundary must be identified for the specific index type.

## Current source evidence by family

| Family / canonical type | Current evidence at pinned SHA | Persisted counterpart and limitation |
| --- | --- | --- |
| R-tree — `PackedRTreeIndex` | `BoundingBox` alone derives serde; `RTreeNode` and `PackedRTreeIndex` do not, and the latter exposes an in-memory constructor/insert/query API without open/save/flush ([source](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/rtree.rs#L9-L16), [node/index](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/rtree.rs#L87-L145)). | No persistence-specific owner task found in the reviewed issue search. The existing spatial test checks query behavior within an instance only ([test](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/tests/geo/spatial_time_test.rs#L3-L23)). Whether this projection must survive reopen or be rebuilt is not specified. Follow-up [#838](https://github.com/Astraive/praxor/issues/838) asks for that owner decision only; it assumes no format or durability semantics. |
| Bitmap — `BitmapIndex` | `BTreeMap<Vec<u8>, BTreeSet<RecordId>>`, in-memory constructor; `IndexPlugin::flush` returns `Ok(())` without writing a snapshot ([source](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/bitmap.rs#L6-L18), [flush](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/bitmap.rs#L32-L60)). | Engine use is distinct: WAL entries can be replayed into a caller-registered plugin after reopen. Standalone bitmap snapshot codec and canonical activation are already owned by [#138](https://github.com/Astraive/praxor/issues/138) and [#139](https://github.com/Astraive/praxor/issues/139). A no-op plugin flush must not be described as a durable standalone snapshot.
| Graph — `GraphIndex` | Adjacency is only a `BTreeMap<RecordId, Vec<RecordId>>`; API is in-memory (`add_edge`, `bfs`, `shortest_path`) ([source](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/graph.rs#L5-L60)). | Separate `AdjacencyIndex` has `open`/`flush` and an existing reopen test ([API](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/adjacency.rs#L63-L117), [flush](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/adjacency.rs#L358-L371), [test](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/tests/kv/storage_engine_test.rs#L568-L587)). [#151](https://github.com/Astraive/praxor/issues/151) owns identified-edge/forward-reverse persistence contract; it does not turn `GraphIndex` itself into a durable type.
| BM25 — `Bm25Index` | Postings, document lengths/count and term total are in-memory `BTreeMap`/scalars; no serialization or reopen API ([source](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/bm25.rs#L5-L84)). | Distinct `InvertedIndex` persists postings/statistics in `.invidx` through `open` and `flush`; its binary snapshot round-trip test checks search and BM25 ranking ([open](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/inverted.rs#L15-L86), [write](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/inverted.rs#L321-L337), [round-trip test](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/inverted.rs#L617-L643)). [#734](https://github.com/Astraive/praxor/issues/734) owns bounded text generations/analyzer identity.
| Scalar — `ScalarIndex` | `BTreeMap<String, BTreeSet<RecordId>>` and insert/range methods are in-memory; no open/save/serialization API ([source](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/scalar.rs#L5-L94)). | Scalar codec and canonical activation work are already tracked with Bitmap by [#138](https://github.com/Astraive/praxor/issues/138) and [#139](https://github.com/Astraive/praxor/issues/139). The helper itself is not evidence of catalog reconstruction.
| Vector — `VectorIndex` | Query values and graph-like search state are held in maps/vectors; no standalone durable open/flush interface is exposed ([source](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/vector_query.rs#L41-L51)). | Separate `HnswIndex` has `.hnsw` open/flush and an existing reopen test ([API](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/hnsw/mod.rs#L67-L122), [flush/path](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/index/hnsw/mod.rs#L247-L268), [test](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/tests/kv/storage_engine_test.rs#L644-L661)). [#284](https://github.com/Astraive/praxor/issues/284) and [#597](https://github.com/Astraive/praxor/issues/597) own vector storage/snapshot specification. HNSW neighbor-validation limitations are tracked separately in #162.

## Reproduction and verification

Source inspection establishes the type-level boundaries above. A destructive drop/reconstruct probe is **not treated as a failing product regression** without an approved durability-vs-rebuildable contract for those standalone helper types; expected post-reopen behavior is not established by these sources. No runtime probe or test was run, and no runtime output is claimed. Existing round-trip test links above are test-source evidence, not fresh passes. No build, test suite, formatter, linter, governance check, or merge was run for this report.

Commands and observed results on 2026-12-03:

```text
git rev-parse HEAD
022406c762da89f7221490c0ba5c323c2953dfb6

git rev-parse origin/main
022406c762da89f7221490c0ba5c323c2953dfb6

curl -sS -o /tmp/praxor-m41-audit-main -w 'HTTP %{http_code}\n' https://raw.githubusercontent.com/Astraive/poiesis/main/FULL_AUDIT_REPORT.md
HTTP 404

sha256sum /tmp/praxor-m41-audit-main
d5558cd419c8d46bdc958064cb97f963d1ea793866414c025906ec15033512ed
```

## Related ownership and limitations

Current ownership tasks: scalar/bitmap codecs and activation [#138](https://github.com/Astraive/praxor/issues/138), [#139](https://github.com/Astraive/praxor/issues/139); graph adjacency contract [#151](https://github.com/Astraive/praxor/issues/151); text generations [#734](https://github.com/Astraive/praxor/issues/734); vector contract/snapshots [#284](https://github.com/Astraive/praxor/issues/284), [#597](https://github.com/Astraive/praxor/issues/597). R-tree owner decision is [#838](https://github.com/Astraive/praxor/issues/838), blocked by Poiesis [#69](https://github.com/Astraive/poiesis/issues/69). #838 does not prescribe serialization, atomicity, or query semantics.

#163 remains open pending verification and the approved R-tree scope decision. Its existing parent/dependency relationships are unchanged. This report does not claim atomic publication, fsync, crash/power-loss behavior, catalog-to-plugin reconstruction, or persistence of any in-memory helper beyond the boundaries explicitly identified above.
