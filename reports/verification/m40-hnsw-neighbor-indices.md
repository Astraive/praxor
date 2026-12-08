# PRX-AUD-M40: HNSW neighbor-index deserialization evidence

## Disposition

The finding is reproducible at Praxor `022406c762da89f7221490c0ba5c323c2953dfb6` (the checkout's `origin/main`/`origin/HEAD` when first probed) and was rerun at the refreshed base `cb5ded1b96518d21b2fb02b5369f66ec9ac80b25` (see "Refresh rerun" below; disposition unchanged). The current canonical persisted graph snapshot decoder is `src/index/hnsw/mod.rs:500-597` at both revisions (zero drift for this file across `022406c…`..`cb5ded1…`). It reads `node_count`, then reads each adjacency index as a `u32` and appends it at lines 573-578 (with the layer read at 571-572) without checking the index against the graph's node count. `decode_binary_snapshot` consequently returns an `OnDisk` graph containing an impossible index.

The old audit path is still present at this revision, not a retired module. This report records evidence only; it does not repair the decoder. The narrow implementation follow-up is [#840](https://github.com/Astraive/praxor/issues/840).

## Minimal fixture

Both cases are encoded with `encode_binary_snapshot` (therefore have a valid snapshot header, payload length, and CRC32C) and passed directly to `decode_binary_snapshot`:

- Common graph: default `HnswConfig`; one graph of dimension 1; entry point `Some(0)`; max level 0; one node (`RecordId(1)`, vector `[0.0]`, level 0); one adjacency layer.
- Valid control: that node's adjacency is `[[]]` (no neighbors).
- Smallest invalid reference: identical one-node graph, adjacency `[[1]]`. Its only valid node index is `0`, so `1` is out of range.

The temporary test source was removed after the evidence run; no probe source or scratch fixture remains in the worktree. To recreate it, temporarily append this module to `src/index/hnsw/mod.rs`:

```rust
#[cfg(test)]
mod m40_probe {
    use super::*;

    #[test]
    fn neighbor_index_reproduction() {
        for (name, neighbors) in [("valid", vec![]), ("smallest_invalid", vec![1])] {
            let snapshot = OnDisk {
                config: HnswConfig::default(),
                graphs: HashMap::from([(
                    1,
                    HnswGraph {
                        nodes: vec![GraphNode {
                            rid: RecordId(1),
                            vector: vec![0.0],
                            level: 0,
                            neighbors: vec![neighbors],
                        }],
                        entry_point: Some(0),
                        max_level: 0,
                    },
                )]),
            };
            let bytes = encode_binary_snapshot(&snapshot);
            let decoded = decode_binary_snapshot(&bytes, Path::new("m40-probe.hnsw")).unwrap();
            println!("{name}: accepted neighbor lists {:?}", decoded.graphs[&1].nodes[0].neighbors);
        }
    }
}
```

The harness encodes the logical fixture through the production encoder and invokes the production decoder, so it does not rely on a hand-built header or invalid checksum.

## Exact probe and result

Command, from the repository root (the test was added temporarily as `index::hnsw::m40_probe::neighbor_index_reproduction`):

```sh
cargo test --locked --lib index::hnsw::m40_probe::neighbor_index_reproduction -- --nocapture
```

Observed output:

```text
running 1 test
valid: accepted neighbor lists [[]]
smallest_invalid: accepted neighbor lists [[1]]
test index::hnsw::m40_probe::neighbor_index_reproduction ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 763 filtered out; finished in 0.00s
```

Process exit status: `0`. This is direct decoder evidence; it does not claim a separate public API/open-path test or prove safety of later search with the corrupt graph.

## Refresh rerun

After syncing this evidence branch by normal merge to `cb5ded1b96518d21b2fb02b5369f66ec9ac80b25` (merge head `931b034671c81d995ca99df9872a0ca1c76ba190`), the temporary `m40_probe` module above was recreated at that head, run, and removed again (source tree verified clean afterwards; no decoder change):

```sh
cargo test --locked --jobs 2 --lib index::hnsw::m40_probe::neighbor_index_reproduction -- --nocapture
```

Observed output at the synced head:

```text
running 1 test
valid: accepted neighbor lists [[]]
smallest_invalid: accepted neighbor lists [[1]]
test index::hnsw::m40_probe::neighbor_index_reproduction ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 764 filtered out; finished in 0.00s
```

Process exit status: `0`. The smallest-invalid fixture (`neighbors=[[1]]` on a one-node graph, only index `0` valid) was accepted by `decode_binary_snapshot` via the production encoder with a valid CRC, exactly as at the original pin. Disposition unchanged: reproducible-invalid-accepted. Exact-head CI for the refreshed head was pending at the time of this refresh and is recorded on the PR, not claimed here.

## Issue relationships and remaining gate

Issue [#162](https://github.com/Astraive/praxor/issues/162) remains blocked by [Poiesis #69](https://github.com/Astraive/poiesis/issues/69) and remains a child of [#107](https://github.com/Astraive/praxor/issues/107). Its acceptance checkbox is intentionally not checked: the upstream owner prerequisite is still open. The implementation follow-up #840 captures the bounded fix and regression expectation, without claiming the spike implements it.
