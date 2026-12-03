# Issue #169 storage-key collision evidence

Status: Draft evidence report; implementation decision unresolved
Issue: [Praxor #169](https://github.com/Astraive/praxor/issues/169) — open
Follow-up decision: [Praxor #832](https://github.com/Astraive/praxor/issues/832) — blocked by [Poiesis #70](https://github.com/Astraive/poiesis/issues/70)
Tested source revision: `022406c762da89f7221490c0ba5c323c2953dfb6`

## Summary

A temporary diagnostic fixture reproduces a collision for two unequal values accepted by the public `RecordId::new` constructor: `RecordId::new("a:b", "c")` and `RecordId::new("a", "b:c")`. Their `storage_key()` values are both `"a:b:c"`. In a fresh `RecordDirectory`, resolving the second value reuses the first physical ID, and reverse lookup returns the second value. This is evidence of current behavior, not a conformance claim or an assertion that colon is disallowed by an approved contract.

## Source locations and affected surfaces

- `src/document/mod.rs:15-38`: `RecordId` exposes public `String` fields; `new` stores both values without validation; `storage_key` and `Display` both concatenate collection, `:`, and key.
- `src/document/mod.rs:128-183`: `RecordDirectory` keys its forward map by `storage_key`, stores that key in its reverse map, and `lookup` splits it at the first colon. Consequently, colliding logical values share a physical identity, and the reverse entry cannot preserve both original component pairs.
- `src/execution/executor.rs:145-148`: `Distinct` deduplicates records by `storage_key`, so the same collision affects this distinctness operation.

These are affected surfaces only. This report does not propose an encoding, impose name restrictions, or decide the behavior required by contract. The status of colon in either component remains unapproved; public strings and absent constructor validation are observations about source, not approval of the allowed-character set.

## Diagnostic reproduction

The parent-run temporary fixture `tests/m169_storage_key_repro.rs` was run and then removed. It is diagnostic evidence only, not a retained test or a conformance test.

Exact command:

```text
CARGO_TARGET_DIR=/tmp/praxor-target-m0 CARGO_BUILD_JOBS=2 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test --locked --jobs 2 --test m169_storage_key_repro -- --nocapture
```

Exact result: `1 passed, 0 failed`.

Exact output:

```text
left=RecordId { collection: "a:b", key: "c" } key="a:b:c" physical=RecordId(0); right=RecordId { collection: "a", key: "b:c" } key="a:b:c" physical=RecordId(0); len=1 reverse=Some(RecordId { collection: "a", key: "b:c" })
```

The fixture established `left != right`, equal storage keys, equal resolved physical IDs, directory length one, and `lookup(left_physical) == Some(right)`. The observation is limited to the stated source revision `022406c762da89f7221490c0ba5c323c2953dfb6` and fixture; it does not establish the approved semantics for colon-containing components.

## Required decision and compatibility boundary

[Praxor #832](https://github.com/Astraive/praxor/issues/832) requests the owner decision before implementation: define allowed component characters and canonical unambiguous key/round-trip behavior across storage key, `RecordDirectory` reverse mapping, and display/parsing behavior within the approved contract. It also requires deciding compatibility and persistence implications for existing keys and serialized mappings. The follow-up is blocked by upstream [Poiesis #70](https://github.com/Astraive/poiesis/issues/70) and linked as a child of #169.

No encoding, restrictions, migration, or runtime behavior is implemented by this evidence report. Keep #169 open until its acceptance scope is reconciled against the approved contract and remaining work is verified.
