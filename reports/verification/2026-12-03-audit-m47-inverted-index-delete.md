# M47: InvertedIndex term deletion evidence

Issue: [Praxor #165](https://github.com/Astraive/praxor/issues/165)  
Existing implementation task: [Praxor #506 — Separate document removal from term-wide deletion](https://github.com/Astraive/praxor/issues/506)  
Code-tested revision: `0800cd1a663b2c7ca534f81b9be55e1dd8a91a39`

## Current owner and callers

The implementation remains `InvertedIndex` in `src/index/inverted.rs`: the type stores each term as a `BTreeSet<RecordId>` (`:17-32`), indexes document text (`:88-142`), and implements `IndexPlugin` (`:286-350`). The current `delete` body is at `src/index/inverted.rs:303-319`.

The shared API is `IndexPlugin` in `src/index/mod.rs:98-151`. Its `delete(&mut self, key)` has no `RecordId` argument and is documented as removing the mapping for `key`. The inverted-index mapping for a term can contain multiple RIDs. The public exports are `src/index/mod.rs:36` and `src/lib.rs:71-78`.

The only current direct `InvertedIndex::delete` call found by source search is its unit case at `src/index/inverted.rs:655-663`. That case indexes one record and asserts `doc_count == 0` after deleting its term. `tests/search/inverted_test.rs` covers indexing, search, and field postings but not deletion; `benches/search/inverted_index_bench.rs` covers search only. No document-specific delete API is present in these sources.

LSP navigation was attempted, but this checkout has no configured language server and `rust-analyzer` is not on `PATH`. Owner and call-site references above are from source inspection/search, not LSP results.

## Contract and minimal duplicate-term case

Under the current `IndexPlugin` API, `delete(key)` removes the mapping for that key. For an inverted index, the term key maps to a set of records; term-wide deletion therefore matches the present API shape. Existing test coverage also describes deleting a term as removing all records containing it from BM25 tracking, although its fixture has only one record.

The `docs/RETRIEVAL_ENGINE.md#Full-text scoring` reference in #506 is absent at this revision, and source search found no separate current deletion contract. The runtime behavior below is observed; its interpretation is limited by the absence of an approved contract for term-wide deletion's effect on BM25 tracking.

Exact parent-run reproduction:

- Fixture: `index_text("red fox", RecordId(1)); index_text("red dog", RecordId(2)); delete(b"red")`.
- Command: `CARGO_TARGET_DIR=/tmp/praxor-target-m0 CARGO_BUILD_JOBS=2 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test --locked --jobs 2 --test m47_runtime_repro -- --nocapture`.
- Result: 1 passed, 0 failed.
- Before: `red=[RecordId(1), RecordId(2)]`, `fox=[RecordId(1)]`, `dog=[RecordId(2)]`, `bm25_stats=(2,4,2.0)`.
- After: `red=[]`, `fox=[RecordId(1)]`, `dog=[RecordId(2)]`, `bm25_stats=(0,0,0.0)`, `search_ranked("fox")=[(RecordId(1),0.0)]`.

Observed result: deleting `red` leaves the `fox` and `dog` postings while removing BM25 tracking for both records; searching the surviving `fox` posting returns score `0.0`.

Source-derived interpretation: the implementation processes all record IDs in the deleted term mapping and removes their BM25 tracking while retaining unrelated term postings. This reproduces the historical BM25-tracking removal. The runtime finding is evidence, not a contract determination: no approved owner decision establishes whether term-wide administrative deletion should purge all BM25 state.

A document-scoped contract has a different expected result: removing record 1 from the same corpus should leave `red=[2]`, `dog=[2]`, `fox=[]`, and `doc_count=1`. Current `delete(b"red")` cannot express that operation; it removes the term mapping instead. Existing #506 already owns document-scoped removal/replacement with the A/B shared-term fixture and counter reconciliation. Link #506; do not create a duplicate implementation issue or claim a fix.

## Disposition and remaining limits

The audit finding is reproduced at code-tested revision `0800cd1a663b2c7ca534f81b9be55e1dd8a91a39`; this is an evidence update, not an implementation change or a readiness/relationship determination. Term-wide versus document-scoped semantics, and the intended BM25 effects of administrative term deletion, require an approved owner decision. #506 is the related implementation owner for document-scoped removal/replacement; no duplicate issue is proposed.

No implementation semantics, issue readiness, labels, or native issue relationships were changed. #165 remains open and Draft. Its tracked Poiesis #70 → #16 prerequisite chain remains unresolved. Both upstream issues are currently OPEN and readable: [Poiesis #70](https://github.com/poiesis/poiesis/issues/70) and [Poiesis #16](https://github.com/poiesis/poiesis/issues/16); no completion is asserted. The historical `FULL_AUDIT_REPORT.md` reference remains a separate 404 limitation and is treated only as the origin of the claim, not current evidence.

Tests, lint, and formatting were not run by this subagent, as requested. Independent review and specification approval remain pending.
