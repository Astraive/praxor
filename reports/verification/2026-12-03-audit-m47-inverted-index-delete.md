# M47: InvertedIndex term deletion evidence

Issue: [Praxor #165](https://github.com/Astraive/praxor/issues/165)  
Existing implementation task: [Praxor #506 — Separate document removal from term-wide deletion](https://github.com/Astraive/praxor/issues/506)  
Source revision: `022406c762da89f7221490c0ba5c323c2953dfb6` (`origin/main` and this worktree `HEAD` at inspection)

## Current owner and callers

The implementation remains `InvertedIndex` in `src/index/inverted.rs`: the type stores each term as a `BTreeSet<RecordId>` (`:17-32`), indexes document text (`:88-142`), and implements `IndexPlugin` (`:286-350`). The current `delete` body is at `src/index/inverted.rs:303-319`.

The shared API is `IndexPlugin` in `src/index/mod.rs:98-151`. Its `delete(&mut self, key)` has no `RecordId` argument and is documented as removing the mapping for `key`. The inverted-index mapping for a term can contain multiple RIDs. The public exports are `src/index/mod.rs:36` and `src/lib.rs:71-78`.

The only current direct `InvertedIndex::delete` call found by source search is its unit case at `src/index/inverted.rs:655-663`. That case indexes one record and asserts `doc_count == 0` after deleting its term. `tests/search/inverted_test.rs` covers indexing, search, and field postings but not deletion; `benches/search/inverted_index_bench.rs` covers search only. No document-specific delete API is present in these sources.

LSP navigation was attempted, but this checkout has no configured language server and `rust-analyzer` is not on `PATH`. Owner and call-site references above are from source inspection/search, not LSP results.

## Contract and minimal duplicate-term case

Under the current `IndexPlugin` API, `delete(key)` removes the mapping for that key. For an inverted index, the term key maps to a set of records; term-wide deletion therefore matches the present API shape. Existing test coverage also describes deleting a term as removing all records containing it from BM25 tracking, although its fixture has only one record.

The `docs/RETRIEVAL_ENGINE.md#Full-text scoring` reference in #506 is absent at this revision, and source search found no separate current deletion contract. The contract below therefore comes from the API comments and existing test assertion.


Minimal source-traced fixture (not executed):

```rust
let mut index = InvertedIndex::new("m47");
index.index_text("red fox", RecordId(1));
index.index_text("red dog", RecordId(2));
index.delete(b"red")?;
```

Before deletion, the postings are `red=[1,2]`, `fox=[1]`, `dog=[2]`, with `doc_count=2` and `total_terms=4`.

- Expected under the current key-level API: deleting `red` removes the `red` mapping. The API does not identify one RID to preserve.
- Source-traced result: `red=[]`, `fox=[1]`, `dog=[2]`, `doc_count=0`, `total_terms=0`. The implementation collects every RID in `red`, removes BM25 tracking for each, removes the `red` posting, and retains postings for other terms. These values are derived from the current source and were not observed in a runtime execution.

A document-scoped contract has a different expected result: removing record 1 from the same corpus should leave `red=[2]`, `dog=[2]`, `fox=[]`, and `doc_count=1`. Current `delete(b"red")` cannot express that operation; it removes the term mapping instead. The existing #506 task already owns this capability gap and specifies document-scoped removal/replacement while retaining term-wide deletion as an explicit administrative operation. Do not create a duplicate implementation issue.

## Disposition and remaining limits

The historical all-documents behavior is present in the current source, but it is not a demonstrated violation of the current `delete(key)` contract. The mismatch is between term-wide deletion and the separately tracked document-scoped operation in #506. This is not a fixed/superseded disposition: current main has no document-scoped delete API, and the focused runtime reproduction remains unrun.

No implementation semantics, issue readiness, labels, or native issue relationships were changed. #165 remains open and Draft. Its tracked Poiesis #70 → #16 prerequisite chain is not completed by this evidence; direct reads of those issue URLs returned 404 in this session, so no upstream completion is asserted. The historical `FULL_AUDIT_REPORT.md` citation is treated only as the origin of the claim, not current evidence.

Tests, lint, and formatting were not run, as requested; the parent will run the focused reproduction after edits settle. Independent review and specification approval remain pending.