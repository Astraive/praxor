# M48 assignment comma-value runtime evidence

Status: observed-behavior diagnostic; no parser contract decision
Owner: Astraive/praxor
Issue: https://github.com/Astraive/praxor/issues/166
Follow-up decision issue: https://github.com/Astraive/praxor/issues/828
Evidence source revision: `022406c762da89f7221490c0ba5c323c2953dfb6`
Sync rerun revision: `599536d762ba148741e78eab95a6c47ae6edbdb8` (merge of `origin/main` at `e8a1a521c72edb63dce6cba44ada22c976e8c3b3` into PR head `d41fcbf467e6a97fe57d37781f8df7ebdef93cd4`; `git diff 022406c762da89f7221490c0ba5c323c2953dfb6..e8a1a521c72edb63dce6cba44ada22c976e8c3b3 -- src/query/parser.rs src/query/tokenizer.rs` is empty)

## Summary

At the pinned source revision, the simple assignment parses, while a comma in a quoted assignment value currently returns a query error. This is a current behavior observation only: it does not claim the output violates an approved contract, and it prescribes no parser grammar. Whether commas inside quoted assignment values are supported remains subject to the pending owner decision in [Poiesis #70](https://github.com/Astraive/poiesis/issues/70). Implementation should wait for that decision.

## Source path

`QueryParser::parse` in `src/query/parser.rs` dispatches mutation input to `parse_sql_mutation`; the `UPDATE` path tokenizes the query and passes the tokens after `SET` to `parse_assignments`. The `INSERT` path in the same function (`src/query/parser.rs:381` at the sync rerun revision) passes the tokens after its `SET` token to the same `parse_assignments` call, so any future fix after the #828 decision must scope both the INSERT (:381) and UPDATE (:391) callers, not only the UPDATE example below. `parse_assignments` maps tokens through `token_text`, joins their text with spaces, then splits that joined string on commas. The tokenizer represents quoted strings as `Token::String` and exposes their contents as token text without the quote delimiters. Thus, for the input below, the joined text no longer preserves the quoted literal boundary before comma splitting; the suffix `b` is treated as a separate assignment and rejected because it has no `key=value` form.

Relevant source: [`src/query/parser.rs` at the evidence revision](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/query/parser.rs#L363-L396) and [`parse_assignments`](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/query/parser.rs#L912-L945); tokenization is in [`src/query/tokenizer.rs`](https://github.com/Astraive/praxor/blob/022406c762da89f7221490c0ba5c323c2953dfb6/src/query/tokenizer.rs#L28-L77).

## Parent-run reproduction

The parent ran the following temporary integration test at the pinned source revision:

```text
CARGO_TARGET_DIR=/tmp/praxor-target-m0 CARGO_BUILD_JOBS=2 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test --locked --jobs 2 --test m48_runtime_repro -- --nocapture
```

Observed test result: **1 passed, 0 failed**. Exact plain output:

```text
plain=Ok(LogicalPlan { language: Sql, operation: Update, collection: "widgets", filter: None, filter_expression: None, joins: [], full_text: None, vector: None, traversal: None, rank_by: None, order_by: None, limit: None, offset: None, distinct: false, group_by: None, having: None, as_of: None, mutation: Some(Update { key: "w1", attributes: {"label": String("plain")} }), ddl: None, explain_analyze: false, ctes: [], window_functions: [], params: QueryParams { positional: [], named: {} } })
```

The comma input returned exactly `comma=Err(Query("assignment 'b' must use key=value"))`.

The temporary test file `tests/m48_runtime_repro.rs` was removed after the run. The following is its complete source for a rerun; this is an observed-behavior diagnostic, **not a conformance test**:

```rust
use praxis::query::parser::QueryParser;

#[test]
fn m48_current_assignment_behavior() {
    let plain = QueryParser::parse("UPDATE widgets w1 SET label = 'plain'");
    println!("plain={plain:?}");
    assert!(plain.is_ok(), "simple value should parse: {plain:?}");

    let comma = QueryParser::parse("UPDATE widgets w1 SET label = 'a,b'");
    println!("comma={comma:?}");
    let error = comma.unwrap_err().to_string();
    assert!(
        error.contains("assignment 'b' must use key=value"),
        "unexpected comma-value result: {error}"
    );
}
```

## Implement-stage rerun at synced head

The complete diagnostic source above was extracted verbatim to the untracked scratch file `tests/m48_runtime_repro.rs` at merge head `599536d762ba148741e78eab95a6c47ae6edbdb8` and run with:

```text
CARGO_TARGET_DIR=/home/neeraj/codz/poiesis/.cargo-166-impl cargo test --locked --jobs 2 --test m48_runtime_repro -- --nocapture
```

Observed result: **1 passed, 0 failed**, with the exact same plain output (`String("plain")` for `label`) and comma output (`Err(Query("assignment 'b' must use key=value"))`) as the parent run above. The scratch file was removed after the run and no retained test was added by this evidence PR. The same synced head also passed `query_compiler_public` (16), `query_gateway_public` (17), `query_public_contract` (3), and `query_readiness_characterization` (7) — 43 passed, 0 failed in total — plus `cargo fmt --check` and `python scripts/governance.py check` / `self-test`. Exact-head CI for the subsequent docs-only refresh commit was pending when this refresh was committed; see the PR #829 checks for the current exact-head status (a skipped check is not a pass). This refresh changes only this report, so the parser source rerun above applies unchanged to the refresh head's source tree.

## Decision and tracking

[Praxor #828](https://github.com/Astraive/praxor/issues/828) records the owner decision needed before any implementation issue is considered ready. It is natively blocked by [Poiesis #70](https://github.com/Astraive/poiesis/issues/70). No parser behavior was changed by this report. Issue #166 remains open and its upstream dependency remains in place.

## Verification and limitations

This report records the parent-run command and output above and the implement-stage rerun at the synced head described above (`599536d762ba148741e78eab95a6c47ae6edbdb8`, containing `origin/main` at `e8a1a521c72edb63dce6cba44ada22c976e8c3b3`); the parser and tokenizer are unchanged between the evidence revision and that main revision. The evidence establishes only the observed behavior at those commits for these two inputs. It does not establish intended semantics, promise behavior for other values, or conclude that the observed error violates a contract.