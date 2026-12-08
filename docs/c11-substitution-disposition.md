# C11 parameter-substitution disposition

For [Praxor #171](https://github.com/Astraive/praxor/issues/171), the current-main helper behavior is reproducible, but the audit's SQL-injection impact is not established by this bounded check.

## Pinned reproduction

- Repository: `Astraive/praxor`
- Commit: `022406c762da89f7221490c0ba5c323c2953dfb6`
- Tree: `0baf72d396e588edfbd9fb498baa9e22aab40e1d`
- Toolchain: repository-pinned Rust `1.99.0`; Linux x86_64
- Command: `cargo test --locked --jobs 2 --test query_readiness_characterization parameter_tokens_are_rejected_before_binding_and_raw_helper_replaces_text -- --exact`
- Result: exit 0; 1 passed, 0 failed, 0 ignored, 6 filtered out. Test execution: 0.00s; initial compilation: 1m50s.

The existing test in `tests/query_readiness_characterization.rs` is a passing characterization: it supplies positional `7` and named `x = 9`, and asserts that

```text
substitute_params("SELECT $1, $10, :x, @x, '$1'", params)
= "SELECT 7, 70, 9, 9, '7'"
```

This reproduces raw text replacement: `$1` alters the `$10` prefix, and `$1` inside a single-quoted string is replaced. It is not a minimal failing fixture against a settled safe contract. The same test confirms `QueryParser::parse` rejects `$1`, `:age`, and `@age` as unsupported query characters. `src/query/parser.rs` implements `substitute_params` using `String::replace`. No before/after fix evidence exists.

## Impact boundary and limitations

`substitute_params` is publicly re-exported as `praxis::query::substitute_params` (`src/query/mod.rs:37–42`); its public signature is asserted in `tests/query_public_contract.rs:47`. Public exposure is distinct from runtime use: the only direct helper callsites found are its two parser unit tests and the characterization test. GraphQL and REST call `QueryParser::parse`, not this helper. The evidence reproduces raw helper behavior; SQL-injection impact is not established. The compiled query lexer explicitly rejects complete `$$...$$` and `$tag$...$tag$` forms as `UnsupportedFeature { feature: "dollar_quoted_strings" }` (`src/query/compile/lexer.rs`, with boundary tests in `src/query/compile/mod.rs`). No evidence here establishes dollar-quoted strings as a supported dialect feature. Whether this scanner boundary applies to any supported execution path remains unresolved.

The audit reference in #171 cites `FULL_AUDIT_REPORT.md:L43` and SHA-256 `194A32648A22CBC14227A50533C78BEBC09CAB9151C5B0F5F390412C6FC4C577`. That source bundle/hash was not independently available for verification; this report does not authenticate the historical claim.

## Disposition

Current main still has the reported raw-replacement helper behavior; this is not a confirmed vulnerability, and no code change or before/after fix evidence is presented. The conditional implementation-task/link acceptance in #171 remains unresolved: no owning fix or regression issue is established. Poiesis #69 is a prerequisite, not the owner of a Praxor helper repair; Praxor #244 is unrelated. Keep #171 open and blocked pending an approved parameter contract and evidence of a supported execution boundary. Any follow-up should settle the supported dialect, binding/quoting contract, and externally reachable execution path, then add independent positive, negative, and boundary tests. #171 and #69 remain open; this document does not complete either issue.
