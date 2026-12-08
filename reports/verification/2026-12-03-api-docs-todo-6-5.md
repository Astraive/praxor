# Praxor API documentation TODO 6.5 — evidence disposition (2026-12-03 UTC)

**Disposition: current documentation is partial; owner policy is unresolved.** This report records the evidence for [Praxor #170](https://github.com/Astraive/praxor/issues/170) at source revision `022406c762da89f7221490c0ba5c323c2953dfb6`. It is not an implementation, an approval of broad documentation requirements, or a claim that documentation is complete. Issue #170 remains open.

## Historical source limitation

The ticket quotes the historical Poiesis `AUDIT_TODO.md` §Phase 6 / ID 6.5, “Add doc comments to public APIs in praxor,” and supplies SHA-256 `72B4CF429F50D5B8F1A829209C6ACC252108F38D5E2527D7C8CD6B6F20BE52AC`. That source was not present in the local Poiesis checkout and the raw/history URLs returned 404 while the API returned 403 to the read-only audit. The quoted checklist and digest are therefore ticket-backed, not independently retrieved or hashed for this disposition.

## Current source evidence

At `022406c762da89f7221490c0ba5c323c2953dfb6`:

- `src/lib.rs:1-9` describes a stable public surface and distinguishes other exported modules as experimental internals. This distinction makes the scope of a whole-crate public-item requirement material.
- `src/config/config.rs:5` (`DEFAULT_PAGE_SIZE`) and `:24` (`PraxisConfig`) have no item comments. Its public fields at `:25-49` are also uncommented. `PraxisConfig` is re-exported from `src/lib.rs:59`.
- There is existing partial documentation: `src/api/graphql/resolver.rs:7-15` documents `GraphQLRequest`, and `:42-49` documents `execute_graphql`. The public `GraphQLRequest` fields at `:10-14` are uncommented.

These examples establish both present comments and concrete gaps; they do not establish that every exported item is part of the stable supported contract or that a particular comment standard has been approved.

## Coverage-gate status and verification limits

The audit found no crate-level `missing_docs` attribute or Cargo lint for it; `scripts/verify.ps1:12-13` invokes cargo check/Clippy, not cargo doc; and CI has no cargo doc, rustdoc, or `RUSTDOCFLAGS` coverage gate. The Governance docs check concerns Markdown links and `AGENTS.md` length, not Rust API documentation coverage. No doc build or warning result is claimed.

No command or build was run for this evidence disposition. A whole-crate `cargo rustc --locked --lib -- -D missing-docs` is not a safe acceptance gate until the owner decides which stable versus experimental surfaces, re-exports, fields and variants are in scope and what minimum comment content is required. That decision also precedes enabling a broad lint; neither a passing nor failing build is reported here.

## Follow-up and disposition

No existing issue owning this API documentation policy scope was found in the Praxor issue search. [Praxor #834](https://github.com/Astraive/praxor/issues/834) records the narrow owner decision needed before implementation or a scoped coverage gate: stable versus experimental boundaries; coverage of fields, variants, re-exports and constants; minimum content; and lint/build scope. It is linked to #170 and explicitly blocked by [Poiesis #70](https://github.com/Astraive/poiesis/issues/70). That prerequisite is a dependency only; #70 does not itself approve this policy.

This is an evidence disposition with unresolved policy and follow-up work, not a verified-fixed or superseded finding. No code, comments, lint configuration, or tests are changed.

## Sync addendum at updated main

The historical pin above (`022406c762da89f7221490c0ba5c323c2953dfb6`) is retained unchanged. This addendum records a later sync only; the disposition above is unchanged (partial documentation; owner policy unresolved).

- The evidence branch was synced by a normal merge commit `247b6b9af7c62e73a8b5c41b750ff2c49593d9f0` merging current `origin/main` at `cc76976bc53f24dd005aae3b51ce95e41ef45cb5` into the branch. No rebase or force update was used, and no doc comments were added.
- Zero-drift recheck `022406c762da89f7221490c0ba5c323c2953dfb6..cc76976bc53f24dd005aae3b51ce95e41ef45cb5` over `src/`: only `src/transactions/locks.rs` changed (+36/-1), inside the already-documented `acquire` plus one non-public test. No public-declaration or doc-comment changes were found in that range.
- Quantitative recount at the synced head, using the same declaration-level scan as the plan on the issue (public declarations whose nearest non-attribute line above starts with `///` or `/**`; public fields counted separately; `pub mod`/`pub use` counts overstate where the target file carries module docs; comment quality is not judged): all public declarations 2142 total / 535 documented / 1607 missing — `fn` 797/1181, `struct` 317/440, `enum` 102/119, `trait` 7/12, `type` 9/10, `const` 35/40, `mod` 198/198, `use` 142/142 (missing/total). Excluding `mod`/`use`: 1802 total / 1267 missing core items. Public fields: 1283 total / 1209 missing. These totals are identical to the counts at the old base.
- Named examples reproduce at the synced head: `DEFAULT_PAGE_SIZE` and `PraxisConfig` with its public fields in `src/config/config.rs` remain uncommented, the `PraxisConfig` re-export in `src/lib.rs` remains uncommented, `GraphQLRequest` and `execute_graphql` in `src/api/graphql/resolver.rs` remain documented while the `GraphQLRequest` fields remain uncommented, and `acquire` in `src/transactions/locks.rs` remains documented.
- Lint-absence recheck: no `missing_docs`/`missing-docs` attribute, Cargo lint entry, `RUSTDOCFLAGS`, or `cargo doc` step was found in `src/`, `Cargo.toml`, `.github/`, or `scripts/` at the synced head, and `docs/development.md` lists no cargo-doc gate. Undocumented public items therefore do not fail CI, and a whole-crate denial of `missing-docs` remains unsafe before the decision recorded in [Praxor #834](https://github.com/Astraive/praxor/issues/834).
- Exploratory diagnostic at `247b6b9af7c62e73a8b5c41b750ff2c49593d9f0`: `cargo doc --locked --jobs 2 --no-deps` with a unique task target directory exited 0 with 0 lines beginning `warning`. This is a diagnostic only, not a gate; `docs/development.md` prescribes no cargo-doc command.
- At that same synced head, `python scripts/governance.py check`, `python scripts/governance.py self-test`, and `cargo fmt --check` passed. Exact-head CI for the final refresh commit was still pending when this addendum was written; earlier-head results do not transfer to a new head.
- Remaining work is unchanged: the owner decision in Praxor #834 (prose-linked only) owns stable-API scope, fields/`mod`/`use` counting method, minimum comment content, and lint scope before any implementation task adds doc comments. Issue #170 remains open.
