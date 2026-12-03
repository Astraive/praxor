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
