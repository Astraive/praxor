# Issue #109 consumer interface evidence

Status: Draft; unresolved and blocked
Owner: Astraive/praxor (engine interface evidence)
Issue: https://github.com/Astraive/praxor/issues/109
Evidence revision: current issue snapshots read 2026-12-02; repository base `main` (no source changes asserted)

## Summary

This artifact records the current interface-admission evidence for the 35 consumers named in [Praxor #109](https://github.com/Astraive/praxor/issues/109). It is a readiness ledger, not an approved interface contract, compatibility release, or acceptance of any consumer. All listed consumer issues remain open; consumer feature issues are draft/planned and their parent workstreams remain open. Every consumer remains **blocked** on this gate and the missing evidence below.

## Current upstream evidence and ownership boundary

- [Praxor #60](https://github.com/Astraive/praxor/issues/60) is closed. Its ratified ownership contract assigns parser, binding/type rules, logical IR, planning, execution, catalog semantics to Praxor; Poiesis owns product/session/authorization/protocol context; PoiesisQL is optional tooling/explain presentation; Pit has a separate history capability. This establishes broad ownership, **not a stable, versioned engine API for these consumers**.
- [Praxor #61](https://github.com/Astraive/praxor/issues/61) is closed with bounded canonical SELECT compilation/capability rejection evidence. It is not a general SQL/API compatibility guarantee or product route.
- [Praxor #62](https://github.com/Astraive/praxor/issues/62) is closed for a bounded retained-view fixture gateway. Its issue explicitly limits this to a process-local catalog and fixture route; it does not establish persisted schema, general protocol routing, or marketplace/extension APIs.
- [Praxor #63](https://github.com/Astraive/praxor/issues/63) remains open. Persisted schema/catalog DDL, durable catalog-bound mutation and broader data membership therefore remain unresolved.
- No evidence in those issues publishes a stable engine-interface version, a **consumer-facing, versioned engine-interface compatibility policy/artifact**, capability matrix release, or consumer-pinned version for these 35 tickets. Praxor #60 separately freezes generic public compatibility (preserve signatures/re-exports or review additive adapters/deprecation) and uses public-import/serde fixtures; that rule is distinct from the missing consumer-facing, versioned engine-interface policy/artifact. Do not infer such an artifact from merged query slices.

**Boundary:** Praxor owns canonical query/storage semantics and must publish the versioned interface and capability evidence. Poiesis owns product/runtime/session/auth/protocol; poiesis-wasm owns portable host/ABI and capability policy; poiesisql owns advisory tooling/adapters; poietica owns UI behavior. Consumers must not reimplement or claim canonical engine semantics. This ownership map is not an ABI/API contract.

## Per-consumer readiness checklist

All rows: **OPEN / planned or draft / BLOCKED** as of the linked issue snapshots read 2026-12-02. “Gap” identifies the missing current evidence at that consumer boundary; it does not assert implementation behavior beyond the issue's stated scope.

| Consumer | Current owner boundary | Exact unresolved gap | Status |
| --- | --- | --- | --- |
| [Poiesis #935 — Plugin marketplace](https://github.com/Astraive/poiesis/issues/935) | Poiesis product/runtime | No reviewed marketplace API contract/fixtures; no versioned Praxor interface or capability pin for an extension consumer. | Open; blocked |
| [Poiesis #937 — Connector marketplace](https://github.com/Astraive/poiesis/issues/937) | Poiesis product/runtime | No reviewed connector input/result, failure, or version contract; engine-owned semantics have no stable consumer-pinned version. | Open; blocked |
| [Poiesis #939 — Template marketplace](https://github.com/Astraive/poiesis/issues/939) | Poiesis product/runtime | No reviewed template lifecycle/data contract or fixtures; no versioned engine interface/capability evidence to bind templates to. | Open; blocked |
| [Poiesis #940 — Agent marketplace](https://github.com/Astraive/poiesis/issues/940) | Poiesis product/runtime | No reviewed agent extension/runtime contract, fixtures, or version boundary; #60 ownership is not an agent ABI. | Open; blocked |
| [Poiesis #941 — Dashboard marketplace](https://github.com/Astraive/poiesis/issues/941) | Poiesis product/runtime | No reviewed dashboard contract/fixtures or stable engine capability/version source for dashboard integration. | Open; blocked |
| [Poiesis #942 — Schema marketplace](https://github.com/Astraive/poiesis/issues/942) | Poiesis product/runtime; schema semantics in Praxor | No approved schema artifact/version or persisted schema contract; Praxor #63 remains open. | Open; blocked |
| [Poiesis #943 — Integration marketplace](https://github.com/Astraive/poiesis/issues/943) | Poiesis product/runtime | No reviewed integration API/error contract and no versioned engine interface/capability pin. | Open; blocked |
| [Poiesis #944 — Custom plugins](https://github.com/Astraive/poiesis/issues/944) | Poiesis product/runtime | No reviewed plugin API/lifecycle/permission contract or versioned engine extension boundary. | Open; blocked |
| [Poiesis #946 — Auth extensions](https://github.com/Astraive/poiesis/issues/946) | Poiesis session/auth | No reviewed auth-extension contract, authorization/error fixtures, or stable engine capability version to consume. | Open; blocked |
| [Poiesis #947 — Billing plugins](https://github.com/Astraive/poiesis/issues/947) | Poiesis product/runtime | No reviewed billing input/result/failure contract or engine interface version; no billing behavior is evidenced. | Open; blocked |
| [Poiesis #949 — Monitoring plugins](https://github.com/Astraive/poiesis/issues/949) | Poiesis product/runtime/operations | No reviewed monitoring API/event/limit contract or versioned engine capability evidence. | Open; blocked |
| [Poiesis #971 — Compliance plugins](https://github.com/Astraive/poiesis/issues/971) | Poiesis product/runtime/operations | No reviewed compliance evidence/input/error contract or versioned engine interface; compliance guarantees are unproven. | Open; blocked |
| [Poiesis #279 — Developer Experience responsibility](https://github.com/Astraive/poiesis/issues/279) | Poiesis tooling/operations | Parent workstream is planned/open; listed tooling children still lack approved contracts and version-pinned engine interface evidence. | Open; blocked |
| [Poiesis #811 — Local-First and Edge responsibility](https://github.com/Astraive/poiesis/issues/811) | Poiesis product; portable host in poiesis-wasm | Parent workstream is planned/open; edge consumers lack the upstream version/capability evidence. WASM runtime boundary remains unratified. | Open; blocked |
| [Poiesis #813 — Marketplace and Extensions responsibility](https://github.com/Astraive/poiesis/issues/813) | Poiesis product/runtime | Parent is planned/open; its listed consumers have draft contracts, not an approved/versioned engine interface or release evidence. | Open; blocked |
| [poiesis-wasm #188 — Browser storage sync](https://github.com/Astraive/poiesis-wasm/issues/188) | poiesis-wasm portable host/storage | No reviewed browser persistence/sync contract or engine version pin; WASM #2 and #31 leave host capability choices unresolved. | Open; blocked |
| [poiesis-wasm #189 — WASM extensions](https://github.com/Astraive/poiesis-wasm/issues/189) | poiesis-wasm portable host/ABI | No reviewed extension ABI or versioned engine binding. No guest runtime, WASI version, fuel API, or browser durability guarantee has been selected. | Open; blocked |
| [poiesis-wasm #31 — Browser worker and WASI capability matrix](https://github.com/Astraive/poiesis-wasm/issues/31) | poiesis-wasm portable host/ABI | Issue remains open/draft; profiles, storage/clock/random/network/thread/limit capabilities and errors are unratified. Explicitly no guest runtime, WASI version, or fuel API selected. | Open; blocked |
| [poiesis-wasm #186 — Local-First and Edge responsibility](https://github.com/Astraive/poiesis-wasm/issues/186) | poiesis-wasm portable host | Parent is planned/open; child browser storage work depends on the unresolved #2 host boundary and lacks a versioned engine interface. | Open; blocked |
| [poiesis-wasm #187 — Marketplace and Extensions responsibility](https://github.com/Astraive/poiesis-wasm/issues/187) | poiesis-wasm portable host/ABI | Parent is planned/open; WASM extension contracts are draft and the runtime/ABI/version and resource enforcement remain unsettled. | Open; blocked |
| [poiesisql #200 — VS Code extension](https://github.com/Astraive/poiesisql/issues/200) | poiesisql advisory tooling | No reviewed editor contract/fixtures or versioned engine adapter/capability source; PQL #2 portable preserved-source baseline remains open. | Open; blocked |
| [poiesisql #201 — JetBrains plugin](https://github.com/Astraive/poiesisql/issues/201) | poiesisql advisory tooling | No reviewed editor/diagnostic contract or engine interface pin; PQL #2 baseline and release work remain open. | Open; blocked |
| [poiesisql #202 — Migration generator](https://github.com/Astraive/poiesisql/issues/202) | poiesisql tooling; schema authority in Praxor | No approved migration input/output contract or persisted schema/version behavior; Praxor #63 and PQL #2 remain open. | Open; blocked |
| [poiesisql #34 — Engine capability matrix](https://github.com/Astraive/poiesisql/issues/34) | poiesisql optional engine adapter | Matrix and optional canonical validation remain planned; no released/pinned capability artifact or stable engine API version. PQL #2 baseline is open. | Open; blocked |
| [poiesisql #174 — Developer Experience responsibility](https://github.com/Astraive/poiesisql/issues/174) | poiesisql advisory tooling | Parent remains planned/open; editor/migration consumers need approved contracts, portable baseline and engine release/version evidence. | Open; blocked |
| [poiesisql #26 — Structured builders](https://github.com/Astraive/poiesisql/issues/26) | poiesisql builders; semantics in Praxor | Typed builders/execution parity are planned; no consumer-pinned API/capability version or completed PQL baseline. | Open; blocked |
| [poiesisql #27 — Engine adapters and execution parity](https://github.com/Astraive/poiesisql/issues/27) | poiesisql adapter; engine semantics in Praxor | Adapter/capability/parity children are planned; no stable versioned engine adapter release or parity evidence; PQL #2 remains open. | Open; blocked |
| [poiesisql #28 — Explain adapter/rendering](https://github.com/Astraive/poiesisql/issues/28) | poiesisql presentation; planner in Praxor | Public explain schema adapter and actual-vs-estimated presentation remain planned; no stable engine schema/API version. | Open; blocked |
| [poiesisql #29 — Formatter lexical scope](https://github.com/Astraive/poiesisql/issues/29) | poiesisql advisory formatter | Formatter lexical behavior is planned; no pinned canonical grammar/capability version for equivalence checks; portable baseline/release work remains open. | Open; blocked |
| [poiesisql #30 — Portable tooling baseline/release](https://github.com/Astraive/poiesisql/issues/30) | poiesisql package/release | Parent remains open/planned; clean-checkout, downstream/package evidence and release compatibility are not complete. #2 also remains open. | Open; blocked |
| [poiesisql #42 — Advisory lint](https://github.com/Astraive/poiesisql/issues/42) | poiesisql advisory lint | Lint diagnostics/scope are planned; no canonical grammar/capability version, and lint cannot certify execution. PQL baseline/release remains open. | Open; blocked |
| [poietica #270 — Web console](https://github.com/Astraive/poietica/issues/270) | poietica UI; runtime/session API in Poiesis | No reviewed UI/API permission/lifecycle contract or stable engine capability/version; only draft spec scope exists. | Open; blocked |
| [poietica #271 — Desktop app](https://github.com/Astraive/poietica/issues/271) | poietica UI; runtime/session API in Poiesis | No reviewed desktop interaction/platform/API contract or versioned engine capability pin. | Open; blocked |
| [poietica #272 — Schema designer](https://github.com/Astraive/poietica/issues/272) | poietica UI; schema authority in Praxor | No reviewed designer-to-schema operation contract; durable schema operation remains open in Praxor #63. | Open; blocked |
| [poietica #273 — Visual query builder](https://github.com/Astraive/poietica/issues/273) | poietica UI; query semantics in Praxor | No reviewed UI/query/API contract or stable engine capability version; no basis to claim generated queries are executable. | Open; blocked |

## Admission decision and required evidence

**Decision: NOT ADMITTED.** Keep #109 and all 35 consumers unresolved/blocked. The broad ownership decision in #60 is accepted as an ownership boundary only; it cannot substitute for a stable engine API/version. Do not claim that a consumer is ready or that #109's acceptance criteria pass.

Before reconsidering admission, Praxor must publish an approved, versioned interface/capability artifact with compatibility rules and exact evidence, and each consumer must identify the version/capabilities it requires and its owning API boundary. WASM additionally needs ratified host/guest/WASI/resource contracts; PQL needs its portable source baseline, adapter/parity and release evidence; consumers need their draft contract and verification tasks completed. Persisted schema-dependent consumers must also account for open #63. This record specifies no ABI/API version, capability level, runtime, WASI version, or release guarantee.

## Verification and scope limits

No checks, tests, builds, formatting, or runtime probes were run for this documentation evidence ledger. The issue snapshots and linked prerequisite records are the evidence. Re-read current issue state and the eventual approved versioned artifacts before changing any row or readiness decision.
