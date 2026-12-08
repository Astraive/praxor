# Query readiness evidence for Praxor #110

**Evidence version:** reviewed 2026-12-02 against Praxor `89cbf759542ac212c0bad978ba38f30689154dd`, `docs/query-readiness.md`, and current GitHub issue records linked below. The source file is the existing canonical readiness guide; this issue-specific artifact records its evidence against the exact #110 consumer set. It is not a feature contract, approval, implementation, or readiness waiver.

## Gate result

**Unresolved; all 29 consumers remain blocked.** The authenticated GraphQL relationship audit reported by the parent confirms native #110 blocking edges to every consumer listed below; graph audit is satisfied. No relationships or issue states were changed here. The source gate #110 remains open and no consumer is accepted by this evidence record.

## Versioned upstream evidence and limits

| Evidence | Current classification | Exact supported surface / limit |
| --- | --- | --- |
| Praxor #60, Q0 ownership and readiness contract | Supported ownership decision; query modules remain experimental | Praxor owns canonical query semantics and semantic catalog rules. Poiesis owns product/session, authorization, protocol, and runtime context; Poietica is a product/API consumer; Pit separately owns reviewed durable history; optional PQL is tooling, not a second compiler/catalog authority. This ownership statement does not imply feature completion or stable APIs. |
| Praxor #61, Q1 bounded compiler | Experimental, bounded engine capability | Engine-owned typed compilation for single-collection SELECT projection/filter subset and read-only EXPLAIN artifact, with typed parameters and deterministic capability refusals. It is not a product route, persisted catalog, or general SQL engine. **Graph traversal, vector search, and full-text/search are not supported by this contract.** No consumer-specific feature/version contract has been approved. |
| Praxor #62, Q2 retained-view gateway | Experimental, process-local retained-view fixture only | A bounded scan-only fixture gateway over a retained core view and detached process-local catalog. It is not a persisted catalog, product endpoint, general maintained accelerator, durable history, or portable consumer contract. |
| Praxor #63, Q3 catalog operation | Open; no persisted catalog operation | The single persisted schema/catalog operation remains under design/implementation gates. No persisted catalog, durable schema/data atomicity, or catalog-bound consumer contract is evidenced. |
| `docs/query-readiness.md` | Existing canonical readiness source | Describes experimental query modules; legacy GraphQL/REST query paths return plan-shaped data rather than proving stored-row execution. Q0 characterization on an in-memory provider is not durable or product-route evidence. The bounded #61 and #62 evidence above does not supersede these limits. |

## Consumer-by-consumer readiness checklist

“Open / draft specification” reflects each feature issue's current state and readiness declaration, not an inferred implementation state. For discovery parents, “open / planned epic” is their declared readiness. The owning boundary is taken from each issue's scope; source-section placement does not transfer ownership. The exact feature/version assumptions and implementation evidence remain absent in each row.

| Consumer | Consumer and owner boundary | Current issue evidence | Supported / experimental / absent for this consumer | Gate decision |
| --- | --- | --- | --- | --- |
| [Poietica #240](https://github.com/Astraive/poietica/issues/240) | Developer Experience coordination; Poietica | Open, planned epic; children #274–#279 | Shared #60 ownership only. No consumer feature/version contract or shipped behavior evidenced. | Blocked; no feature acceptance. |
| [Poietica #274](https://github.com/Astraive/poietica/issues/274) | Graph explorer; Poietica UI/API boundary | Open, draft specification (`needs-spec`) | #61 excludes graph traversal; #62 is only a process-local fixture. Graph explorer API, data/result, permissions, accessibility, and lifecycle contract absent. | Blocked. |
| [Poietica #275](https://github.com/Astraive/poietica/issues/275) | Vector search playground; Poietica UI/API boundary | Open, draft specification (`needs-spec`) | #61 excludes vector search; #62 is only a process-local fixture. UI/API capability and vector result/version contract absent. | Blocked. |
| [Poietica #276](https://github.com/Astraive/poietica/issues/276) | Realtime debugger; Poietica UI/API boundary | Open, draft specification (`needs-spec`) | #60 places runtime/session/protocol context outside Praxor; no realtime debugger endpoint, event/version contract, or feature evidence. | Blocked. |
| [Poietica #277](https://github.com/Astraive/poietica/issues/277) | Auth debugger; Poietica authorization/UI boundary | Open, draft specification (`needs-spec`) | #60 assigns authorization/product context to Poiesis; no consumer authorization/debugger API or permission contract evidenced. | Blocked. |
| [Poietica #278](https://github.com/Astraive/poietica/issues/278) | Permission debugger; Poietica authorization/UI boundary | Open, draft specification (`needs-spec`) | #60 assigns authorization/product context to Poiesis; no permission evaluator/debugger contract or versioned outcome evidenced. | Blocked. |
| [Poietica #279](https://github.com/Astraive/poietica/issues/279) | Workflow debugger; Poietica UI/API boundary | Open, draft specification (`needs-spec`) | No workflow execution/debug API, lifecycle, or versioned result contract evidenced by #60–#62. | Blocked. |
| [Poietica #339](https://github.com/Astraive/poietica/issues/339) | Local-First and Edge coordination; Poietica | Open, planned epic; child #340 | Shared ownership only; no cross-product sync/conflict feature contract evidenced. | Blocked; no feature acceptance. |
| [Poietica #340](https://github.com/Astraive/poietica/issues/340) | Sync conflict UI; Poietica UI/API boundary | Open, draft specification (`needs-spec`) | Pit owns separately reviewed durable history/merge semantics; #60–#63 do not define UI conflict resolution. API, stale-head behavior, and UI contract absent. | Blocked. |
| [Praxor #765](https://github.com/Astraive/praxor/issues/765) | Local-First and Edge coordination; Praxor engine | Open, planned epic; children #802–#810 | Canonical engine ownership is supported by #60; the epic's listed capabilities are not implementation evidence. No local-first release contract evidenced. | Blocked; no feature acceptance. |
| [Praxor #766](https://github.com/Astraive/praxor/issues/766) | Marketplace and Extensions coordination; Praxor engine | Open, planned epic; children #811–#817 | Canonical engine ownership is supported by #60; extension host/ABI and compatibility are not evidenced by #61/#62. | Blocked; no feature acceptance. |
| [Praxor #802](https://github.com/Astraive/praxor/issues/802) | Local embedded database; Praxor storage/query engine | Open, draft specification (`needs-spec`) | #61 supplies experimental bounded compiler; #62 a fixture gateway; #63 has no persisted catalog. Embedded database's durable transaction/snapshot contract absent. | Blocked. |
| [Praxor #803](https://github.com/Astraive/praxor/issues/803) | Offline writes; Praxor storage engine | Open, draft specification (`needs-spec`) | No offline write queue, conflict/replication semantics, or versioned recovery contract in #60–#63. | Blocked. |
| [Praxor #804](https://github.com/Astraive/praxor/issues/804) | CRDT records; Praxor data semantics | Open, draft specification (`needs-spec`) | No CRDT type, merge law, or wire/version contract in #60–#63. | Blocked. |
| [Praxor #805](https://github.com/Astraive/praxor/issues/805) | Local cache; Praxor engine/storage boundary | Open, draft specification (`needs-spec`) | No cache coherence/invalidation contract or consumer version evidence in #60–#63. | Blocked. |
| [Praxor #806](https://github.com/Astraive/praxor/issues/806) | Local query engine; Praxor query engine | Open, draft specification (`needs-spec`) | Only #61's experimental bounded SELECT/EXPLAIN subset is evidenced; product routing, persisted catalog, general local query compatibility absent. | Blocked. |
| [Praxor #807](https://github.com/Astraive/praxor/issues/807) | Local graph traversal; Praxor query engine | Open, draft specification (`needs-spec`) | Graph traversal is outside #61's bounded SELECT and explicitly unsupported; no traversal contract/evidence. | Blocked. |
| [Praxor #808](https://github.com/Astraive/praxor/issues/808) | Local vector search; Praxor query engine | Open, draft specification (`needs-spec`) | Vector search is outside #61's bounded SELECT and explicitly unsupported; no vector search contract/evidence. | Blocked. |
| [Praxor #809](https://github.com/Astraive/praxor/issues/809) | Edge storage; Praxor storage engine | Open, draft specification (`needs-spec`) | No edge-storage deployment/consistency/version contract in #60–#63. | Blocked. |
| [Praxor #810](https://github.com/Astraive/praxor/issues/810) | Encrypted local storage; Praxor storage engine | Open, draft specification (`needs-spec`) | No encryption-at-rest format, key lifecycle, threat model, or compatibility contract in #60–#63. | Blocked. |
| [Praxor #811](https://github.com/Astraive/praxor/issues/811) | Native extensions; Praxor engine extension boundary | Open, draft specification (`needs-spec`) | No native extension ABI, safety, versioning, or compatibility evidence. | Blocked. |
| [Praxor #812](https://github.com/Astraive/praxor/issues/812) | Query extensions; Praxor query engine extension boundary | Open, draft specification (`needs-spec`) | #61 compiler is experimental, bounded, and not an extension API; query extension contract absent. | Blocked. |
| [Praxor #813](https://github.com/Astraive/praxor/issues/813) | Index extensions; Praxor index/storage boundary | Open, draft specification (`needs-spec`) | #62 production path is scan-only; no maintained index extension contract or compatibility evidence. | Blocked. |
| [Praxor #814](https://github.com/Astraive/praxor/issues/814) | Storage extensions; Praxor storage boundary | Open, draft specification (`needs-spec`) | No storage extension ABI, durability or compatibility contract evidenced. | Blocked. |
| [Praxor #815](https://github.com/Astraive/praxor/issues/815) | Search extensions; Praxor query/search boundary | Open, draft specification (`needs-spec`) | Search/full-text is outside #61's bounded SELECT; no search extension contract/evidence. | Blocked. |
| [Praxor #816](https://github.com/Astraive/praxor/issues/816) | Vector extensions; Praxor query/index boundary | Open, draft specification (`needs-spec`) | Vector search is outside #61's bounded SELECT; no vector extension contract/evidence. | Blocked. |
| [Praxor #817](https://github.com/Astraive/praxor/issues/817) | Graph algorithms as plugins; Praxor query/extension boundary | Open, draft specification (`needs-spec`) | Graph traversal is outside #61's bounded SELECT; no plugin ABI, traversal semantics, or compatibility contract evidenced. | Blocked. |
| [Pit #310](https://github.com/Astraive/pit/issues/310) | Local-First and Edge coordination; Pit merge/history | Open, planned epic; child #311 | #60 assigns Pit separately reviewed durable history; no local-first conflict-resolution feature is implied. | Blocked; no feature acceptance. |
| [Pit #311](https://github.com/Astraive/pit/issues/311) | Conflict resolution; Pit merge/history boundary | Open, draft specification (`needs-spec`) | Existing canonical merge ownership is pointed to by the issue, but #110's query evidence supplies no merge fixtures or contract-version verification. Pit-specific gap review remains pending. | Blocked. |

## Checklist and disposition

- [x] Exact 29-consumer scope recorded; parent-confirmed GraphQL native blocking-edge audit satisfied.
- [x] Each consumer's current issue status and declared owner boundary recorded.
- [x] Exact shared evidence separated into supported ownership, experimental bounded engine behavior, fixture-only retained view, and absent persisted catalog/consumer contracts.
- [ ] Consumer feature/version assumptions verified against approved contracts and consumer fixtures.
- [ ] Upstream #63 persisted catalog contract/evidence complete.
- [ ] All consumers unblocked or independently evidenced as ready.

The unchecked items are acceptance blockers, not implicit approvals. #110 and every unresolved consumer remain blocked; this artifact does not claim acceptance complete.
