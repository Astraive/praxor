# PRX-PLAN-001 (#316) — bounded M0 disposition (2026-12-03)

## Baseline and limits

Source baseline: Praxor `main` `022406c762da89f7221490c0ba5c323c2953dfb6`, confirmed as the fetched `origin/main` in the dedicated roadmap worktree. This is a point-in-time, report-only review of #316 and its first directly linked M0 segment: #104, #106 and #107. It is not an audit of all 71 direct descendants. Native GraphQL confirms #3 is also a direct #316 child, but its M7 milestone puts it outside this sampled M0 segment; it was consulted as phase-tracker context. The machine-readable row-level disposition is in [`2026-12-03-prx-plan-001-m0-checkpoint.csv`](2026-12-03-prx-plan-001-m0-checkpoint.csv).

## Native structure and readiness

- [#316](https://github.com/Astraive/praxor/issues/316) remains **open** and reports 35 of 71 issues completed. Authenticated GitHub GraphQL `issue(316).subIssues(first:100)` returned `totalCount: 71` and included #3, #104, #106 and #107 among its nodes. The issue's visible sub-issue list also includes #104, #106 and #107. Its readiness is Planned; it has no assignee, and its Projects metadata says **No projects**.
- [#104 / PRX-GOV-001](https://github.com/Astraive/praxor/issues/104) is a direct child of #316, M0, unassigned, and has no project membership shown. Authenticated GitHub REST reports native lifecycle `state=CLOSED`, `state_reason=COMPLETED`; the issue reader renders “Done.” This review did not independently rerun its acceptance checks or query a separate custom status field.
- [#106 / PRX-DEP-F0020794](https://github.com/Astraive/praxor/issues/106) is open, M0, unassigned, no project shown, with 0/3 child issues completed. Its current page says Planned. It states gates require approved upstream/interface evidence before dependent work becomes Ready; the issue records the three gates #108–#110 as open and the evidence PRs #823–#825 as not approving interfaces or moving consumers to Ready. Those gate issues and PRs were not individually re-fetched in this review, so that detailed dependency snapshot is attributed to #106's recorded activity, not newly certified here.
- [#107 / PRX-EP-AUDIT](https://github.com/Astraive/praxor/issues/107) is open, M0, unassigned, no project shown, and still reports 0/40 children completed. Its current page says Planned. The related [draft PR #856](https://github.com/Astraive/praxor/pull/856) describes a bounded ledger with evidence for 18 selected children and 22 explicitly pending. That report is partial evidence, not #107 acceptance or #316 acceptance.

Every viewed issue page (#316, #104, #106, #107) shows **No projects**. The Project #2 page (`https://github.com/orgs/Astraive/projects/2`) returned HTTP 404 through the read-only page reader, so I could not independently enumerate its items or field options. Do not infer that no other work is in Project #2; the observed gap is that this sampled parent and its three sampled direct children do not show project membership. This is a concrete failure against the roadmap's Project #2 metadata acceptance, not a claim that all descendant metadata is missing. No project edits were attempted.

## Existing phase tracker and evidence convention

[#3 / PRX-EXIST-003](https://github.com/Astraive/praxor/issues/3) is a direct child of #316, confirmed in the authenticated GraphQL sub-issue result above. It remains open at M7, unassigned and with no project shown, so it is outside this bounded M0 sample. It preserves its original phases, historical merged work, explicitly active work, and limits; it does not claim a completed product/release. Existing `docs/status-roadmap.md` explicitly distinguishes merged evidence from historical/draft work and says the roadmap is not release certification. `GIT.md` requires exact revision/platform/command/result evidence and says partial PRs must use `Refs`, not close broader parents. This checkpoint follows those conventions: it records issue metadata separately from evidence, avoids claims about unreviewed descendants, and keeps all broader scopes open.

Evidence pointers for this bounded snapshot:

| Item | Exact reference | Disposition/limit |
| --- | --- | --- |
| Source baseline | `022406c762da89f7221490c0ba5c323c2953dfb6` | Fetched `origin/main`; report-only inspection, no product checks run |
| Current parent and sampled children | Issues [#316](https://github.com/Astraive/praxor/issues/316), [#104](https://github.com/Astraive/praxor/issues/104), [#106](https://github.com/Astraive/praxor/issues/106), [#107](https://github.com/Astraive/praxor/issues/107) | Current reader snapshots; no exhaustive descendant or dependency audit |
| Native relationships | Authenticated GitHub GraphQL `issue(316).subIssues(first:100)` | `totalCount: 71`; the returned nodes include #3, #104, #106 and #107; only the three sampled M0 children are assessed here |
| Partial audit evidence | [PR #856](https://github.com/Astraive/praxor/pull/856), head `ac307fc1f027bdd18b7981845e3c792177a3ab08` | Draft; its body says 18 selected findings have evidence and 22 remain pending; not a completed audit |
| Project metadata | Project #2 URL above and Projects sections on the four sampled issue pages | Page reader returned 404; sampled issue metadata each says No projects; membership/fields outside sample unverified |
| Existing phase tracker | [Issue #3](https://github.com/Astraive/praxor/issues/3) and `docs/status-roadmap.md` | Context only; no new claim that old checks were rerun |

## Disposition

Record the gap: the sampled #316 M0 slice has no visible Project #2 membership, while #316 acceptance explicitly requires Project #2 metadata. The private/unavailable Project page prevents checking broader membership or correcting it here. Do not mark #316 Ready/accepted, do not close it, and do not infer that its other 67 direct descendants are complete or properly gated. No distributed or performance readiness was promoted. The CSV marks uninspected work as out of scope/pending rather than inventing dispositions.

This report and CSV document only the bounded review; they do not satisfy the all-workstream matrix or release evidence index, and they do not certify the other 67 direct descendants. #316 remains **open and NOT ACCEPTED**. No issue state, milestone, relationship, project field, or code behavior was changed.
