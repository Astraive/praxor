# praxor contribution foundation

Status: contribution foundation; this rollout is explicitly authorized for direct publication to main after focused review and verification. Routine changes use linked PRs.
Owner: Astraive/praxor
Issue: https://github.com/Astraive/praxor/issues/104
Baseline revision: 4a276cfaca0ee6291f965f8788e0d8ca905c7682

## Intent and scope

Provide truthful repository-specific README, maintainer GIT notes, concise AGENTS instructions, architecture/development/status docs and a reproducible contribution workflow. This repository's owning surfaces are storage, transactions, query compilation, catalog, retrieval and replication. Existing product implementation and build/evidence workflows remain separate acceptance boundaries.

## Requirements and design

1. README and docs distinguish committed behavior, local unpublished work and target architecture. AGENTS is a short entry point; detailed policy belongs in GIT/docs.
2. Task, bug, epic, specification, spike and verification forms capture concrete scope, requirements, fixtures, acceptance, references, dependencies and tracking. Maintainers configure native parent/blocker links and actual metadata; prose IDs alone are insufficient.
3. Issue type/area/priority/size/platform labels, milestone and Project #2 values agree. Todo does not imply specification approval or implementation readiness. Use Astraive organization issue types where available; repository labels remain available for metadata that the host cannot represent.
4. New commit subjects use type(scope): message, with at most 120 characters. The validator checks subject form and rejects Co-authored-by trailers; contributors use accurate Git identities, with no identity imposed by repository policy.
5. A POSIX commit-msg hook supports Git Bash/Linux/macOS with Python 3.12+. CI checks the actual PR head with full history and reads PR JSON as inert data, using read-only permissions. Existing product CI remains intact.
6. PRs link an actual owning issue and an existing in-repo spec path or HTTPS spec URL; a not-applicable exemption needs a reason. Required evidence sections and canonical ticket title are checked.
7. Routine changes use independent review and current-head checks before a normal non-squash merge. A focused documentation/governance change may be directly pushed only with explicit maintainer authorization and after required verification; branch protection is never bypassed. Close only the completed scope and clean up its branch.
8. One-time issue publication scripts, catalogs, credentials and run ledgers stay outside this repository.

## Definition of Ready

An implementation leaf is Ready when its owner, current evidence revision, problem, scope and exclusions are concrete; it has at least two independently falsifiable requirements, acceptance criteria and positive, negative and boundary/fault cases with independent expected outcomes; actual and proposed paths, compatibility, limits and authority boundaries are clear; the contract is approved in a spec or settled in the issue; prerequisites and parentage are represented by native relationships; and labels, milestone and Project #2 fields match. A spike can be Ready to investigate an unresolved contract only with bounded questions, alternatives, deliverable and decision criteria. Todo alone is not Ready.

## Definition of Done

An issue is Done when every scoped criterion is independently evidenced at the reviewed head, contract and behavior agree, applicable focused/integration/platform/governance/required CI gates pass with exact revision, commands, platform and results recorded, docs and limitations are accurate, review findings are resolved, and normal integration and native tracking reflect only completed scope. A spike is Done when its bounded investigation records evidence-backed answers, alternatives and recommendation or decision; this does not assert implementation acceptance.

## Verification and limits

The governance self-tests accept conventional/merge and CRLF messages and arbitrary contributor identities; they reject malformed subjects, Co-authored-by trailers, missing issue/spec metadata and broken checked Markdown targets. Local relative inline/reference Markdown links are checked; remote page availability, heading anchors, server-required check settings, Project permissions and semantic completeness still require review/readback. Governance validation runs on Linux and Windows. Documentation checks do not prove engine/runtime/UI/WASM behavior.

## Acceptance

- [ ] Custom documentation accurately describes this repo and links to real owning work; Ready/Done criteria and the dedicated spike form agree.
- [ ] Local governance checks and new-commit/PR cases pass; hook shebang/mode and Linux/Windows governance validation are verified, including rejection of Co-authored-by trailers.
- [ ] Independent review resolves factual and governance findings at the tested head.
- [ ] The authorized publication route is verified (routine PR merge, or explicitly authorized direct push); commit author/committer identity is accurate, no co-author trailer is present, and completed scope is reflected in GitHub tracking.
