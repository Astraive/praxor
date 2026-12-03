# H11 CAS serialization evidence

**Disposition:** H11 is not reproduced on the pinned current main. The historical source location is superseded by the current core group-commit owner; this report does not claim to have reproduced or identified the original historical failure.

## Scope and pinned source

- Owner: `Astraive/praxor`; issue [#154](https://github.com/Astraive/praxor/issues/154).
- Current main at investigation: `022406c762da89f7221490c0ba5c323c2953dfb6` (the evidence worktree was created from `origin/main` at this exact revision).
- The ticket cites `praxor/src/engine/core/engine.rs:179-199` and audit `FULL_AUDIT_REPORT.md:L97`, SHA-256 `194A32648A22CBC14227A50533C78BEBC09CAB9151C5B0F5F390412C6FC4C577`. No audit source commit is pinned in the ticket; the cited `FULL_AUDIT_REPORT.md` URL on current Poiesis main returned HTTP 404, so the historical implementation was not independently reconstructed.
- At current main, `src/engine/core/engine.rs:179-199` is `PraxisEngine::open`, not CAS. The current public `compare_and_swap` entry is `src/engine/core/engine.rs:467-483`; its condition is validated in `validate_write_condition` (`:501-525`). The committing leader acquires `write_serialization` before draining and validating the FIFO (`:644-703`), so a regular write admitted first publishes before a later CAS validates.
- The owner contract in [`docs/group-commit.md`](../../docs/group-commit.md) says CAS/optimistic commits are singleton barriers and validate against the preceding published state. The integrated FIFO/barrier implementation is already in merged [PR #27](https://github.com/Astraive/praxor/pull/27), tracked by closed [issue #14](https://github.com/Astraive/praxor/issues/14); its historical verification report records integration at `15d5b5961b75f910e696fef9643a56e5e0af301d`. That is prior implementation evidence, not a current full-suite result or proof of the original H11 cause.

## Minimal deterministic schedule

The new unit test `engine::core::group_commit_tests::cas_rejects_when_prior_regular_write_changes_expected_value` uses the existing `GroupCommit` test engine and a single key:

1. Commit `key = seed` (sequence 1).
2. Hold `write_serialization`; spawn ordinary `put(key, ordinary)` and wait for admission 2.
3. Spawn `compare_and_swap(key, expected=seed, value=cas)` and wait for admission 3.
4. Release the writer mutex so the two admitted requests execute in FIFO order.

**Contract oracle:** the ordinary write completes at sequence 2; because the published value is now `ordinary`, CAS must return `CompareAndSwapFailed`; the final value remains `ordinary`. A CAS success or final `cas` value would reproduce the reported stale-expectation hazard. The test observed the contract oracle and passed.

The existing `conditional_requests_validate_in_fifo_order_and_fail_individually` is the positive/control schedule: a regular write publishes `first`, CAS expecting `first` succeeds, a second CAS with that now-stale expectation fails, and a trailing ordinary write completes. It also passed. These tests establish only this in-process FIFO serialization boundary; they do not claim power-loss, cross-process, or broader transaction-version guarantees.

## Verification

Run on Linux `x86_64` (`7.3.6-arch1-2`), with one Cargo job and isolated `/tmp/praxor-154-cas-serialization-target`. The repository declares Rust `1.99.0`; the host actually used `rustc 1.100.1` / `cargo 1.100.1`, so this is not pinned-toolchain evidence.

```sh
CARGO_TARGET_DIR=/tmp/praxor-154-cas-serialization-target cargo test --locked --jobs 1 --lib cas_rejects_when_prior_regular_write_changes_expected_value
# passed: 1 test, 0 failed, 0 ignored, 763 filtered; test body 0.00s (initial compile 4m05s)

CARGO_TARGET_DIR=/tmp/praxor-154-cas-serialization-target cargo test --locked --jobs 1 --lib conditional_requests_validate_in_fifo_order_and_fail_individually
# passed: 1 test, 0 failed, 0 ignored, 763 filtered; test body 0.00s (incremental build 0.16s)
```

No full suite, formatter, Clippy, Windows run, stress loop, or historical failing revision was run. The prior report at `15d5b5961b75f910e696fef9643a56e5e0af301d` is explicitly historical.

## Current disposition and remaining gate

No runtime change or new implementation issue is justified by this current-head reproduction. The evidence supports “not reproduced on current main” for the narrow CAS-versus-earlier-regular-write schedule, not “the historical H11 was never present.”

As of 2026-12-03, GitHub reports issue #154 OPEN, parent #107, and natively blocked by [Poiesis #69](https://github.com/Astraive/poiesis/issues/69). This PR is evidence-only and must not close #154 or clear that blocker. Full acceptance remains open pending the blocker/owner gate. Independent review of PR #853 found no actionable findings. No native issue relationship was changed.
