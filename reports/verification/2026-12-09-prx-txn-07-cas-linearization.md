# PRX-TXN-07 CAS linearization proof register

**Disposition:** CAS linearization against every admitted writer path is
characterized at the pinned head below. No defect was reproduced and no
production code changed. This register does not assert serializable
optimistic isolation (decision D1 is pending an owner ruling), and it
makes no cross-process or power-loss claim. Refs #123 only;
non-terminating for #123. Refs #154 only; non-terminating for #154 —
#154 stays OPEN pending this proof; review decides terminal wording.

## Scope and pinned source

- Owner: `Astraive/praxor`; ticket [#123](https://github.com/Astraive/praxor/issues/123)
  (`[PRX-TXN-07] Prove CAS linearization against every admitted writer path`, M1).
- Base: `origin/main` `2120fced1a210ca7b3ee1f706d97e602ab9d3db3` (re-pinned
  after fetch). Drift check `cb5ded1..2120fce` over `engine.rs`,
  `group_commit.rs`, `optimistic.rs`, `docs/group-commit.md` is empty; only
  the #853 test+report landed in between.
- Code head for verification: `10ee768d163ea3acacfbc6213c2918131d35ea58`
  (slice 1 `fdfa47d`, slice 2 `10ee768`; this report is slice 3, docs-only,
  so test code is unchanged). Diff base..code-head touches only
  `src/engine/core/group_commit_tests.rs`.
- Plan: [#123 comment 7533026258](https://github.com/Astraive/praxor/issues/123#issuecomment-7533026258)
  (obligations O1-O7, fixtures T1-T8, decisions D1-D4). Narrow predecessor
  evidence: [#853](https://github.com/Astraive/praxor/pull/853) report
  `reports/verification/2026-12-03-h11-cas-serialization.md`.

## Stale-premise corrections (re-verified at pin)

| Premise in ticket body | Verdict at `2120fce` | Evidence |
| --- | --- | --- |
| "local CAS takes `cas_serialization` while `write_batch` enters `write_batch_inner` directly" | Wrong/superseded: neither symbol exists under `src/` (grep empty this pass). CAS, Put/Delete/Merge, and optimistic commit converge on `write_batch_conditioned`. | `src/engine/core/engine.rs:467-483` (CAS), `:432-465` (Put/Delete/Merge), `:489-499`, `:527-550` |
| Historical H11 implies a live defect | Not reproduced for the #154 schedule; historical cause still unestablished. Do not cite the old audit as current defect evidence. | #853 report disposition; `group_commit_tests.rs:192` |
| CAS validation could run beside ordinary writes | Satisfied-by-design: conditioned requests are fence-singletons; validation reads the published snapshot only; the leader holds `write_serialization` from before drain/validate through WAL sync and memtable publication. | `src/engine/core/group_commit.rs:57-65,275-295`; `engine.rs:645,653,702,788-843,857-858` |
| Old region `engine.rs:179-199` is CAS | That region is now `PraxisEngine::open` (`open` at `:187`). The sole `compare_exchange` under `src/` is the snapshot atomic, not the CAS path. | `src/memory/snapshot.rs:32` (only hit) |

## Proof-obligation register

Verdicts: **proven** = fixture- or argument-backed at this pin;
**current-behavior** = pins observed policy pending an owner decision;
**unproven — non-claim** = explicitly not claimed.

| Obligation | Evidence (test / code) | Verdict |
| --- | --- | --- |
| O1: validate→publish window (read-pause) | Argument: leader locks `write_serialization` (`engine.rs:645`) before `drain` (`:653`), validates (`:702` against snapshot-only resolution `:509-520`), appends+syncs WAL (`:793`, `:805`), publishes memtable and advances snapshot (`:823-843`, `memtable.apply` at `:827` is the only runtime apply besides replay at `:353`), finishes and drops the guard (`:857-858`). Reverse-schedule fixture T1 (`group_commit_tests.rs:240`). Honest limit: fixtures pause writers *before admission* (externally held `write_serialization` + admission-metric barrier, the #154 pattern); none pauses between `:702` and `:823` — there is no seam to inject there. | **proven by argument + characterization (no intra-window injection claimed)** |
| O2: predecessors beyond Put | Delete T2 (`:265`), Merge T3 (`:302`, default `append_bytes`), multi-op atomic batch T4 (`:334`), cross-condition T8 (`:422`, both directions). Overlay is Record-only (`engine.rs:685`, read `:721-736`, extended `:758-759`) and the User branch (`:700-702`) never consults it; fences are singletons (`group_commit.rs:57-65,275-295`) so no intra-group predecessor can be missed. Record-as-predecessor: register-only limitation per D2 (Record ops target record column families the User CAS branch never reads; no same-key predecessor is expressible — see Decisions). `PutWithExpiry` predecessors are time-dependent at validation and out of scope. | **proven** for Put/Delete/Merge/batch/cross-condition; Record predecessor **current-behavior limitation**; expiry **unproven — non-claim** |
| O3: optimistic isolation policy | `OptimisticTransaction` stores only engine/snapshot/batch (`src/transactions/optimistic.rs:11-15`); `get` (`:30-90`) records no read set; validation checks only write-set keys (`engine.rs:1229-1249` → `TransactionConflict{cf,key}`). T6 (`group_commit_tests.rs:515`) pins disjoint-read commit under current policy; T7 (`:472`) pins first-conflict determinism + publish-nothing. No Abort/Retry API exists: `commit` consumes `self`, retry is a fresh transaction by the caller. | **current-behavior** (write-write OCC pinned; D1 owner decision pending — does NOT assert serializable intent) |
| O4: CAS reopen | T5 (`group_commit_tests.rs:375`): FIFO winner persists across reopen (sequence 2), stale CAS fails after reopen, winner CAS value persists after a second reopen (sequence 3). Replay applies WAL at open under the writer lease (`engine.rs:189,353`). | **proven** (process-restart only) |
| O5: cross-process / power-loss | Single-writer exclusion is by `WriterLease` (`src/writer_lease.rs:55`, `AlreadyOpen`; acquired `engine.rs:189`): lease-only, no concurrent cross-process CAS claim. Durability ordering is code argument only: append (`engine.rs:793`) → sync (`:805`; skipped under `Never` for non-`Durable` at `:798-804`) → publish (`:823-843`) → finish/ack (`:857`). `docs/group-commit.md:44` states tests do not simulate power loss; reopen fixtures prove process-restart only. | **unproven — non-claim** (both) |
| O6: individual failure / multi-conflict | Per-request errors are collected without aborting group mates (`engine.rs:766`); #154 pins CAS individual failure in FIFO sequence (`group_commit_tests.rs:128`) and Put-before-CAS rejection (`:192`); CAS-vs-CAS exactly-one race at `tests/engine/smoke_test.rs`*; optimistic-vs-optimistic queued conflict (`:536`). T7 (`:472`) adds the multi-key first-error + publish-nothing pin. | **proven** |
| O7: sync policies | Fence logic is policy-independent (`group_commit.rs:57-65,277-284`); evidence here is under `GroupCommit` (test helper) and, historically, default-policy smoke tests. No `Never`-policy CAS fixture: it would pin weaker durability semantics outside the acceptance criteria, and `Never` is the one policy exempt from the sync step in O5. | **proven** for GroupCommit/EveryBatch fence behavior; `Never` **unproven — non-claim** |

*Pre-existing smoke-test evidence carried from the plan audit; not rerun
as a new fixture in this change (the deterministic CAS-vs-CAS schedule is
the FIFO control at `group_commit_tests.rs:128`).

## Fixture map (T1-T8)

All fixtures use the #154 pattern: hold `write_serialization`, spawn
writers, wait on the `write_admissions` metric, no sleeps, GroupCommit
helper engine. Oracle per test: returned sequence + Ok/Err variant +
final `get` value (+ reopen where stated).

| Fixture | Test (`src/engine/core/group_commit_tests.rs`) | Schedule → outcome |
| --- | --- | --- |
| T1 | `cas_admitted_before_competing_put_succeeds_then_put_overwrites` (`:240`) | CAS admitted first succeeds (seq 2); Put admitted second overwrites (seq 3); final = Put value. Together with #154's Put-first pin, both legal orders are shown and stale-overwrite is excluded. |
| T2 | `cas_rejects_when_prior_delete_changes_expected_value` (`:265`) | Delete (seq 2) before CAS(expect seed) → `CompareAndSwapFailed`; CAS(expect None) then succeeds (seq 3). |
| T3 | `cas_rejects_when_prior_merge_changes_expected_value` (`:302`) | Merge `+merged` (seq 2) before CAS(expect seed) → fails; CAS(expect `seed+merged`) succeeds (seq 3). |
| T4 | `cas_rejects_when_prior_atomic_batch_changes_expected_value` (`:334`) | 2-op batch publishes atomically at seq 2 before CAS(expect seed) → fails; companion key visible; CAS(expect batched) succeeds (seq 3). |
| T5 | `cas_reopen_returns_fifo_winner` (`:375`) | #154 schedule, reopen → `ordinary` seq 2; stale CAS fails; CAS(expect ordinary) → `cas` seq 3; second reopen → `cas`. |
| T6 | `optimistic_disjoint_read_commits_under_current_write_write_policy_pending_d1` (`:515`) | Read A, write disjoint B, external change to A → commit succeeds (seq 4) under current write-write OCC. **Pins current policy pending D1; does not assert serializable intent.** |
| T7 | `optimistic_conflict_reports_first_key_and_publishes_nothing` (`:472`) | Staged a,b,c; external a,b → conflict reported as first staged key `{cf:"default", key:"a"}`; nothing published (c absent), confirmed after reopen. |
| T8 | `cas_rejects_when_prior_optimistic_commit_changes_expected_value` (`:422`) | Optimistic-first → CAS fails; inverse CAS-first → optimistic commit conflicts `{cf:"default", key:"key"}` and publishes nothing. |

## Decisions

- **D1 (owner decision, pending):** write-write OCC vs read-set
  validation. Code currently declares write-write only (O3). T6 is
  written as a current-behavior characterization pin; under a
  serializable ruling T6 becomes the RED oracle for a read-set fix
  slice. This register does not settle D1.
- **D2 (Record predecessor):** register-only limitation, not a fixture.
  Record requests are non-fence (`group_commit.rs:57-65`) and can share
  groups, but their planned updates target record column families via
  the Record closure (`engine.rs:721-736`); the User CAS branch
  (`:700-702`) resolves only the default-column-family published
  snapshot and never the Record `overlay` (`:685,758-759`). No
  same-key Record predecessor for a User CAS is expressible through
  the public Record API, so a barrier fixture would pin nothing.
- **D3 (relationship #154↔#123):** no native relationship created.
  Cross-link is by comment only on #154; review decides.
- **D4 (fix only on RED):** no fixture went RED; all outcomes matched
  characterization expectations. No production change was made and no
  fix slice is authorized or needed.

## Explicit non-claims

- **Admission order ≠ invocation order.** FIFO means admission order:
  normalization and L0-pressure relief run before admission
  (`engine.rs:540-550`), so an operation invoked earlier is not
  guaranteed admission earlier. Linearization points claimed here are
  with respect to admission/publication order only.
- **No power-loss claim.** Reopen fixtures prove process-restart
  replay only; unit/integration tests do not simulate power loss
  (`docs/group-commit.md:44`). The append→sync→publish→ack ordering
  is a code argument (O5), with the `Never` policy exempt from sync.
- **No cross-process claim.** Single-writer exclusion is lease-only
  (`src/writer_lease.rs:55`); concurrent multi-process CAS is not
  claimed or tested.
- **No serializable-intent claim for optimistic transactions** (D1).
- **Out of scope:** `PutWithExpiry` predecessors (time-dependent),
  `Never`-policy CAS fixtures (O7), Record same-key predecessors (D2).

## Verification (at code head `10ee768`, base `2120fce`)

Linux x86_64; host `rustc 1.100.1` / `cargo 1.100.1` (repository pins
Rust `1.99.0` — this is not pinned-toolchain evidence).
`CARGO_TARGET_DIR=/home/neeraj/codz/poiesis/.cargo-123-impl`
(deleted after local runs), `--locked --jobs 2`.

- `cargo fmt --check`: PASS.
- `cargo check --locked --jobs 2 --benches --tests`: PASS.
- `cargo clippy --locked --jobs 2 --all-targets -- -D warnings`: FAILS
  only on the three pre-existing `needless_bool` errors identical to
  the recorded base (`src/engine/core/backup.rs:727`,
  `src/record/inventory.rs:177`, `src/storage/root_format.rs:1759`);
  none of those files is touched by this change and the new test code
  adds zero warnings.
- Exact new tests T1-T8: PASS, each batch run x3 for stability
  (slice 1: `6 passed` x3; slice 2: `2 passed` x3).
- Exact new + #154 tests (10): PASS (`10 passed; 860 filtered`).
- `--lib group_commit` filter: PASS (`33 passed`).
- Full `--lib`: PASS (`868 passed; 2 ignored`).
- `--all`: PASS (109 suites, `1630 passed; 9 ignored`, exit 0).
- Governance: `check`, `self-test`, full-SHA
  `--base 2120fce… --head 10ee768…`, and PR-event mode
  (`pr_errors` on the PR title/body): PASS.
- Exact-head CI on the PR event (including the Windows catalog job) is
  the authority for `--all`/platform evidence; a skipped job is a
  skip, not a pass.

## Remaining gates

- D1 owner ruling (write-write OCC vs read-set validation).
- Independent review of the draft PR; review decides terminal wording
  for #123/#154. No issue state, relationship, or Project field was
  changed by this work.
