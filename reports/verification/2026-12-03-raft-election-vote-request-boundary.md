# M50 Raft election vote-request boundary

**Disposition:** source-level boundary finding; no implementation or compatibility claim. **Issue:** [Praxor #168 (PRX-AUD-M50)](https://github.com/Astraive/praxor/issues/168), which remains OPEN. **Evidence revision:** `eb6f78dfabd13812c15525bf7269b050897f63de` (current `origin/main` merged into this branch; originally pinned to `022406c762da89f7221490c0ba5c323c2953dfb6`). Zero drift was re-checked in `src/replication/` between those revisions (empty diff), so the trace below is unchanged at the refreshed evidence revision.

## Current source evidence

At the pinned revision, `RaftNode::start_election` in `src/replication/raft.rs:239-244` performs a local transition: it becomes Candidate, increments the term, records its self-vote, sets the timeout to 150, and returns `()`. `RaftNode` contains peer IDs but owns or receives no transport. `RaftMessage::VoteRequest` and `ReplicationTransport::send` are defined in `src/replication/transport.rs`, but `ReplicationManager::replicate` sends Replicate messages only. The only production-source search result for `start_election` was its existing unit test; there is no production caller.

Thus the audit phrase “doesn't send VoteRequest to peers” does not, by itself, establish a violated code contract. The current method is a local state transition, not an election transport operation. The repository has message and transport primitives, but the owner/layer joining them for elections is not established here.

A test that asserted network activity through `RaftNode::start_election` would be an unsafe conformance fixture: no transport is passed to or owned by the node, and there is no production caller to exercise a runtime boundary. Adding a mock transport or asserting that the node sends would invent the missing interface/ownership contract. The existing focused test only observes the local transition and does not assert message activity.

## Unresolved owner decisions

Before implementation is scoped, the relevant owners need to define who builds and sends `VoteRequest`, where and how vote responses update election state, and the timing and quorum semantics of an election round (including relevant lifecycle and late/higher-term response handling). This report deliberately does not assign the seam to a component or prescribe an API.

Related issue review found [Praxor #782](https://github.com/Astraive/praxor/issues/782), a broader draft Raft coordination contract, [Poiesis #344](https://github.com/Astraive/poiesis/issues/344), a historical Raft gate reconciliation, and [Poiesis #969](https://github.com/Astraive/poiesis/issues/969), runtime election/lifecycle integration. None specifically records an approved election-to-transport ownership decision. A narrow design follow-up, [Praxor #830](https://github.com/Astraive/praxor/issues/830), now asks for that decision before implementation; it is natively blocked by [Poiesis #70](https://github.com/Astraive/poiesis/issues/70) and links this audit issue. This does not change #168's status or its existing dependency.

## Verification

Originally parent-recorded focused verification was run against the original evidence revision using low-memory settings:

```sh
CARGO_TARGET_DIR=/tmp/praxor-target-m0 CARGO_BUILD_JOBS=2 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 cargo test --locked --jobs 2 --lib replication::raft::tests::test_raft_election -- --exact
```

Result at that time: **1 passed, 0 failed, 762 filtered out.** The assertion covers Candidate state, term 1, and the self-vote; it does not observe or assert network activity. This result verifies that local state transition test only. No broader behavior, transport send, election round, compatibility contract, or full-suite status is claimed here.

Refreshed verification at the merged head (branch synced to `eb6f78dfabd13812c15525bf7269b050897f63de`, merge commit `7ca58224236f48ed511edb3257ca561b9a375d82`; this refresh commit is docs-only on top), with an explicit task-local `CARGO_TARGET_DIR`:

```sh
cargo test --locked --jobs 2 --lib replication::raft::tests::test_raft_election -- --exact
cargo test --locked --jobs 2 --lib replication::raft::tests
cargo test --locked --jobs 2 --lib replication::transport::tests
cargo test --locked --jobs 2 --test durability_replication_log
cargo fmt --check
python3 scripts/governance.py check
python3 scripts/governance.py self-test
```

Results: exact election test **1 passed, 0 failed, 763 filtered out**; `replication::raft::tests` **5 passed, 0 failed, 759 filtered out**; `replication::transport::tests` **2 passed, 0 failed, 762 filtered out**; `durability_replication_log` **4 passed, 0 failed**. There is no `test_raft_election` integration target under `tests/`; the election test is the lib unit test above. `cargo fmt --check`, governance check, and governance self-test (8 tests) passed at the merged head. What these prove: local election state-machine semantics (Candidate/term 1/self-vote and related Raft unit tests), in-memory transport send/receive and peer behavior, and `FileReplicationLog` durability behavior. They do **not** prove a wired election-to-transport path, because no such wiring exists (see trace above). Exact-head CI for the refreshed head was pending when this refresh was written and is not claimed here; a skipped job is not a pass. No broader behavior, transport send from `start_election`, election round, compatibility contract, or full-suite status is claimed.

## Refs / Spec

- [Praxor #168 (PRX-AUD-M50)](https://github.com/Astraive/praxor/issues/168) — disposition of the historical audit claim.
- [Praxor #830](https://github.com/Astraive/praxor/issues/830) — unresolved owner decision for the election-to-transport seam; blocked by Poiesis #70.
- [Praxor #782](https://github.com/Astraive/praxor/issues/782) — broader Draft Raft coordination specification; this report does not treat it as an approved interface.
