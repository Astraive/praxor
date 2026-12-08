# LOW-021: `MemTable::remove_cf` byte-accounting evidence

Issue: [Praxor #161](https://github.com/Astraive/praxor/issues/161), pinned source revision `022406c762da89f7221490c0ba5c323c2953dfb6` (canonical Praxor `main` / origin HEAD at investigation). The original finding is reproduced at the current owner, not inferred from a historical path.

## Summary

`src/memory/memtable.rs` currently increments `approximate_bytes` per applied operation, but `remove_cf` subtracts a fixed 64 bytes for every removed key. The smallest two-entry fixture with single-byte names, keys, and values leaves the aggregate inconsistent with the surviving entry.

## Spec and observed fixture

At the pinned revision, `apply` accounts a Put at `src/memory/memtable.rs:13-23` as `cf.len() + key.len() + value.len() + 32`. `remove_cf` at lines 193-201 retains out entries belonging to the selected CF, computes the number of removed distinct keys, then subtracts `removed * 64` using saturating subtraction.

Fixture: apply a Put to CF `a` and a Put to CF `b`; both have a one-byte key and one-byte value. Remove CF `a`. Each Put contributes `1 + 1 + 1 + 32 = 35` bytes. The passing control contains only the Put to `a`, then removes `a`. The failing case has both entries and retains `b`.

The temporary probe was run with:

```sh
cargo run --offline --example low021_probe
```

Observed stdout and exit status:

```text
control before=35 after=0
mismatch before=70 after=6 expected_remaining=35
exit=0
```

The control reaches zero. In the mismatch case, `remove_cf` subtracts 64 from 70 and leaves 6 although the retained Put accounts for 35: an undercount of 29 bytes. The same pinned output is published in [#161's evidence comment](https://github.com/Astraive/praxor/issues/161#issuecomment-7371930549) and referenced by [implementation/spec follow-up #842](https://github.com/Astraive/praxor/issues/842). The temporary example was removed after capture; no test or implementation change is included.

## Acceptance and limitations

This is reproduction evidence, not a repair. It does not settle the intended public meaning or precision of `approximate_bytes`, nor assert behavior for every operation variant, repeated versions, or allocator usage. Those semantics must be specified before implementation. A focused regression should include a surviving CF and cover relevant operation/version accounting once that contract is approved.

Issue #842 is the narrow owner follow-up, a native child of #161 and natively blocked by upstream Poiesis #69. Praxor #161 retains its native parent #107 and blocker #69. Since #69 is open, #161 remains open and its acceptance criteria remain unchecked; no implementation, merge, or closure is claimed.

## Verification

- `cargo run --offline --example low021_probe` — exit 0; exact output above. The example was temporary and is not committed.
- No permanent test, source code, full suite, lint, or build validation was run for this report-only change.
- Local governance checks and their exact results are recorded in the associated draft PR.

## Delivery

Report-only change for #161. Proposed PR includes this report and no implementation. Acceptance and merge remain blocked on #69 and the approved byte-accounting contract.
