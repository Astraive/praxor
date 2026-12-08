# H26 PowerShell-in-Ubuntu CI evidence disposition

Status: **Superseded at the pinned current main; no defect reproduced.** This report is evidence-only. No workflow or source changes are proposed.

Owner issue: [Praxor #155 / PRX-AUD-H26](https://github.com/Astraive/praxor/issues/155). The issue's audited source was `praxor/.github/workflows/ci.yml:34,38`.

## Pinned source and historical boundary

`origin/main` resolved to `022406c762da89f7221490c0ba5c323c2953dfb6` on 2026-12-03 (`git ls-remote origin refs/heads/main`); this worktree was at that exact head for the original report. Refreshed pin: `0d7187ce39aa1f95d746604f04ade5b01b2c88c8`, synced into this branch by normal merge `dbf1deda482dc8838470bfd38ff2630d536220e0` (`chore(merge): sync main into H26 evidence branch`). Between the two pins, `git diff --stat` over `.github/workflows/`, `scripts/`, and `**/*.ps1` is empty (zero drift in the relevant paths). The historical workflow snapshot immediately predating the 2026-05-30 audit is `c883be240739dff734ea532fc7c31312dff302fd` (2026-05-15). At that revision, `.github/workflows/ci.yml` had `runs-on: ubuntu-latest` for `storage-kernel`; lines 32–38 explicitly selected `shell: pwsh` to run `scripts/verify_slog_storage.ps1` and `scripts/verify_storage_boundary.ps1`. Thus the report accurately identified PowerShell execution on Ubuntu; it was not a Windows-only script accidentally dispatched by a mismatched runner.

The historical PowerShell scripts used PowerShell Core cmdlets and path operations (`Test-Path`, `Get-ChildItem`, `Select-String`, `Join-Path`, `Resolve-Path`) without Windows-only modules or platform APIs. The finding was therefore an explicit cross-platform PowerShell CI check, not evidence by itself of a runner mismatch or unsupported syntax.

## Current canonical workflow and observed output

At pinned main `022406c762da89f7221490c0ba5c323c2953dfb6`, reconfirmed unchanged at refreshed pin `0d7187ce39aa1f95d746604f04ade5b01b2c88c8`:

- `.github/workflows/ci.yml:18-20,97-100` runs `storage-kernel` on `ubuntu-24.04` and invokes `python scripts/ci_catalog_platform_gate.py --platform linux`.
- `scripts/ci_catalog_platform_gate.py:111,172-173` explicitly records `pwsh`'s version and invokes both `.ps1` storage checks through `pwsh` on that Linux job.
- A separate `catalog-platform-windows` job uses `windows-2025` and `shell: pwsh` for Windows-specific preflight and then invokes the Windows platform gate. This distinguishes the Linux cross-platform checks from Windows-native checks.

### PowerShell inventory reconfirmed at refreshed pin

Six `.ps1` files exist at `0d7187ce39aa1f95d746604f04ade5b01b2c88c8` (`git ls-tree -r` filtered to `.ps1`):

| Path | Invocation | Disposition |
|---|---|---|
| `scripts/verify_slog_storage.ps1` | `scripts/ci_catalog_platform_gate.py:172` via `pwsh` on both `storage-kernel` (ubuntu-24.04) and `catalog-platform-windows` (windows-2025) | Retained, intentional; portable cmdlets only (`Test-Path`, `Get-ChildItem`, `Select-String`). |
| `scripts/verify_storage_boundary.ps1` | `scripts/ci_catalog_platform_gate.py:173` via `pwsh`, same two jobs | Retained, intentional; portable (`Join-Path`, `Resolve-Path`, `Select-String`). |
| `scripts/verify.ps1` | Manual/docs route only; not in any workflow | Out of H26 CI scope. |
| `scripts/capture_baseline.ps1` | Manual only | Windows-only (`Get-CimInstance Win32_*`); not in CI. |
| `scripts/prepare_write_matrix_baseline.ps1` | Manual only | Default `D:\…` destination; not in CI. |
| `scripts/run_write_matrix.ps1` | Manual only | Windows-only (`.exe` lookup, `Get-CimInstance`, `Get-Volume`/`Get-Partition`); not in CI. |

In `ci.yml` at the refreshed pin, `shell: pwsh` appears only at lines 124 and 256, both under `catalog-platform-windows` (windows-2025). Ubuntu jobs dispatch no `pwsh` shell step; the Python gate spawns the `pwsh` subprocesses for stages `03-pwsh-version` (gate line 111), `17-storage-slog`, and `18-storage-boundary`.

Refresh verification at merge head `dbf1deda482dc8838470bfd38ff2630d536220e0` (synced tree, before this refresh edit): `python scripts/governance.py check --base 0d7187ce39aa1f95d746604f04ade5b01b2c88c8 --head HEAD` passed (`Governance checks passed.`); `python scripts/governance.py self-test` passed (8 tests); `cargo fmt --check` passed. Local `pwsh` is not installed (`which pwsh` → not found), so no local PowerShell execution is claimed — the hosted gate is the execution oracle. Hosted CI at the refreshed head was pending at refresh time; no hosted pass is claimed in this file, and a skipped job is not recorded as a pass. This refresh changes pins and rerun results only; the disposition is unchanged.

The latest successful hosted CI for this exact commit is [run 46945126519](https://github.com/Astraive/praxor/actions/runs/46945126519), `storage-kernel`, completed 2026-12-02. Its uploaded `catalog-linux-logs-46945126519-1` artifact records:

- `03-pwsh-version`: argv `pwsh -NoProfile -Command '$PSVersionTable.PSVersion.ToString()'`, raw output `7.6.10`, exit code `0`.
- `17-storage-slog.raw.log`: `storage slog gate passed`.
- `18-storage-boundary.raw.log`: `storage boundary gate passed`.
- The Linux catalog gate completed successfully at `022406c762da89f7221490c0ba5c323c2953dfb6`.

The same commit's [Governance run 46945126474](https://github.com/Astraive/praxor/actions/runs/46945126474) completed successfully on both `ubuntu-24.04` and `windows-latest`. The CI run has only the Linux `storage-kernel` gate on a push to main; its Windows catalog job is configured for pull requests and workflow dispatch, so this evidence does not claim a Windows gate ran in that push event.

A historical CI run on `c883be240739dff734ea532fc7c31312dff302fd` ([run 25914087422](https://github.com/Astraive/praxor/actions/runs/25914087422)) is recorded as failed, but GitHub has expired its logs (HTTP 410). No attribution of that failure to either PowerShell command is justified. The linked `FULL_AUDIT_REPORT.md` could not be independently retrieved from the current Poiesis checkout/API; #155 preserves its path, line reference, and digest. This limits reconstruction of the original auditor's evidence, not the current pinned CI result.

## Disposition and remaining boundary

The old Ubuntu + `pwsh` arrangement was intentional, and current pinned Linux CI directly revalidates PowerShell 7.6.10 plus both scripts on Ubuntu with successful outputs. The old line numbers are not current; their canonical replacement remains an explicitly tested Linux gate. No defect or implementation follow-up is evidenced, so no fix issue was opened and no workflow change was made.

This disposition is limited to the two PowerShell storage checks and the current Ubuntu/Windows platform-gate arrangement, plus the inventory above showing the remaining `.ps1` files are manual-only. It does not explain the expired historical failure. No local PowerShell runtime probe was run because `pwsh` is unavailable in this environment; the hosted run above is the execution evidence.

GitHub's native issue relationships were queried on 2026-12-03: #155 is OPEN, child of Praxor #107, and blocked by Poiesis #69; #107 lists #155 as a sub-issue. The blocker remains authoritative and unchanged. This evidence artifact is Refs-only for #155 (non-terminating for #155) and does not assert that its broader parent/dependency acceptance gate has passed.
