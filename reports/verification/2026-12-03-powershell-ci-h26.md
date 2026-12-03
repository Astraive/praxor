# H26 PowerShell-in-Ubuntu CI evidence disposition

Status: **Superseded at the pinned current main; no defect reproduced.** This report is evidence-only. No workflow or source changes are proposed.

Owner issue: [Praxor #155 / PRX-AUD-H26](https://github.com/Astraive/praxor/issues/155). The issue's audited source was `praxor/.github/workflows/ci.yml:34,38`.

## Pinned source and historical boundary

`origin/main` resolved to `022406c762da89f7221490c0ba5c323c2953dfb6` on 2026-12-03 (`git ls-remote origin refs/heads/main`); this worktree is at that exact head. The historical workflow snapshot immediately predating the 2026-05-30 audit is `c883be240739dff734ea532fc7c31312dff302fd` (2026-05-15). At that revision, `.github/workflows/ci.yml` had `runs-on: ubuntu-latest` for `storage-kernel`; lines 32–38 explicitly selected `shell: pwsh` to run `scripts/verify_slog_storage.ps1` and `scripts/verify_storage_boundary.ps1`. Thus the report accurately identified PowerShell execution on Ubuntu; it was not a Windows-only script accidentally dispatched by a mismatched runner.

The historical PowerShell scripts used PowerShell Core cmdlets and path operations (`Test-Path`, `Get-ChildItem`, `Select-String`, `Join-Path`, `Resolve-Path`) without Windows-only modules or platform APIs. The finding was therefore an explicit cross-platform PowerShell CI check, not evidence by itself of a runner mismatch or unsupported syntax.

## Current canonical workflow and observed output

At pinned main `022406c762da89f7221490c0ba5c323c2953dfb6`:

- `.github/workflows/ci.yml:18-20,97-100` runs `storage-kernel` on `ubuntu-24.04` and invokes `python scripts/ci_catalog_platform_gate.py --platform linux`.
- `scripts/ci_catalog_platform_gate.py:111,172-173` explicitly records `pwsh`'s version and invokes both `.ps1` storage checks through `pwsh` on that Linux job.
- A separate `catalog-platform-windows` job uses `windows-2025` and `shell: pwsh` for Windows-specific preflight and then invokes the Windows platform gate. This distinguishes the Linux cross-platform checks from Windows-native checks.

The latest successful hosted CI for this exact commit is [run 46945126519](https://github.com/Astraive/praxor/actions/runs/46945126519), `storage-kernel`, completed 2026-12-02. Its uploaded `catalog-linux-logs-46945126519-1` artifact records:

- `03-pwsh-version`: argv `pwsh -NoProfile -Command '$PSVersionTable.PSVersion.ToString()'`, raw output `7.6.10`, exit code `0`.
- `17-storage-slog.raw.log`: `storage slog gate passed`.
- `18-storage-boundary.raw.log`: `storage boundary gate passed`.
- The Linux catalog gate completed successfully at `022406c762da89f7221490c0ba5c323c2953dfb6`.

The same commit's [Governance run 46945126474](https://github.com/Astraive/praxor/actions/runs/46945126474) completed successfully on both `ubuntu-24.04` and `windows-latest`. The CI run has only the Linux `storage-kernel` gate on a push to main; its Windows catalog job is configured for pull requests and workflow dispatch, so this evidence does not claim a Windows gate ran in that push event.

A historical CI run on `c883be240739dff734ea532fc7c31312dff302fd` ([run 25914087422](https://github.com/Astraive/praxor/actions/runs/25914087422)) is recorded as failed, but GitHub has expired its logs (HTTP 410). No attribution of that failure to either PowerShell command is justified. The linked `FULL_AUDIT_REPORT.md` could not be independently retrieved from the current Poiesis checkout/API; #155 preserves its path, line reference, and digest. This limits reconstruction of the original auditor's evidence, not the current pinned CI result.

## Disposition and remaining boundary

The old Ubuntu + `pwsh` arrangement was intentional, and current pinned Linux CI directly revalidates PowerShell 7.6.10 plus both scripts on Ubuntu with successful outputs. The old line numbers are not current; their canonical replacement remains an explicitly tested Linux gate. No defect or implementation follow-up is evidenced, so no fix issue was opened and no workflow change was made.

This disposition is limited to the two PowerShell storage checks and the current Ubuntu/Windows platform-gate arrangement. It does not establish other scripts' platform behavior or explain the expired historical failure. No local PowerShell runtime probe was run because `pwsh` is unavailable in this environment; the hosted run above is the execution evidence.

GitHub's native issue relationships were queried on 2026-12-03: #155 is OPEN, child of Praxor #107, and blocked by Poiesis #69; #107 lists #155 as a sub-issue. The blocker remains authoritative and unchanged. This evidence artifact does not close #155 or assert that its broader parent/dependency acceptance gate has passed.
