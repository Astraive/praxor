$ErrorActionPreference = 'Stop'
$distro = 'Ubuntu-24.04'
$artifactRoot = Join-Path $env:RUNNER_TEMP "p80-$env:GITHUB_RUN_ID-$env:GITHUB_RUN_ATTEMPT-wsl"
$logs = Join-Path $artifactRoot 'logs'
New-Item -ItemType Directory -Force -Path $logs | Out-Null
$transcript = Join-Path $logs 'wsl-bootstrap.raw.log'
$transcriptStarted = $false
$state = [ordered]@{
  state = 'started'
  expected_head = $env:EXPECTED_HEAD
  runner_image = "$env:ImageOS/$env:ImageVersion"
  windows_build = $null
  windows_features = [ordered]@{}
  wsl_version = $null
  wsl_status = $null
  distro = $distro
  distro_list = $null
  distro_os_release = $null
  kernel = $null
  no_reboot = $true
  gate_exit_code = $null
  error = $null
  started_utc = (Get-Date).ToUniversalTime().ToString('o')
  finished_utc = $null
}

function Invoke-WslText {
  param([Parameter(Mandatory)][string[]]$WslArgs)
  $lines = @(& wsl.exe @WslArgs 2>&1)
  $exitCode = $LASTEXITCODE
  $text = ($lines | ForEach-Object { ("$_" -replace '\x00', '') }) -join "`n"
  if ($exitCode -ne 0) {
    throw "wsl.exe $($WslArgs -join ' ') failed with $exitCode`n$text"
  }
  return $text
}

try {
  Start-Transcript -LiteralPath $transcript -Force | Out-Null
  $transcriptStarted = $true
  if ($env:EXPECTED_HEAD -notmatch '^[0-9a-f]{40}$') { throw 'EXPECTED_HEAD is not a full commit SHA.' }
  $state.windows_build = (Get-CimInstance Win32_OperatingSystem).BuildNumber.ToString()
  foreach ($featureName in @('Microsoft-Windows-Subsystem-Linux', 'VirtualMachinePlatform')) {
    $feature = Get-WindowsOptionalFeature -Online -FeatureName $featureName
    $state.windows_features[$featureName] = $feature.State.ToString()
    Write-Output "optional_feature=$($feature.FeatureName):$($feature.State)"
    if ($feature.State -ne 'Enabled') {
      throw "Required WSL2 feature $featureName is not already enabled; refusing to enable Windows features or reboot."
    }
  }

  $state.wsl_version = Invoke-WslText -WslArgs @('--version')
  Write-Output $state.wsl_version
  $state.wsl_status = Invoke-WslText -WslArgs @('--status')
  Write-Output $state.wsl_status
  $online = Invoke-WslText -WslArgs @('--list', '--online')
  if ($online -notmatch '(?im)^\s*Ubuntu-24\.04(?:\s|$)') {
    throw 'Ubuntu-24.04 is not listed as an available WSL distribution.'
  }
  $installed = Invoke-WslText -WslArgs @('--list', '--quiet')
  Write-Output "installed_distros_before=$installed"
  if ($installed -notmatch '(?im)^\s*Ubuntu-24\.04\s*$') {
    Write-Output 'action=wsl_install_no_launch_without_feature_changes'
    Write-Output (Invoke-WslText -WslArgs @('--install', '--no-launch', '--distribution', $distro))
  }

  $state.distro_list = Invoke-WslText -WslArgs @('--list', '--verbose')
  Write-Output '--- wsl --list --verbose ---'
  Write-Output $state.distro_list
  if ($state.distro_list -notmatch '(?im)^\s*\*?\s*Ubuntu-24\.04\s+\w+\s+2\s*$') {
    throw 'Ubuntu-24.04 is not registered as a WSL2 distribution.'
  }
  $state.distro_os_release = Invoke-WslText -WslArgs @('--distribution', $distro, '--user', 'root', '--exec', 'cat', '/etc/os-release')
  Write-Output '--- Ubuntu /etc/os-release ---'
  Write-Output $state.distro_os_release
  if ($state.distro_os_release -notmatch '(?m)^ID=ubuntu$' -or $state.distro_os_release -notmatch '(?m)^VERSION_ID="24\.04"$') {
    throw 'Installed WSL distribution is not Ubuntu 24.04.'
  }
  $state.kernel = Invoke-WslText -WslArgs @('--distribution', $distro, '--user', 'root', '--exec', 'uname', '-r')
  Write-Output "wsl_kernel=$($state.kernel)"
  if ($state.kernel -notmatch '(?i)microsoft.*wsl2') { throw "Kernel does not identify a genuine WSL2 kernel: $($state.kernel)" }

  $runnerTempMatch = [regex]::Match($env:RUNNER_TEMP, '^([A-Za-z]):\\(.+)$')
  if (-not $runnerTempMatch.Success) { throw "Cannot map runner temp path into WSL: $env:RUNNER_TEMP" }
  $drive = $runnerTempMatch.Groups[1].Value.ToLowerInvariant()
  $relativeTemp = $runnerTempMatch.Groups[2].Value -replace '\\', '/'
  $wslTemp = "/mnt/$drive/$relativeTemp"
  $sourceScript = Join-Path $env:GITHUB_WORKSPACE 'scripts/ci_wsl_catalog_gate.sh'
  if (-not (Test-Path -LiteralPath $sourceScript -PathType Leaf)) { throw 'Missing WSL gate shell script in the frozen checkout.' }
  $scriptText = Get-Content -LiteralPath $sourceScript -Raw -Encoding utf8
  $scriptText = $scriptText.Replace("`r`n", "`n")
  $scriptPath = Join-Path $env:RUNNER_TEMP 'ci_wsl_catalog_gate.sh'
  [System.IO.File]::WriteAllText($scriptPath, $scriptText, [System.Text.UTF8Encoding]::new($false))
  $wslScriptPath = "$wslTemp/ci_wsl_catalog_gate.sh"
  $wslLogs = "$wslTemp/p80-$env:GITHUB_RUN_ID-$env:GITHUB_RUN_ATTEMPT-wsl/logs"
  $wslEnvironment = @(
    "EXPECTED_HEAD=$env:EXPECTED_HEAD",
    "GITHUB_REPOSITORY=$env:GITHUB_REPOSITORY",
    "GITHUB_WORKFLOW_REF=$env:GITHUB_WORKFLOW_REF",
    "GITHUB_WORKFLOW_SHA=$env:GITHUB_WORKFLOW_SHA",
    "GITHUB_RUN_ID=$env:GITHUB_RUN_ID",
    "GITHUB_RUN_ATTEMPT=$env:GITHUB_RUN_ATTEMPT",
    "GITHUB_EVENT_NAME=$env:GITHUB_EVENT_NAME",
    "GITHUB_REF=$env:GITHUB_REF",
    "GITHUB_SHA=$env:GITHUB_SHA",
    'GITHUB_ACTIONS=true',
    'PYTHONDONTWRITEBYTECODE=1',
    'CARGO_BUILD_JOBS=2',
    'CARGO_INCREMENTAL=0',
    'CARGO_PROFILE_DEV_DEBUG=0',
    'CARGO_PROFILE_TEST_DEBUG=0',
    'P80_SOFT_JOB_MINUTES=100',
    'RUNNER_TEMP=/home/praxor-wsl-runner-temp',
    "WIN_LOGS=$wslLogs"
  )
  $wslArgs = @('--distribution', $distro, '--user', 'root', '--exec', '/usr/bin/env') + $wslEnvironment + @('/bin/bash', $wslScriptPath)
  & wsl.exe @wslArgs
  $state.gate_exit_code = $LASTEXITCODE
  $gateLog = Join-Path $logs 'wsl-execution.raw.log'
  if (Test-Path -LiteralPath $gateLog) { Get-Content -LiteralPath $gateLog -Tail 80 | Write-Output }
  if ($state.gate_exit_code -ne 0) { throw "Locked WSL platform gate failed with exit code $($state.gate_exit_code)." }
  $state.state = 'passed'
} catch {
  $state.state = 'failed'
  $state.error = $_.Exception.Message
  throw
} finally {
  if ($transcriptStarted) { Stop-Transcript | Out-Null }
  $state.finished_utc = (Get-Date).ToUniversalTime().ToString('o')
  $state | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath (Join-Path $logs 'wsl-setup.json') -Encoding utf8
}
