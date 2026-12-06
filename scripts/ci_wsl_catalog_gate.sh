#!/usr/bin/env bash
set -Eeuo pipefail

: "${EXPECTED_HEAD:?EXPECTED_HEAD is required}"
: "${GITHUB_REPOSITORY:?GITHUB_REPOSITORY is required}"
: "${GITHUB_WORKFLOW_REF:?GITHUB_WORKFLOW_REF is required}"
: "${GITHUB_WORKFLOW_SHA:?GITHUB_WORKFLOW_SHA is required}"
: "${GITHUB_RUN_ID:?GITHUB_RUN_ID is required}"
: "${GITHUB_RUN_ATTEMPT:?GITHUB_RUN_ATTEMPT is required}"
: "${RUNNER_TEMP:?RUNNER_TEMP is required}"
: "${WIN_LOGS:?WIN_LOGS is required}"

if [[ ! "$EXPECTED_HEAD" =~ ^[0-9a-f]{40}$ ]]; then
  echo "EXPECTED_HEAD must be a full commit SHA: $EXPECTED_HEAD" >&2
  exit 2
fi

source_root="/home/praxor-wsl-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}"
logs="$RUNNER_TEMP/p80-${GITHUB_RUN_ID}-${GITHUB_RUN_ATTEMPT}/logs"
mkdir -p "$logs"
exec >>"$logs/wsl-execution.raw.log" 2>&1

finish() {
  local exit_code=$?
  trap - EXIT
  set +e
  printf 'wsl_gate_exit_code=%s\n' "$exit_code" >>"$logs/wsl-execution.raw.log"
  mkdir -p "$WIN_LOGS"
  local copy_exit=$?
  if [[ $copy_exit -eq 0 ]]; then
    cp -a "$logs/." "$WIN_LOGS/"
    copy_exit=$?
  fi
  if [[ $exit_code -eq 0 && $copy_exit -ne 0 ]]; then
    exit_code=$copy_exit
  fi
  exit "$exit_code"
}
trap finish EXIT

printf 'wsl_gate_started_utc=%s\n' "$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
printf 'expected_head=%s\n' "$EXPECTED_HEAD"
printf 'repository=%s\n' "$GITHUB_REPOSITORY"
printf 'workflow_ref=%s\n' "$GITHUB_WORKFLOW_REF"
printf 'workflow_sha=%s\n' "$GITHUB_WORKFLOW_SHA"
printf 'distro_name=%s\n' "${WSL_DISTRO_NAME:-unavailable}"
uname -a
cat /proc/version
cat /etc/os-release
if [[ "$(uname -r)" != *microsoft*WSL2* ]]; then
  echo "Not running on a WSL2 kernel: $(uname -r)" >&2
  exit 2
fi
if ! grep -qx 'VERSION_ID="24.04"' /etc/os-release; then
  echo 'WSL distro is not Ubuntu 24.04.' >&2
  exit 2
fi

export DEBIAN_FRONTEND=noninteractive
apt-get update
curl -fsSL https://packages.microsoft.com/config/ubuntu/24.04/packages-microsoft-prod.deb -o /tmp/packages-microsoft-prod.deb
dpkg -i /tmp/packages-microsoft-prod.deb
apt-get update
apt-get install -y --no-install-recommends \
  build-essential ca-certificates clang cmake curl git gnupg \
  libbz2-dev libclang-dev liblz4-dev liblzma-dev libsnappy-dev libssl-dev libzstd-dev \
  pkg-config python3.12 python3.12-dev python3.12-venv python-is-python3 \
  powershell zlib1g-dev

curl -fsSL https://sh.rustup.rs -o /tmp/rustup-init.sh
sh /tmp/rustup-init.sh -y --profile minimal --default-toolchain 1.99.0 --component rustfmt --component clippy
export PATH="$HOME/.cargo/bin:$PATH"
export CARGO_BUILD_JOBS=2
export CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0
export CARGO_PROFILE_TEST_DEBUG=0
export P80_SOFT_JOB_MINUTES=100
rustc -Vv
cargo --version
python --version
pwsh --version

mkdir -p "$source_root"
git -C "$source_root" init --quiet
git -C "$source_root" remote add origin "https://github.com/$GITHUB_REPOSITORY.git"
git -C "$source_root" fetch --no-tags --depth=1 origin "$EXPECTED_HEAD"
git -C "$source_root" checkout --detach FETCH_HEAD
actual_head=$(git -C "$source_root" rev-parse HEAD)
printf 'checked_out_head=%s\n' "$actual_head"
if [[ "$actual_head" != "$EXPECTED_HEAD" ]]; then
  echo "WSL checkout $actual_head differs from requested head $EXPECTED_HEAD" >&2
  exit 2
fi
if [[ -n "$(git -C "$source_root" status --porcelain)" ]]; then
  echo 'WSL source checkout is not clean.' >&2
  exit 2
fi

export P80_SETUP_START_UTC="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
printf '{"event":"start","utc":"%s"}\n' "$P80_SETUP_START_UTC" >"$logs/setup-pretoolchain.start.json"
cp "$source_root/Cargo.lock" "$logs/setup-pretoolchain.Cargo.lock.raw"
printf 'platform=linux\nhead=%s\nsetup_start_utc=%s\n' "$EXPECTED_HEAD" "$P80_SETUP_START_UTC" >"$logs/setup-pretoolchain.raw.log"
cd "$source_root"
python scripts/ci_catalog_platform_gate.py --platform linux
