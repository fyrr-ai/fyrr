# Shared helpers for repository scripts. Source it; do not execute it.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
# shellcheck source=pins.env
source "$ROOT/scripts/pins.env"

# Ordinary rustup-managed Cargo: rust-toolchain.toml selects the toolchain.
# Prefer rustup's proxies so host wrappers named `cargo` do not intercept.
CARGO_BIN="${CARGO_HOME:-$HOME/.cargo}/bin"
if [[ -x "$CARGO_BIN/cargo" ]]; then
  export PATH="$CARGO_BIN:$PATH"
fi
# uv must use its own managed, pinned Python (connectors/.python-version).
export UV_PYTHON_PREFERENCE=only-managed

TOOLS_DIR="$ROOT/target/tools"

# Image builds and release archives share this checkout-owned tag.
worktree_image_tag() { printf 'wt-%s\n' "$(printf '%s' "$ROOT" | sha256sum | cut -c1-12)"; }

# Lists the libpython and python executables in the tar archive that the
# command "$@" writes to stdout. Fails when the command, the archive listing or
# the match fails, so success with no output means a complete listing with no
# Python in it.
# The listing streams through pipes, never a temporary file, and the input is
# drained after the end-of-archive marker so record padding cannot kill the
# producer with SIGPIPE.
archive_python_files() {
  "$@" | { tar -t && cat >/dev/null; } | { grep -E '(^|/)(libpython[^/]*|python3[^/]*)$' || (($? == 1)); }
}

log() { printf '[%s] %s\n' "$(date -u +%H:%M:%S)" "$*" >&2; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

# A release run moves the previous bundle into its staging directory, as
# previous, and then renames the new one in. A run killed between the two left
# no bundle at $1 and the previous one in $1.tmp.*/previous: put it back, and
# drop that run's staging directory, before anything can fail.
restore_interrupted_bundle() {
  local destination="$1" stranded=()
  [[ ! -e "$destination" ]] || return 0
  shopt -s nullglob
  stranded=("$destination".tmp.*/previous)
  shopt -u nullglob
  ((${#stranded[@]})) || return 0
  ((${#stranded[@]} == 1)) || die "several interrupted runs left a previous bundle: ${stranded[*]}"
  mv -T -- "${stranded[0]}" "$destination"
  rm -rf -- "$(dirname -- "${stranded[0]}")"
  log "restored $destination, which a run interrupted between its two renames had moved aside"
}

# Keep fixture listeners outside Linux's outbound ephemeral ports. Rootless
# Docker's port manager can otherwise race an outbound socket after allocation.
# Docker still selects and binds one port from the supplied host range.
fixture_port_range() {
  local first last
  read -r first last < /proc/sys/net/ipv4/ip_local_port_range
  if ((last < 65535)); then
    printf '%s-65535\n' "$((last + 1))"
  elif ((first > 1024)); then
    printf '1024-%s\n' "$((first - 1))"
  else
    die "no unprivileged listener range outside outbound ephemeral ports"
  fi
}

# Keep output paths inside this checkout while sharing compiler actions across
# worktrees. Never let an unrelated build collect a running test's executables.
export MBX_TARGET_VIEWS=0
# Do not store ~500 MiB linked executables in the 40 GiB action store: they
# rarely hit across branches and evict the shared Lance/Arrow/DataFusion rlibs.
# Shared binaries for scripts/diff-vs-main use DIFF_VS_MAIN_BIN_CACHE instead.
export MBX_CACHE_LINKS="${MBX_CACHE_LINKS:-0}"
export MBX_GC_MAX_SIZE="${MBX_GC_MAX_SIZE:-40GiB}"
export MBX_GC_MIN_FREE_SIZE="${MBX_GC_MIN_FREE_SIZE:-12GiB}"
export MBX_SUMMARY="${MBX_SUMMARY:-short}"
# Share compiler actions across worktrees instead of private incremental state.
# Use the same default locally and on hosted runners.
export CARGO_INCREMENTAL="${CARGO_INCREMENTAL:-0}"
# mbx can learn private incremental state even when Cargo incremental is off.
# Use shared compiler results on every host, including edited local worktrees.
export MBX_LEARNED_INCREMENTAL="${MBX_LEARNED_INCREMENTAL:-0}"
export MBX_EAGER_INCREMENTAL="${MBX_EAGER_INCREMENTAL:-0}"

rust_channel() { sed -n 's/^channel = "\(.*\)"/\1/p' "$ROOT/rust-toolchain.toml"; }

# Jobs using .github/actions/setup-forge opt in to Forge on Actions.
# Standalone verification and release builds use mbx + LLVM. Reserve the
# same number of cores as Forge uses, including an explicit Cargo -j.
forge_jobs() {
  [[ "${GITHUB_ACTIONS:-}" != true || "${FYRR_CI_FORGE:-}" == 1 ]] || return 1
  local jobs="${FORGE_JOBS:-}"
  while (($#)); do
    case "$1" in
      --) break ;;
      --release|--profile=release) return 1 ;;
      --profile) [[ "${2:-}" != release ]] || return 1 ;;
      --jobs) jobs="${2:-}" ;;
      --jobs=*) jobs="${1#*=}" ;;
      -[vqjr]*)
        [[ ! "$1" =~ ^-[vq]*r ]] || return 1
        if [[ "$1" =~ ^-[vq]*j=?(.*)$ ]]; then jobs="${BASH_REMATCH[1]:-${2:-}}"; fi
        ;;
    esac
    shift
  done
  if [[ -z "$jobs" ]]; then
    # Leave room for other worktrees on large hosts.
    jobs="$(nproc)"
    ((jobs <= 8)) || jobs=8
  fi
  [[ "$jobs" =~ ^[1-9][0-9]*$ ]] || return 1
  printf '%s\n' "$jobs"
}

cargo() {
  case "${1:-}" in
    build|test|check|clippy|mutants) ;;
    *) "$CARGO_BIN/cargo" "$@"; return ;;
  esac
  local jobs
  if ! jobs="$(forge_jobs "$@")"; then
    env -u RUSTC_WRAPPER mbx "$@"
    return
  fi

  # Only Forge wraps rustc. Its writable cache lives outside the verified archive.
  ensure_tool forge || return 1
  env -u RUSTC_WRAPPER FORGE_JOBS="$jobs" \
    FORGE_HOME="${FORGE_HOME:-$HOME/.cache/fyrr-forge}" \
    FORGE_BACKEND="$TOOLS_DIR/forge/backend/librustc_codegen_forge.so" \
    mbx reserve --cpus "$jobs" -- "$TOOLS_DIR/forge/bin/forge" \
    "+$(rust_channel)" --no-llvm-fallback "$@"
}

# Fetch the pinned archive into target/tools/<name> once and verify its
# checksum. pins.env names it per build host as <NAME>_URL_<ARCH> and
# <NAME>_SHA256_<ARCH>. The stamp, written last, holds the mode and
# checksum of every extracted file. A missing, damaged or non-executable
# file or an unfinished extraction triggers a fresh download. Pass 0 as
# the second argument for an archive without a top-level directory.
ensure_tool() {
  local name="$1" pin arch dir="$TOOLS_DIR/$1" tmp rc=0
  pin="${name^^}"
  pin="${pin//-/_}"
  arch="$(uname -m)"
  local url_var="${pin}_URL_${arch^^}" sha_var="${pin}_SHA256_${arch^^}"
  [[ -n "${!url_var:-}" ]] || die "no pinned $name for $arch"
  local url="${!url_var}" sha="${!sha_var}"
  inventory() { (cd "$dir" && find . -type f ! -path "./.$sha" -printf '%m ' -exec sha256sum {} \; | LC_ALL=C sort); }
  if [[ -f "$dir/.$sha" ]] && cmp -s "$dir/.$sha" <(inventory); then
    return 0
  fi
  log "fetching $name"
  tmp="$(mktemp -d)"
  {
    curl -fsSL --retry 3 -o "$tmp/archive" "$url" &&
      echo "$sha  $tmp/archive" | sha256sum -c --quiet - &&
      rm -rf "$dir" && mkdir -p "$dir" &&
      tar -xzf "$tmp/archive" --strip-components="${2:-1}" -C "$dir" &&
      inventory >"$tmp/stamp" &&
      mv "$tmp/stamp" "$dir/.$sha"
  } || rc=$?
  rm -rf "$tmp"
  return "$rc"
}

# Keep source locations stable across checkouts, Cargo homes and image builds.
# Preserve caller-supplied compiler flags before appending the canonical maps.
build_release() {
  local -a release_flags=()
  if [[ ${CARGO_ENCODED_RUSTFLAGS+x} ]]; then
    IFS=$'\x1f' read -r -d '' -a release_flags < <(printf '%s\0' "$CARGO_ENCODED_RUSTFLAGS")
  elif [[ -n "${RUSTFLAGS:-}" ]]; then
    read -r -d '' -a release_flags < <(printf '%s\0' "$RUSTFLAGS")
  fi
  release_flags+=(
    "--remap-path-prefix=$ROOT=/fyrr"
    "--remap-path-prefix=$(realpath -m -- "${CARGO_TARGET_DIR:-$ROOT/target}")=/target"
    "--remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=/cargo"
    "--remap-path-prefix=${RUSTUP_HOME:-$HOME/.rustup}=/rustup"
  )
  local release_encoded
  printf -v release_encoded '%s\x1f' "${release_flags[@]}"
  # Support 4 KiB, 16 KiB and 64 KiB Linux aarch64 kernels regardless of the
  # build host's page size (jemalloc aborts if runtime pages exceed LG_PAGE).
  if [[ "$(uname -s)" == Linux && "$(uname -m)" == aarch64 && -z "${JEMALLOC_SYS_WITH_LG_PAGE:-}" ]]; then
    export JEMALLOC_SYS_WITH_LG_PAGE=16
  fi
  CARGO_ENCODED_RUSTFLAGS="${release_encoded%$'\x1f'}" \
    cargo build --locked --release "$@"
}

# The one release compile: both shipping binaries, one fat-LTO link each, as
# <dir>/fyrr and <dir>/fyrr-reader. scripts/release runs it on the host and
# docker/Dockerfile's builder stage runs it in the pinned builder image.
release_binaries() {
  local out="$1" target="${CARGO_TARGET_DIR:-$ROOT/target}" binary
  mkdir -p "$out"
  log "building the full release binary"
  build_release -p fyrr
  install -m 0755 "$target/release/fyrr" "$out/fyrr"
  log "building the reader-only release binary"
  build_release -p fyrr --no-default-features
  install -m 0755 "$target/release/fyrr" "$out/fyrr-reader"
  for binary in "$out/fyrr" "$out/fyrr-reader"; do
    if LC_ALL=C grep -aFq 'FYRR_TEST_CLOCK_FILE' "$binary"; then
      die "shipping binary contains the test clock hook"
    fi
  done
}
