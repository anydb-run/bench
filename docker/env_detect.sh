#!/usr/bin/env bash
# Detect host OS, native architecture, CPU quota, and Rust target triple.
# Safe to source from bash 3.2+ (macOS) and modern bash (Linux), or run directly.

_anydb_detect_env() {
  local uname_s uname_m
  uname_s=$(uname -s)
  uname_m=$(uname -m)

  case "$uname_s" in
    Linux) ANYDB_HOST_OS=linux ;;
    Darwin) ANYDB_HOST_OS=darwin ;;
    *)
      echo "env_detect: unsupported host OS: $uname_s" >&2
      return 2
      ;;
  esac

  case "$uname_m" in
    x86_64|amd64) ANYDB_NATIVE_ARCH=amd64 ;;
    aarch64|arm64) ANYDB_NATIVE_ARCH=arm64 ;;
    *)
      echo "env_detect: unsupported host arch: $uname_m" >&2
      return 2
      ;;
  esac

  ANYDB_NATIVE_PLATFORM="linux/$ANYDB_NATIVE_ARCH"

  if [ "$ANYDB_HOST_OS" = linux ]; then
    ANYDB_CPU_CORES=$(nproc 2>/dev/null || getconf _NPROCESSORS_ONLN 2>/dev/null || echo 1)
  else
    ANYDB_CPU_CORES=$(sysctl -n hw.perflevel0.logicalcpu 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 1)
  fi
  case "$ANYDB_CPU_CORES" in
    ''|*[!0-9]*) ANYDB_CPU_CORES=1 ;;
  esac
  if [ "$ANYDB_CPU_CORES" -lt 1 ]; then
    ANYDB_CPU_CORES=1
  fi

  if [ -z "${ANYDB_BENCH_CORES:-}" ]; then
    if [ "$ANYDB_CPU_CORES" -lt 8 ]; then
      ANYDB_BENCH_CORES="$ANYDB_CPU_CORES"
    else
      ANYDB_BENCH_CORES=8
    fi
  fi
  BENCH_CPUS="${BENCH_CPUS:-${ANYDB_BENCH_CORES}.0}"

  case "${ANYDB_HOST_OS}/${ANYDB_NATIVE_ARCH}" in
    linux/amd64) ANYDB_RUST_TARGET=x86_64-unknown-linux-gnu ;;
    linux/arm64) ANYDB_RUST_TARGET=aarch64-unknown-linux-gnu ;;
    darwin/arm64) ANYDB_RUST_TARGET=aarch64-apple-darwin ;;
    darwin/amd64) ANYDB_RUST_TARGET=x86_64-apple-darwin ;;
  esac

  export ANYDB_HOST_OS ANYDB_NATIVE_ARCH ANYDB_NATIVE_PLATFORM \
    ANYDB_CPU_CORES ANYDB_BENCH_CORES BENCH_CPUS ANYDB_RUST_TARGET
}

_anydb_detect_env || {
  # Return when sourced, exit when executed directly.
  return $? 2>/dev/null || exit $?
}

# Print shell exports when executed directly instead of sourced.
if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  printf 'ANYDB_HOST_OS=%s\n' "$ANYDB_HOST_OS"
  printf 'ANYDB_NATIVE_ARCH=%s\n' "$ANYDB_NATIVE_ARCH"
  printf 'ANYDB_NATIVE_PLATFORM=%s\n' "$ANYDB_NATIVE_PLATFORM"
  printf 'ANYDB_CPU_CORES=%s\n' "$ANYDB_CPU_CORES"
  printf 'ANYDB_BENCH_CORES=%s\n' "$ANYDB_BENCH_CORES"
  printf 'BENCH_CPUS=%s\n' "$BENCH_CPUS"
  printf 'ANYDB_RUST_TARGET=%s\n' "$ANYDB_RUST_TARGET"
fi
