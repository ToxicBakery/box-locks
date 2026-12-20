#!/usr/bin/env bash
# Build native boxq release binaries for Linux and macOS into dist/.
#
# Usage:
#   scripts/build-release.sh            Build native targets for this host.
#   scripts/build-release.sh --linux    Build x86_64 and aarch64 Linux binaries (local or remote).
#   scripts/build-release.sh --macos    Build arm64 and x86_64 macOS binaries (local or remote).
#   scripts/build-release.sh --all      Build all four Linux and macOS binaries.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
DIST_DIR="${REPO_ROOT}/dist"

export PATH="${HOME}/.cargo/bin:${HOME}/.local/bin:/opt/homebrew/bin:/usr/local/bin:${PATH}"

MACOS_BOX="${BOX_MACOS_BOX:-macos}"
LINUX_BOX="${BOX_LINUX_BOX:-}"

usage() {
    cat <<'EOF'
Usage:
  scripts/build-release.sh [--local | --linux | --macos | --all] [--macos-box NAME] [--linux-box NAME]

Options:
  --local           Build release binaries for the current host OS (default).
  --linux           Build x86_64 and aarch64 Linux targets (local, zigbuild, or via --linux-box).
  --macos           Build arm64 and x86_64 macOS targets (local on macOS, or via --macos-box).
  --all             Build all four Linux and macOS targets into dist/.
  --macos-box NAME  Remote macOS box name (default: BOX_MACOS_BOX or 'macos').
  --linux-box NAME  Remote Linux box name for macOS hosts (default: BOX_LINUX_BOX).
  -h, --help        Show this help text.
EOF
}

MODE="local"
while [ "$#" -gt 0 ]; do
    case "$1" in
        --local) MODE="local"; shift ;;
        --linux) MODE="linux"; shift ;;
        --macos) MODE="macos"; shift ;;
        --all)   MODE="all"; shift ;;
        --macos-box)
            [ "$#" -ge 2 ] || { printf 'build-release: --macos-box requires a box name\n' >&2; exit 64; }
            MACOS_BOX="$2"
            shift 2
            ;;
        --macos-box=*)
            MACOS_BOX="${1#--macos-box=}"
            shift
            ;;
        --linux-box)
            [ "$#" -ge 2 ] || { printf 'build-release: --linux-box requires a box name\n' >&2; exit 64; }
            LINUX_BOX="$2"
            shift 2
            ;;
        --linux-box=*)
            LINUX_BOX="${1#--linux-box=}"
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            printf 'build-release: unknown option %s\n' "$1" >&2
            exit 64
            ;;
    esac
done

mkdir -p "$DIST_DIR"

build_linux_local() {
    cd "$REPO_ROOT"
    printf '==> build x86_64-unknown-linux-gnu\n'
    cargo build --release --target x86_64-unknown-linux-gnu
    cp "target/x86_64-unknown-linux-gnu/release/boxq" "${DIST_DIR}/boxq-linux-x86_64"

    if command -v cargo-zigbuild >/dev/null 2>&1 && command -v zig >/dev/null 2>&1; then
        printf '==> build aarch64-unknown-linux-gnu (cargo-zigbuild)\n'
        cargo zigbuild --release --target aarch64-unknown-linux-gnu
        cp "target/aarch64-unknown-linux-gnu/release/boxq" "${DIST_DIR}/boxq-linux-aarch64"
    else
        printf 'build-release: skip aarch64-unknown-linux-gnu (cargo-zigbuild or zig is absent)\n' >&2
    fi
}

build_linux_from_macos() {
    if [ -n "$LINUX_BOX" ]; then
        local remote_dir="/tmp/box-locks-release-build"
        printf '==> sync repository to %s:%s\n' "$LINUX_BOX" "$remote_dir"
        box-cp "$LINUX_BOX" -- rsync -a --delete \
            --exclude target --exclude dist --exclude .git --exclude __pycache__ \
            "${REPO_ROOT}/" "${LINUX_BOX}:${remote_dir}/"

        printf '==> build Linux targets on %s\n' "$LINUX_BOX"
        box-run "$LINUX_BOX" --est 5m --wait 10m -- \
            "cd ${remote_dir} && bash scripts/build-release.sh --linux"

        printf '==> pull Linux binaries into %s\n' "$DIST_DIR"
        box-cp "$LINUX_BOX" -- rsync -a \
            "${LINUX_BOX}:${remote_dir}/dist/boxq-linux-*" \
            "${DIST_DIR}/"
        return
    fi

    if command -v cargo-zigbuild >/dev/null 2>&1 && command -v zig >/dev/null 2>&1; then
        cd "$REPO_ROOT"
        printf '==> build x86_64-unknown-linux-gnu (cargo-zigbuild)\n'
        cargo zigbuild --release --target x86_64-unknown-linux-gnu
        cp "target/x86_64-unknown-linux-gnu/release/boxq" "${DIST_DIR}/boxq-linux-x86_64"

        printf '==> build aarch64-unknown-linux-gnu (cargo-zigbuild)\n'
        cargo zigbuild --release --target aarch64-unknown-linux-gnu
        cp "target/aarch64-unknown-linux-gnu/release/boxq" "${DIST_DIR}/boxq-linux-aarch64"
        return
    fi

    printf 'build-release: cannot build Linux targets on macOS without --linux-box NAME or cargo-zigbuild and zig\n' >&2
    exit 1
}

build_macos_local() {
    cd "$REPO_ROOT"
    printf '==> build aarch64-apple-darwin\n'
    cargo build --release --target aarch64-apple-darwin
    cp "target/aarch64-apple-darwin/release/boxq" "${DIST_DIR}/boxq-darwin-arm64"

    printf '==> build x86_64-apple-darwin\n'
    cargo build --release --target x86_64-apple-darwin
    cp "target/x86_64-apple-darwin/release/boxq" "${DIST_DIR}/boxq-darwin-x86_64"
}

build_macos_remote() {
    local remote_dir="/tmp/box-locks-release-build"
    printf '==> sync repository to %s:%s\n' "$MACOS_BOX" "$remote_dir"
    box-cp "$MACOS_BOX" -- rsync -a --delete \
        --exclude target --exclude dist --exclude .git --exclude __pycache__ \
        "${REPO_ROOT}/" "${MACOS_BOX}:${remote_dir}/"

    printf '==> build arm64 and x86_64 macOS targets on %s\n' "$MACOS_BOX"
    box-run "$MACOS_BOX" --est 5m --wait 10m -- \
        "cd ${remote_dir} && bash scripts/build-release.sh --macos"

    printf '==> pull macOS binaries into %s\n' "$DIST_DIR"
    box-cp "$MACOS_BOX" -- rsync -a \
        "${MACOS_BOX}:${remote_dir}/dist/boxq-darwin-arm64" \
        "${MACOS_BOX}:${remote_dir}/dist/boxq-darwin-x86_64" \
        "${DIST_DIR}/"
}

HOST_OS="$(uname -s)"
case "$MODE" in
    local)
        if [ "$HOST_OS" = "Linux" ]; then
            build_linux_local
        elif [ "$HOST_OS" = "Darwin" ]; then
            build_macos_local
        else
            printf 'build-release: unsupported host OS %s\n' "$HOST_OS" >&2
            exit 1
        fi
        ;;
    linux)
        if [ "$HOST_OS" = "Linux" ]; then
            build_linux_local
        elif [ "$HOST_OS" = "Darwin" ]; then
            build_linux_from_macos
        else
            printf 'build-release: unsupported host OS %s\n' "$HOST_OS" >&2
            exit 1
        fi
        ;;
    macos)
        if [ "$HOST_OS" = "Darwin" ]; then
            build_macos_local
        else
            build_macos_remote
        fi
        ;;
    all)
        if [ "$HOST_OS" = "Linux" ]; then
            build_linux_local
            build_macos_remote
        elif [ "$HOST_OS" = "Darwin" ]; then
            build_macos_local
            build_linux_from_macos
        else
            printf 'build-release: unsupported host OS %s\n' "$HOST_OS" >&2
            exit 1
        fi
        ;;
esac

printf '==> built release artifacts:\n'
ls -lh "${DIST_DIR}"/boxq-*
