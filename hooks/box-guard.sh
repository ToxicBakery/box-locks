#!/usr/bin/env bash
# PreToolUse hook (Bash): guard compute boxes, owner commands, and local commands.
# Uses the native boxq binary when installed, else falls back to boxq.guard.

set -eu

if [ -x "${HOME:-}/.local/bin/boxq" ]; then
    exec "${HOME}/.local/bin/boxq" guard
fi
if command -v boxq >/dev/null 2>&1; then
    exec boxq guard
fi

script_dir="$(cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)"
box_repo="${script_dir}/.."

if [ ! -r "${box_repo}/boxq/guard.py" ] && command -v box-run >/dev/null 2>&1; then
    box_repo="$(cd "$(dirname "$(readlink -f "$(command -v box-run)")")/.." && pwd)"
fi

[ -r "${box_repo}/boxq/guard.py" ] || exit 0
export PYTHONPATH="${box_repo}${PYTHONPATH:+:${PYTHONPATH}}"
exec python3 -S -m boxq.guard
