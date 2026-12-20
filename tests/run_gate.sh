#!/usr/bin/env bash
# Run tests.test_concurrency 5 times in a row and exit 1 at the first failure.

set -u

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)
cd "$REPO_ROOT" || exit 1

for run in 1 2 3 4 5; do
    printf '=== concurrency gate run %d/5 ===\n' "$run"
    if ! timeout 15m python3 -m unittest tests.test_concurrency -v; then
        printf 'concurrency gate failed on run %d/5\n' "$run" >&2
        exit 1
    fi
done

printf 'concurrency gate passed 5/5 runs\n'
