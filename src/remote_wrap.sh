#!/usr/bin/env bash
# Remote job wrapper for boxq (Bash 3.2 and Bash 5).
# Arguments: HARD_S KILL_DELAY_S EOF_DELAY_S CMD.
# HARD_S 0 disables the hard limit.

if [ "$#" -ne 4 ]; then
    printf 'usage: remote_wrap.sh HARD_S KILL_DELAY_S EOF_DELAY_S CMD\n' >&2
    exit 64
fi

HARD_S=$1
KILL_DELAY_S=$2
EOF_DELAY_S=$3
CMD=$4

is_zero() {
    case "$1" in
        *[!0.]*|"") return 1 ;;
        *0*) return 0 ;;
        *) return 1 ;;
    esac
}

file_has_kill() {
    while IFS= read -r _fl; do
        if [ "$_fl" = "kill" ]; then
            return 0
        fi
    done <"$1"
    return 1
}

MARKER=$(mktemp "${TMPDIR:-/tmp}/boxwrap.XXXXXX") || exit 1
EOF_MARKER=$(mktemp "${TMPDIR:-/tmp}/boxwrap.XXXXXX") || {
    rm -f "$MARKER"
    exit 1
}

CMD_PID=""
TIMER_PID=""
WATCHER_PID=""
WATCHER_PG=0

cleanup_helpers() {
    if [ -n "$TIMER_PID" ]; then
        kill -s TERM -- -"$TIMER_PID" 2>/dev/null || true
        kill -s TERM "$TIMER_PID" 2>/dev/null || true
        wait "$TIMER_PID" 2>/dev/null || true
        TIMER_PID=""
    fi
    if [ -n "$WATCHER_PID" ]; then
        if [ "$WATCHER_PG" = "1" ]; then
            kill -s TERM -- -"$WATCHER_PID" 2>/dev/null || true
        fi
        kill -s TERM "$WATCHER_PID" 2>/dev/null || true
        wait "$WATCHER_PID" 2>/dev/null || true
        WATCHER_PID=""
    fi
}

wait_group_gone() {
    _extra=0
    while kill -s 0 -- -"$CMD_PID" 2>/dev/null; do
        _pending=0
        if [ -s "$MARKER" ] && ! file_has_kill "$MARKER"; then
            _pending=1
        fi
        if [ -s "$EOF_MARKER" ] && ! file_has_kill "$EOF_MARKER"; then
            _pending=1
        fi
        if [ "$_pending" = "0" ]; then
            _extra=$((_extra + 1))
            if [ "$_extra" -gt 10 ]; then
                kill -s KILL -- -"$CMD_PID" 2>/dev/null || true
                break
            fi
        fi
        sleep 0.05
    done
}

# shellcheck disable=SC2329  # the TERM and INT traps call it
on_signal() {
    if [ -n "$CMD_PID" ]; then
        kill -s TERM -- -"$CMD_PID" 2>/dev/null || true
    fi
    cleanup_helpers
    rm -f "$MARKER" "$EOF_MARKER"
    exit "$1"
}

# Keep stdin on fd 3 for the watcher.
exec 3<&0

# Start the command in its own process group with stdin /dev/null.
set -m
bash -c "$CMD" </dev/null 3<&- &
CMD_PID=$!
set +m

# Start the hard-limit timer when HARD_S is not zero.
if ! is_zero "$HARD_S"; then
    set -m
    (
        set +m
        trap - TERM INT
        exec 3<&-
        sleep "$HARD_S" || exit 0
        printf 'term\n' >"$MARKER"
        kill -s TERM -- -"$CMD_PID" 2>/dev/null || true
        sleep "$KILL_DELAY_S" || exit 0
        kill -s KILL -- -"$CMD_PID" 2>/dev/null || true
        printf 'kill\n' >>"$MARKER"
    ) </dev/null &
    TIMER_PID=$!
    set +m
fi

# Start the stdin watcher on fd 3.
if [ ! -t 3 ]; then
    set -m
    WATCHER_PG=1
fi
(
    set +m
    trap - TERM INT
    while IFS= read -r _line <&3; do
        :
    done
    exec 3<&-
    printf 'term\n' >"$EOF_MARKER"
    kill -s TERM -- -"$CMD_PID" 2>/dev/null || true
    SLEEP_PID=""
    trap 'if [ -n "$SLEEP_PID" ]; then kill -s TERM "$SLEEP_PID" 2>/dev/null || true; fi; exit 0' TERM
    # shellcheck disable=SC2217  # keep the sleep off the stdin of the job
    sleep "$EOF_DELAY_S" </dev/null &
    SLEEP_PID=$!
    wait "$SLEEP_PID" 2>/dev/null || exit 0
    SLEEP_PID=""
    kill -s KILL -- -"$CMD_PID" 2>/dev/null || true
    printf 'kill\n' >>"$EOF_MARKER"
) </dev/null &
WATCHER_PID=$!
if [ "$WATCHER_PG" = "1" ]; then
    set +m
fi
exec 3<&-

trap 'on_signal 143' TERM
trap 'on_signal 130' INT

wait "$CMD_PID"
RC=$?

if [ -s "$MARKER" ] || [ -s "$EOF_MARKER" ]; then
    wait_group_gone
fi

cleanup_helpers

HARD_HIT=0
if [ -s "$MARKER" ]; then
    HARD_HIT=1
fi

rm -f "$MARKER" "$EOF_MARKER"

if [ "$HARD_HIT" = "1" ]; then
    exit 124
fi
exit "$RC"
