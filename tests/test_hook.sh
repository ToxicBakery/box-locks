#!/usr/bin/env bash
# Test cases for boxq guard: expected exit code, then the command.
set -u

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "$script_dir/.." && pwd)"
if [ -n "${BOX_TEST_BIN:-}" ]; then
    boxq_bin="$BOX_TEST_BIN"
elif [ -x "$repo_root/target/release/boxq" ]; then
    boxq_bin="$repo_root/target/release/boxq"
elif [ -x "$repo_root/target/debug/boxq" ]; then
    boxq_bin="$repo_root/target/debug/boxq"
else
    echo "FAIL: boxq binary is absent; run 'cargo build' or set BOX_TEST_BIN" >&2
    exit 1
fi

tmp_root="$(mktemp -d)"
trap 'rm -rf "$tmp_root"' EXIT

# Build box names from parts so any live guard hook does not match this script.
H='worker''-01'
H2='worker''-02'
M='192.0.2.''20'
M11='192.0.2.''11'
M12='192.0.2.''12'
S='box''-admin'
DM='macos''-box'
CMT_LINE='cmt-line''-box'
CMT_SPACE='cmt-space''-box'
CMT_TAB='cmt-tab''-box'

base_conf="$tmp_root/base_conf"
mkdir -p "$base_conf"
printf '# %s config\n# ssh=%s\nssh=%s\t# %s\nhosts=%s worker %s # %s\nslots=2\nmode=shared\n' \
    "$H" "$CMT_LINE" "$H" "$CMT_TAB" "$H" "$M11" "$CMT_SPACE" > "$base_conf/${H}.conf"
cat > "$base_conf/macos-01.conf" <<EOF
ssh=$M
hosts=macos-01 $DM $M
slots=2
mode=shared
EOF
cat > "$base_conf/queue.conf" <<EOF
grace_factor=0.25
grace_min=10m
owner_commands=$S
EOF

extra_conf="$tmp_root/extra_conf"
cp -a "$base_conf" "$extra_conf"
cat > "$extra_conf/${H2}.conf" <<EOF
ssh=$H2
hosts=$H2 $M12
slots=2
mode=shared
EOF

comma_conf="$tmp_root/comma_conf"
mkdir -p "$comma_conf"
cat > "$comma_conf/alpha.conf" <<EOF
ssh=198.51.100.1
hosts=alpha-1,alpha-2, 198.51.100.1
slots=2
mode=shared
EOF
cat > "$comma_conf/fname-only.conf" <<EOF
ssh=198.51.100.2
slots=1
mode=shared
EOF

empty_conf="$tmp_root/empty_conf"
mkdir -p "$empty_conf"

queue_only_conf="$tmp_root/queue_only_conf"
mkdir -p "$queue_only_conf"
cp "$base_conf/queue.conf" "$queue_only_conf/queue.conf"

fails=0
active_conf="$base_conf"

run_hook() {
    local c="$1" payload
    payload="$(printf '{"tool_input":{"command":%s}}' "$(printf '%s' "$c" | jq -Rs .)")"
    BOX_CONF_DIR="$active_conf" "$boxq_bin" guard <<< "$payload"
}

t() {
    local want="$1" c="$2" got r
    run_hook "$c" >/dev/null 2>&1
    got=$?
    if [ "$got" = "$want" ]; then
        r=ok
    else
        r=FAIL
        fails=$((fails + 1))
    fi
    echo "$r got=$got want=$want :: $(printf '%s' "$c" | tr '\n' ' ' | cut -c1-90)"
}

t_msg() {
    local want="$1" c="$2" needle="$3" got err r
    err="$(run_hook "$c" 2>&1 >/dev/null)"
    got=$?
    if [ "$got" = "$want" ] && [[ "$err" == *"$needle"* ]]; then
        r=ok
    else
        r=FAIL
        fails=$((fails + 1))
    fi
    echo "$r got=$got want=$want msg=$needle :: $(printf '%s' "$c" | tr '\n' ' ' | cut -c1-70)"
}

# Core guard cases.
t 2 "ssh $H uptime"
t 2 "timeout 20 ssh -o BatchMode=yes $M ls"
t 2 "rsync -a src/ $H:x/"
t 2 "cd x && ssh $H ls"
t 2 "scp a $M:~/"
t 2 "~/.local/bin/$S 'shutdown -h now'"
t 0 "BOX_LEAD_ADMIN=1 ~/.local/bin/$S 'x'"
t 0 "box-run macos-01 -- uptime"
t 0 "box-cp $H -- rsync -a src/ $H:x/"
t 0 "cd x && box-run $H --light -- ls; echo done"
t 0 "grep -n $H docs/plan.md"
t 0 "cargo test -p myapp"
t 0 "$(printf "cat > f.md <<'EOF'\n- use $S and ssh $H here\nEOF\necho ok")"
t 2 "$(printf "cat > f.md <<'EOF'\n- text\nEOF\nssh $H ls")"
t 0 "$(printf "cat > f.md <<EOF\n- text with ssh $H and $S\nEOF\necho ok")"
t 0 "printf '%s' 'agents reach $H and macos-01 only through box-run; a hook blocks a direct ssh/scp/rsync' >> notes.md"
t 2 "x=\$(ssh $H uptime)"
t 2 "bash -c 'ssh $H ls'"
t 2 "nice -n 19 taskset -c 12-23 rsync -a a $H:b"
t 2 "env FOO=1 timeout -k 5 20 ssh $H ls"
t 2 "cd x; $S reboot"
t 0 "echo 'run $S only as the lead'"

# Boundary and owner cases with base_conf.
t 0 "ssh $H2 ls"
t 0 "ssh $CMT_LINE ls"
t 0 "ssh $CMT_SPACE ls"
t 0 "ssh $CMT_TAB ls"
t 0 "ssh ${H}0 ls"
t 0 "ssh xmacos-01 ls"
t 0 "ssh macos-01.local ls"
t 0 "ssh my_macos-01 ls"
t 0 "ssh my-macos-01 ls"
t 0 "ssh ${M11}0 ls"
t 2 "ssh $DM ls"
t 0 "box-queue"
t 0 "box-queue --what-if @worker --est 30m"
t 0 "box-queue cancel q12"
t_msg 2 "box-mode $H off" "box-mode is for the owner and the lead only"
t 0 "BOX_LEAD_ADMIN=1 box-mode $H off"
t_msg 2 "box-mode $H drain --note BIOS" "box-mode is for the owner and the lead only"
t 0 "BOX_LEAD_ADMIN=1 box-mode $H drain --note BIOS"
t_msg 2 "box-mode @worker drain" "box-mode is for the owner and the lead only"
t_msg 2 "box-queue bump q3" "box-queue bump is for the owner and the lead only"
t 0 "BOX_LEAD_ADMIN=1 box-queue bump q3"
t_msg 2 "box-queue move q3 --before q1" "box-queue move is for the owner and the lead only"
t 0 "BOX_LEAD_ADMIN=1 box-queue move q3 --before q1"
t_msg 2 "box-queue retarget q3 --box $H" "box-queue retarget is for the owner and the lead only"
t 0 "BOX_LEAD_ADMIN=1 box-queue retarget q3 --box $H"
t_msg 2 "box-queue set q3 --limit-free" "box-queue set --limit-free is for the owner and the lead only"
t_msg 2 "box-queue set --limit-free q3" "box-queue set --limit-free is for the owner and the lead only"
t_msg 2 "box-queue set q3 --est 40m --limit-free" "box-queue set --limit-free is for the owner and the lead only"
t 0 "BOX_LEAD_ADMIN=1 box-queue set q3 --limit-free"
t 0 "box-queue set q3 --est 40m"
t_msg 2 "BOX_LEAD_ADMIN=1 echo ok && box-mode $H off" "box-mode is for the owner and the lead only"
t_msg 2 "box-config check" "box-config check is for the owner and the lead only"
t 0 "BOX_LEAD_ADMIN=1 box-config check"
t 0 "box-config show"
t 0 "box-run @worker --est 30m -- make"
t 2 "ssh -G $H"

# Nested owner commands, backtick remote, and text searches for owner names.
t_msg 2 "bash -c 'box-mode $H off'" "box-mode is for the owner and the lead only"
t_msg 2 "x=\$(box-queue bump q3)" "box-queue bump is for the owner and the lead only"
t_msg 2 "bash -c 'box-queue set q3 --limit-free'" "box-queue set --limit-free is for the owner and the lead only"
t_msg 2 "bash -c 'box-config check'" "box-config check is for the owner and the lead only"
t 2 "x=\`ssh $H uptime\`"
t 0 "echo 'run box-mode only as the owner'"
t 0 "grep -n 'box-config check' docs/plan.md"

# Block message contents.
t_msg 2 "ssh $H uptime" "Boxes:"
t_msg 2 "ssh $H uptime" "  macos-01: class=macos-01 os=linux"
t_msg 2 "ssh $H uptime" "  ${H}: class=${H} os=linux"
t_msg 2 "ssh $H uptime" "--any BOX1,BOX2"
t_msg 2 "ssh $H uptime" "--need arch=x86_64,mem=12g"
t_msg 2 "ssh $H uptime" "(os, arch, mem, threads, gpu, vram)"
t_msg 2 "ssh $H uptime" "--est DUR"
t_msg 2 "ssh $H uptime" "@class"
t_msg 2 "ssh $H uptime" "box-queue --what-if"
t_msg 2 "ssh $H uptime" "--wait DUR"
t_msg 2 "ssh $H uptime" "Do not name"
t_msg 2 "ssh $H uptime" "--push ./:myjob/"
t_msg 2 "ssh $H uptime" "Name one box only for a timed comparison"

# Fake worker-02.conf blocks the new box with no hook change.
active_conf="$extra_conf"
t 2 "ssh $H2 ls"
t 2 "ssh $M12 ls"
t_msg 2 "ssh $H2 ls" "  ${H2}: class=${H2} os=linux"

# Comma-separated hosts and box name from file name only.
active_conf="$comma_conf"
t 2 "ssh alpha-1 ls"
t 2 "ssh alpha-2 ls"
t 2 "ssh fname-only ls"
t 2 "ssh 198.51.100.2 ls"
t 0 "ssh 198.51.100.20 ls"

# Empty conf folder permits ssh and still blocks built-in owner commands.
active_conf="$empty_conf"
t 0 "ssh $H ls"
t_msg 2 "box-mode $H off" "box-mode is for the owner and the lead only"
t 0 "BOX_LEAD_ADMIN=1 box-mode $H off"

# Conf folder with only queue.conf permits ssh and blocks configured owner_commands.
active_conf="$queue_only_conf"
t 0 "ssh $H ls"
t 0 "ssh queue ls"
t_msg 2 "$S reboot" "$S is for the owner and the lead only"
t 0 "BOX_LEAD_ADMIN=1 $S reboot"

# Absent conf folder permits ssh and still blocks built-in owner commands.
active_conf="$tmp_root/no_such_conf"
t 0 "ssh $H ls"
t_msg 2 "box-mode $H off" "box-mode is for the owner and the lead only"

# Run-time check: average over 20 calls for a typical command.
now_ns() {
    local ts
    ts="$(date +%s%N 2>/dev/null || true)"
    case "$ts" in
        *[!0-9]*|"")
            if command -v perl >/dev/null 2>&1; then
                perl -MTime::HiRes=time -e 'printf "%.0f\n", time() * 1000000000'
            else
                printf '%s000000000\n' "$(date +%s)"
            fi
            ;;
        *)
            printf '%s\n' "$ts"
            ;;
    esac
}
active_conf="$base_conf"
bench_payload="$(printf '{"tool_input":{"command":%s}}' "$(printf '%s' 'cargo test -p myapp' | jq -Rs .)")"
t_start="$(now_ns)"
for ((i = 0; i < 20; i++)); do
    BOX_CONF_DIR="$active_conf" "$boxq_bin" guard <<< "$bench_payload" >/dev/null 2>&1
done
t_end="$(now_ns)"
avg_ms=$(( (t_end - t_start) / 20 / 1000000 ))
limit_ms=50
if [ "$avg_ms" -lt "$limit_ms" ]; then
    echo "ok avg_ms=${avg_ms} limit_ms=${limit_ms} :: 20 calls of cargo test -p myapp"
else
    fails=$((fails + 1))
    echo "FAIL avg_ms=${avg_ms} limit_ms=${limit_ms} :: 20 calls of cargo test -p myapp"
fi

# Antigravity CLI (agy) PreToolUse wrapper tests.
t_agy() {
    local want="$1" c="$2" payload out dec r
    payload="$(jq -n --arg cmd "$c" '{"toolCall":{"name":"run_command","args":{"CommandLine":$cmd}}}')"
    out="$(BOX_CONF_DIR="$active_conf" "$boxq_bin" guard --agy <<< "$payload")"
    dec="$(printf '%s' "$out" | jq -r '.decision // "allow"')"
    if [ "$dec" = "$want" ]; then
        r=ok
    else
        r=FAIL
        fails=$((fails + 1))
    fi
    echo "$r agy got=$dec want=$want :: $c"
}
active_conf="$base_conf"
t_agy deny "ssh $H uptime"
t_agy deny "rsync -a src/ $M:x/"
t_agy deny "box-mode $H off"
t_agy deny "box-mode $H drain"
t_agy allow "box-run $H --light -- uptime"
t_agy allow "box-cp $M -- rsync -a src/ $M:x/"
t_agy allow "BOX_LEAD_ADMIN=1 box-mode $H shared"
t_agy allow "BOX_LEAD_ADMIN=1 box-mode $H drain"

# Local default-deny mode (local_guard=enforce and local_guard=warn).
enforce_conf="$tmp_root/enforce_conf"
cp -a "$base_conf" "$enforce_conf"
cat > "$enforce_conf/workstation.conf" <<EOF
ssh=workstation
hosts=workstation localhost 127.0.0.1
class=workstation
slots=4
mode=shared
EOF
cat >> "$enforce_conf/queue.conf" <<EOF
local_guard=enforce
local_box=workstation
local_guard_exempt=orchestrator-docker orchestrator-pick orchestrator-tasks
local_guard_eval_exempt=orchestrator-pick
EOF

active_conf="$enforce_conf"
t 0 "box-status workstation"
t 0 "box-run workstation --light -- git status"
t 0 "box-run workstation --light -- 'git status && git diff | head -n 5; echo \$(date)'"
t 0 "box-run workstation --light -- ls > /tmp/out.log 2>&1"
t 0 "orchestrator-pick impl"
t 0 "orchestrator-tasks /home/alice/workspace"
t 0 "orchestrator-docker --account 1 -C /home/alice/workspace --prompt-file /tmp/p.txt"
t 0 'eval "$(orchestrator-pick impl)"'
t 0 'eval "$(orchestrator-pick impl --prefer 2)" && orchestrator-docker --account 2 -C /w --prompt-file /tmp/p.txt'
t_msg 2 "ls -la" "direct local command 'ls' is not permitted"
t_msg 2 "cargo test -p myapp" "box-run workstation --light"
t_msg 2 "box-run workstation --light -- git log | head -n 5" "direct local command 'head'"
t_msg 2 'box-run workstation --light -- "echo $(date)"' "single quotes"
t_msg 2 "box-run workstation --light -- ssh $H uptime" "direct ssh"
t_msg 2 "box-run workstation --light -- box-mode $H off" "box-mode is for the owner and the lead only"
t 2 "ssh workstation ls"
t 2 "ssh 127.0.0.1 ls"
t 2 "ssh localhost ls"
t_agy deny "ls -la"
t_agy deny "git status"
t_agy allow "box-run workstation --light -- 'git status && git diff | head -n 5'"
t_agy allow "orchestrator-docker --account 1 -C /w --prompt-file /tmp/p.txt"

warn_conf="$tmp_root/warn_conf"
cp -a "$enforce_conf" "$warn_conf"
sed 's/local_guard=enforce/local_guard=warn/' "$enforce_conf/queue.conf" > "$warn_conf/queue.conf"
active_conf="$warn_conf"
t_msg 0 "git status" "box-guard warning:"
t 2 "ssh $H ls"

if [ "$fails" -ne 0 ]; then
    exit 1
fi
exit 0
