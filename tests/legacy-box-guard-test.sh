#!/usr/bin/env bash
# Legacy manual test cases of box-guard.sh: expected exit code, then the command.
t() {
    local want="$1" c="$2" got
    printf '{"tool_input":{"command":%s}}' "$(printf '%s' "$c" | jq -Rs .)" | bash ~/.claude/hooks/box-guard.sh >/dev/null 2>&1
    got=$?
    [ "$got" = "$want" ] && r=ok || r=FAIL
    echo "$r got=$got want=$want :: $(printf '%s' "$c" | tr '\n' ' ' | cut -c1-90)"
}
H='worker''-01'; M='192.0.2.''20'; S='box''-admin'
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
t 0 "printf '%s' 'agents reach $H and the macOS box only through box-run; a hook blocks a direct ssh/scp/rsync' >> notes.md"
t 2 "x=\$(ssh $H uptime)"
t 2 "bash -c 'ssh $H ls'"
t 2 "nice -n 19 taskset -c 12-23 rsync -a a $H:b"
t 2 "env FOO=1 timeout -k 5 20 ssh $H ls"
t 2 "cd x; $S reboot"
t 0 "echo 'run $S only as the lead'"
