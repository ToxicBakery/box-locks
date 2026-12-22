# Box queue: implementation notes

Date: 2026-12-14. This file adds to `docs/queue-design.md` (the design). Where the two
files differ, this file is correct. Section numbers like "D3.5" refer to the design.

## 1. Owner decisions of 2026-12-14

1. Q1: the tools are in the `box-locks` git repository. The local clone links into
   `~/.local/bin`.
2. Q2: the queue stops a job at the hard limit, `est + max(est * 0.25, 10m)`. Exit code 76.
3. Q3: one agent is one agent session. See section 5.
4. The install replaces the live tools after all tests pass. The config keys of D9.1 are
   approved (`hosts=`, `class=`, `tags=`, `os=darwin`, `copy_tool=`).
5. All other open questions use the recommended defaults of the design (section 9).

## 2. Repository layout

```
src/          native Rust implementation of the multicall boxq binary and embedded remote_wrap.sh
config/       example box configs and queue.conf
plugins/      hostpulse watcher plugin and deployment templates
docs/         queue-design.md, queue-impl.md
scripts/      cross-platform release build script
tests/        Rust integration tests, hook guard tests (test_hook.sh), and watcher plugin tests
```

## 3. Rules for the code

- Native Rust multicall binary (`boxq`) for Linux and macOS.
- Tests: run `cargo test`, `cargo clippy --all-targets -- -D warnings`, `bash tests/test_hook.sh`,
  and `node --test tests/test_hostpulse_watcher.mjs`.
- No test reads the real config or state, or connects to a box. Each test uses a temporary
  folder for `BOX_CONF_DIR` and `BOX_STATE_DIR`, and boxes with `transport=local`.
- A test that needs `rsync` or `shellcheck` skips when the tool is not installed.
- Environment variables:
  - `BOX_CONF_DIR` (default `~/.config/box-locks`), `BOX_STATE_DIR` (default
    `~/.local/state/box-locks`).
  - `BOX_CLOCK_SCALE` (default 1) and `BOX_CLOCK_EPOCH` (see section 4).
  - `BOX_PASS_S`: the real time between two scheduler passes of a waiter (default 5).
  - `BOX_HOME`: the home folder for paths outside the two folders above
    (`~/.agy-docker/ssh/config`, install targets). Default `$HOME`.
- Errors: `boxq.errors.BoxError(code: int, message: str)`. The CLI prints
  `box: <message>` to stderr and exits with `code`.
- Exit codes: 64 usage error, 75 refused for now, 76 hard limit, 77 cancelled or each target
  box drains. Other codes are the exit code of the remote command.

## 4. Time

- "Queue time" is the time of the schedule: estimates, hard limits, starts, ETAs, mode
  times, and tombstone ages. `Clock.now()` returns queue time as float epoch seconds.
- With `BOX_CLOCK_SCALE=s` and `BOX_CLOCK_EPOCH=E` (real epoch seconds), queue time is
  `E + (time.time() - E) * s`. All processes of one test use the same `E`. When the scale
  is 1, `E` has no effect. When the scale is not 1 and `E` is not set, `Clock` raises
  `ValueError`.
- `Clock.sleep(d)` sleeps `d / s` real seconds. `Clock.real(d)` returns `d / s`.
- The remote wrapper and all local timers get real seconds: `Clock.real(hard_s)`.
- Liveness uses real time: the `heartbeat` field holds the real time (ISO text), and
  `heartbeat_timeout` and the 10-minute rule of D2.6 compare it with `time.time()`.
  The pass interval `BOX_PASS_S` is real seconds.
- JSON and `slotN.info` store times as local ISO text with the UTC offset and whole
  seconds, for example `2026-12-14T10:00:05-08:00`. `boxq.clock.iso(t)` and
  `boxq.clock.parse_iso(text)` convert.
- Text output shows local time (`HH:MM`, or `HH:MM:SS` where the design shows seconds).

## 5. Agent identity (Q3)

`boxq.identity.default_agent(env, pid) -> str` gives the fairness key. The first rule
that gives a value is used:

1. `BOX_AGENT` in the environment: the value (letters, digits, `.`, `_`, `-`; at most 32
   characters; other text gives exit 64).
2. `CLAUDE_CODE_SESSION_ID` (Claude Code sets it in the environment of each Bash tool
   call; subagents get the value of their parent session): `cc-` and the first 8
   characters.
3. `AGY_CONVERSATION_ID` (for an agy run that sets it):
   `agy-` and the first 8 characters.
4. The parent process tree, from the parent of `pid` up to pid 1: the first process with
   the command name `claude` gives `cc-p<pid>`; `agy` or `antigravity` gives `agy-p<pid>`.
5. `user-<session id of pid>` (field 6 of `/proc/<pid>/stat`).

`--agent NAME` on a command overrides the result only when `BOX_LEAD_ADMIN=1` is set,
or when NAME is equal to the default name. Else exit 64.

## 6. Files

- `queue.json`: as D2.4, plus the request fields `limit_free` (bool) and `settle_s` (int).
  The `reset_epoch` that a waiter saw on its last pass is not stored; each waiter keeps it
  in memory.
- `slotN.info`: `key=value` lines. Keys: `pid`, `pid_start`, `id`, `seq`, `agent`, `kind`,
  `label`, `box`, `est_s`, `hard_s`, `allow_io` (0 or 1), `start` (format
  `%Y-%m-%d %H:%M:%S`, as the legacy tools), `start_ts` (queue time, float), `cwd`, `cmd`
  (first 300 characters). A legacy file has only `pid kind label start cwd cmd`.
- `light.lock.K` (K = 1 .. `light_max`), `copy.lock.K` (K = 1 .. `copy_max`) in the box
  folder. `light-rate.json` and `light-rate.lock` in the state folder.
- `errors.log` in the state folder: one line for each recovery event.

## 7. The remote command

- `src/remote_wrap.sh` is the wrapper (D4.3), embedded into `boxq`. Arguments: `HARD_S KILL_DELAY_S EOF_DELAY_S
  CMD`. The times are real seconds and can have a fraction. `HARD_S` 0 means no limit.
- The wrapper starts `bash -c "$CMD" </dev/null` in a new process group, so the command
  does not read the stdin of the wrapper. It reads its own stdin until end of file.
- `remote_command(box, req_env, cmd, hard_real_s) -> list[str]`:
  - `transport=local`: `["bash", <path of remote_wrap.sh>, HARD, "60", "30", CMD2]`.
  - `transport=ssh`: `["ssh", "-o", "BatchMode=yes", "-o", "ServerAliveInterval=30",
    "-o", "ServerAliveCountMax=6", <ssh>, REMOTE]`, where REMOTE is
    `bash -c <quote(wrapper text)> boxwrap HARD 60 30 <quote(CMD2)>`.
  - `CMD2` is `export BOX_NAME=<v> BOX_REQUEST_ID=<v> BOX_EST_S=<v> BOX_HARD_S=<v>; ` and
    then the user command text. Each value is quoted with `shlex.quote`. A light job has
    `BOX_REQUEST_ID=light`.
- `box-run` starts this argv with `stdin=subprocess.PIPE` and never writes to it. It closes
  no fd of the pipe until the job ends. stdout and stderr pass through.
- The kill delays (60 s, 30 s) are real seconds. They are not scaled.

## 8. Install

- `boxq install [--dry-run] [--repo DIR] [--home DIR] [--bin PATH]`:
  1. Refuses while any legacy waiter lives (a `pending-exclusive` file with a live pid),
     or while any slot lock of any box is held (no job may run during the install).
  2. Makes a backup folder `~/.local/share/box-locks/backup-<YYYYmmdd-HHMMSS>/` with the old
     scripts, `~/.local/lib/box-lock.sh`, the hook wrappers, and all `*.conf` files.
  3. Installs `~/.local/bin/boxq`, symlinks `~/.local/bin/<name>` -> `~/.local/bin/boxq` for
     the commands, and writes `~/.claude/hooks/box-guard.sh` and
     `~/.gemini/config/hooks/box-guard-agy.sh` wrappers.
  4. Moves `~/.local/lib/box-lock.sh` into the backup.
  5. Adds the config keys of D9.1 that are missing (never changes `mode`, `slots`, `ssh`).
  6. Writes `queue.conf` from `config/queue.conf` if it does not exist.
  7. Prints each action. `--dry-run` prints the actions and changes nothing.
- `boxq install --restore <backup folder>` puts the old files back.

## 9. Defaults for the open questions

| Question | Default used |
|----------|--------------|
| Q3 owner priority | none: the owner shell is one more agent (`user-<sid>`) |
| Q4 | `box-mode` and the owner subcommands of `box-queue` need `BOX_LEAD_ADMIN=1` (hook) |
| Q5 | the mode stays when `mode_until` passes; ETAs become "unknown" |
| Q6 | light jobs: 60 s, 3 at a time on a box, 20 in 10 min for each agent, no allowlist |
| Q7 | request option `--settle DUR` |
| Q8 | a bare number in `--est` means minutes; in `--wait` it means seconds |
| Q9 | `max_slots_per_agent=2`, `max_queued_per_agent=4`, `max_exclusive_per_agent=1`, `max_est_exclusive=3h`, `max_est_shared=12h`, same for macOS boxes |
| Q10 | optional per-box tags (for example `tags=gpu`) |
| Q11 | the hook continues to block `ssh -G <box>` |
| Q12 | `require_est=warn` at the install; the owner sets `error` after 7 days |

## 10. Changes to the scheduler rule

- Freeze (D3.2): a request becomes frozen only when each placed request before it in the
  queue order is frozen too. Frozen requests sort first. Without this rule, a frozen
  backfill job could pass an earlier request that is not frozen, start before it, and
  delay it past its `eta_latest`.
- Sticky box (D3.2): the rule applies only while the reserved box can take the request.
  When the owner sets the box to `hold`, `off`, or `drain`, the request is placed again.

## 11. Drain mode (owner request of 2026-12-18)

The owner requested a way to stop new queue jobs on a box for maintenance while active work
finishes. We added the `drain` mode instead of an `off` flag, because `off` refuses light jobs
and copies and keeps the queue. `config.drain_refusal` builds the refusal text, and
`runner.submit`, `Waiter.pass_once`, and `cli.main_mode` enforce it with exit code 77.
`schedule._box_skip_reason` skips drain boxes in placement, and `views.drain_state` calculates
the counts and the `drained` state for `box-status`.

## 12. Local host box and default-deny guard

A local Linux workstation can be configured as a compute box so agents run all shell commands
through `box-run`. An example `workstation.conf` uses loopback SSH (`transport=ssh`,
`ssh=workstation`) from both the host and container sessions, so every local job enters the same
user cgroup slice (`box-local.slice`).

- Capacity and cgroup caps: `box-local.slice` sets memory and CPU caps (for example
  `MemoryMax=80G`, `MemorySwapMax=0`, `CPUQuota=3200%`). The box config sets `slots=4`,
  `light_max=16`, `light_rate=120/10m`,
  `slot_cpus=0-3,24-27;4-7,28-31;8-11,32-35;12-15,36-39`, and `slot_cpu_quota=800%`. Each shared
  slot gets 4 cores (8 threads), and an exclusive job gets 16 cores (32 threads).
- Per-box quotas: `max_slots_per_agent`, `max_queued_per_agent`, `max_exclusive_per_agent`, and
  `light_rate` apply per box instead of across all boxes. A `<box>.conf` file can override each
  quota and `light_rate`.
- Working folder and quiet mode: `box-run` accepts `-C DIR` (`--cwd DIR`) and `-q` (`--quiet`).
  When `preserve_cwd=true` is set on a box, `box-run` changes to the caller folder before the
  command starts.
- Default-deny guard: `box-guard` and `box-guard-agy` use a quote-aware shell parser. When
  `local_guard=enforce` is set in `queue.conf`, only `box-*` commands, commands in
  `local_guard_exempt`, and `eval "$(<cmd> ...)"` for commands in `local_guard_eval_exempt` pass.
  Extra owner-only commands come from `owner_commands`, and `local_box` sets the box name shown in
  refusal messages. All other direct local commands are blocked.

## 13. macOS as the central host

The native Rust `boxq` binary supports macOS (`arm64` and `x86_64`) as the central host.

- Process inspection: `boxq` uses `libproc` (`PROC_PIDTBSDINFO`) and `getsid` on macOS for liveness
  checks and agent identity.
- Local macOS box config: use `transport=local`, `os=darwin`, `preserve_cwd=true`, `slots`, and
  `threads` (see `config/examples/macos-host.conf`). The `ssh` key is optional when
  `transport=local`.
- Unsupported Linux keys: `box-config check` reports an error when `cgroup_slice`, `slot_cpus`,
  `slot_cpu_quota`, `light_cpus`, or `light_cpu_quota` is set with `os=darwin`. `box-run` never
  emits `systemd-run` or `taskset` for `os=darwin`.
- Thread allocation: when `threads` is set on a box without CPU sets or quotas, `box-run` sets
  `BOX_SLOTS` and `BOX_THREADS` to the slot share for shared, exclusive, and light jobs.
- Command guard and estimates: `box-guard` handles `gtimeout`, `caffeinate`, `arch`, and
  `taskpolicy` wrappers, and `box-run` reads `gtimeout` durations when `--est` is absent.
- Install and release builds: install with `./dist/boxq-darwin-arm64 install --repo .` (or
  `boxq-darwin-x86_64`). Use `scripts/build-release.sh --all --linux-box <box>` to build all four
  targets from a macOS central host.

## 14. Multi-slot shared jobs

`box-run` and `box-queue --what-if` accept `--slots N` (`N >= 1`) for shared jobs that need more
than 1 slot without `--exclusive`.

- Validation: `box-run` rejects `--slots` with `--exclusive` or `--light`, and rejects a slot
  count above the capacity of all candidate boxes (exit code 64).
- Schedule and quotas: the scheduler reserves `N` slots in `earliest_fit` and enforces
  `in_use + N <= max_slots_per_agent` per box unless `--limit-free` is set.
- Locks and resources: `acquire_locks` takes `N` free slot locks atomically (and releases them if
  fewer than `N` slots are free). `slot_resources` merges `slot_cpus`, scales `slot_cpu_quota`,
  and computes `BOX_SLOTS` and `BOX_THREADS` for the held slots. Light jobs and copies continue
  to run alongside multi-slot shared jobs.
- Views: `box-status`, `box-queue`, and hostpulse display multi-slot shared jobs as `shared(N)`
  and include `slots` in JSON entries.
