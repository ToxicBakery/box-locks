# box-locks

`box-locks` is a file-locked job queue, host lock system, and command guard for shared compute boxes.
It coordinates multiple agents and human users across Linux and macOS compute hosts without a daemon.

The repository ships a native Rust multicall binary (`boxq`) for Linux (`x86_64`, `aarch64`) and macOS (`arm64`, `x86_64`).

## Goals

- **Share compute boxes fairly**: Give each agent fair access through round-robin order and per-box quotas.
- **Keep queue state crash-safe**: Use kernel `flock` locks and atomic file renames with no daemon process.
- **Give predictable start times**: Require run-time estimates (`--est`) so the scheduler calculates ETAs and upper limits (`eta_latest`).
- **Protect benchmarks and maintenance**: Enforce exclusive access, idle settle windows, hard time limits, and a safe `drain` mode.
- **Stop orphan remote jobs**: Terminate remote process groups at the hard limit or when the local SSH pipe closes.
- **Contain local host compute**: Route local commands through `box-run` with per-slot CPU sets, cgroup slices, and a default-deny hook guard.
- **Run fast on Linux and macOS**: Provide one self-contained native binary with minimal startup overhead for hooks and CLI commands.

## Features

### Queue and Scheduler

- **Daemonless design**: Each `box-run` waiter holds `queue.lock` briefly to clean state, calculate the schedule, and start its job.
- **Conservative backfill**: Requests sort by `(-priority, sub, frozen, round, seq)`. A later request starts early only if it finishes, at its hard limit, before each earlier reservation.
- **Freeze and sticky box**: When a request ETA enters `freeze_window` (default `15m`), the request freezes on its reserved box. New requests cannot pass it.
- **Flexible targets**: Target one box (`worker-01`), a class (`@worker`), a list (`--any a,b`), tags (`--tag gpu`), or box facts (`--need os=,arch=,mem=,threads=,gpu=,vram=`).
- **Crash recovery**: Dead waiters, zombies, reused PIDs, and lost slot locks clear automatically. Corrupt `queue.json` falls back to `queue.json.bak` or rebuilds active jobs from `slotN.info` files.

### Job Kinds

| Kind | Invocation | Slots | Queued | Purpose |
|---|---|---|---|---|
| Shared | `box-run TARGET [--slots N] --est DUR -- <cmd>` | 1..N | Yes | Builds, tests, and standard compute jobs |
| Exclusive | `box-run TARGET --exclusive --est DUR -- <cmd>` | All | Yes | Timed benchmarks and isolated hardware runs |
| Light | `box-run BOX --light -- <cmd>` | 0 | No | Short checks under 60 s (`git`, `ls`, `ps`, `rg`) |
| Copy | `box-cp BOX -- rsync\|scp <args>` | 0 | No | File transfers with a 30 m default limit |

Each target type (a box, `@worker`, `--any`, `--tag`, or `--need`) supports `--push LOCAL:REMOTE` before the command and `--pull REMOTE:LOCAL` after the command.

### Box Facts and Needs

Each `<box>.conf` can declare box facts: `arch` (`x86_64` or `arm64`), `mem_gb`, `slot_threads`, `slot_mem_gb`, and `gpus`.
These facts show in `box-status`, `box-status --json`, `box-queue --json`, `box-config show`, and the hook block message.

`--need KEY=VALUE[,KEY=VALUE]` selects boxes by `os`, `arch`, `mem`, `threads`, `gpu`, and `vram`.
For a shared job, memory and threads compare with one slot share times `--slots`, up to the box total.
For an exclusive job, they compare with the full box.
A box with no data for a named key is not a candidate.
`--need` only filters candidate boxes, and it sets no memory limit on the box.

The `gpus` key lists `TYPE[:MEM]` items with types `amd`, `nvidia`, `intel`, or `apple`.
An absent `gpus` key means the GPU state is not known, and `gpus=none` means the box has no GPU.
The list order gives the GPU number from `0`.
With `--need`, `gpu=TYPE` or `gpu=any` and `vram=SIZE` match on the same GPU.
`vram` compares with the full memory of that one GPU, not a slot share and not the sum of all GPUs.

`--need gpu=` selects a box, but it does not reserve the GPU.
Two shared jobs can use one GPU at the same time.
A job that must have the GPU with no other queue job on the box uses `--exclusive`.

### Time Limits and History

- **Hard limit**: Each queued job stops at `est + max(est * grace_factor, grace_min)` (default `est + max(25%, 10m)`).
- **Embedded remote wrapper**: `boxq` embeds `src/remote_wrap.sh` (Bash 3.2+ on macOS and Bash 5 on Linux). The wrapper starts each command in a new process group. It sends `SIGTERM` and then `SIGKILL` at the hard limit or on stdin EOF.
- **Run-time history**: Finished jobs append records to `history.jsonl`, with `target`, `pinned`, `submitted`, and `wait_s`. `box-queue --history` shows `real/est` ratios and a summary line with the pinned share and the median wait time.

### Hints

- **Pin hint**: When `pin_hint=on` (default), `box-run` and `box-queue --what-if` check a pinned shared request against other compatible boxes. They print a hint when another box can start the job at least `pin_hint_min` (default `5m`) earlier. The hint prints that box, its facts, and a `--any` list. It never moves a job or copies files, because the queue has no folder sync. When the pinned box uses the local work folder (`preserve_cwd=true` or `transport=local`), the other box does not have that folder. In that case, the hint tells the agent to add `--push LOCAL:REMOTE` and `--pull REMOTE:LOCAL` with `--any`.
- **Estimate hints**: At submit, `box-run` prints a hint when recent jobs for the same `--label` have a median `real/est` ratio above `1.2x`. Two low-estimate hints use `est_hint_low` (default `0.5`; `0` turns them off). At submit, `box-run` prints a hint when `--est` is above `10m` and recent successful jobs for that label fall below `est_hint_low`. At job end, `box-run` prints a line when a successful job (`rc == 0`) finishes below `est_hint_low` of an estimate above `10m`.

### Owner Modes and Maintenance

`box-mode <box|@class> <mode>` controls box availability:

- `shared`: Shared and exclusive jobs start normally.
- `exclusive-only`: Only exclusive jobs start; shared requests stay queued.
- `drain`: Active jobs finish, light jobs and copies stay permitted, and new queue jobs fail with exit code `77`.
- `hold`: The owner uses the box; queued requests stay in the queue with optional `--until TIME` and `--note TEXT`.
- `off`: The box is down or paused; queued requests stay until `--wait` ends or the mode changes.

### Local Host Isolation

On a Linux central host, a box config can define `cgroup_slice`, `slot_cpus`, `slot_cpu_quota`, `light_cpus`, `light_cpu_quota`, and `preserve_cwd=true`.
`box-run` wraps Linux jobs in `systemd-run --user --scope` and `taskset -c`.
It also exports `BOX_SLOTS`, `BOX_CPUS`, and `BOX_THREADS`, and keeps the caller folder.
Only the job shell reads `$NAME` and `${NAME}` in the command: `box-run` turns off the variable replacement of `systemd-run`.
On each box, `box-run` adds `~/.cargo/bin` to the end of the `PATH` of the job.

On a macOS central host (`os=darwin`), use `transport=local`, `preserve_cwd=true`, `slots`, and `threads` (see `config/examples/macos-host.conf`).
Linux cgroup and CPU set keys are not supported when `os=darwin`, and `box-config check` reports them as errors.
When `threads` is set on a macOS box, `box-run` calculates the thread share for each job and exports `BOX_SLOTS` and `BOX_THREADS`.

### PreToolUse Command Guard

`box-guard` (Claude Code) and `box-guard-agy` (Antigravity CLI) parse shell commands with a quote-aware parser.
The guard checks heredocs, `$()` substitutions, backticks, `bash -c`, and wrapper tools (`env`, `timeout`, `gtimeout`, `caffeinate`, `arch`, `taskpolicy`, `nice`, `taskset`, `sudo`).

- Blocks direct `ssh`, `scp`, `rsync`, `sftp`, and `sshfs` calls to configured boxes.
- Blocks owner actions (`box-mode`, `box-queue bump|move|retarget`, `box-queue set --limit-free`, `box-config check`, and any extra commands in `owner_commands`) without `BOX_LEAD_ADMIN=1`.
- Enforces `local_guard=enforce` (or `warn`) in `queue.conf` so direct local commands must use `box-run <local_box>`, with optional `local_guard_exempt` and `local_guard_eval_exempt` lists.

The block message lists the facts of each box, and shows one `--push` / `--pull` example with a class target.
It tells the agent not to name the local box only because the files are there.
It also gives the valid reasons to name one box: a timed comparison, special hardware or tags, or a very short job.

`config/examples/hooks/` has example hook entries for Claude Code (`settings.json`) and Antigravity (`hooks.json`), and the `queue.conf` keys that make the box commands mandatory.

### Native Linux and macOS Support

- **Linux**: Reads process state, start ticks, parent PID, and session ID from `/proc/<pid>/stat` and `/proc/<pid>/comm`.
- **macOS**: Reads process state, start timestamp, parent PID, and command name via `libproc` (`PROC_PIDTBSDINFO`) and `getsid`.
- **File locks**: Uses BSD `flock` with `O_CLOEXEC` on both platforms so child processes never inherit lock descriptors.

## Commands

All commands dispatch from the single `boxq` binary via symlinks or `boxq <command>`:

| Command | Role |
|---|---|
| `box-run` | Validate, queue, and run a shared, exclusive, or `--light` job |
| `box-cp` | Validate and run `rsync` or `scp` to or from one box |
| `box-status` | Show box modes, active slots, drain state, and queues (`--json` supported) |
| `box-mode` | Change box mode, `--until`, `--note`, `--slots`, `--cancel-queue`, or `--stop-running` |
| `box-queue` | View queue, test `--what-if`, inspect `--history`, or run `cancel`, `bump`, `move`, `retarget`, `set` |
| `box-config` | Validate box configs, SSH access, and agy guard hooks (`check [--no-ssh]`, `show`) |
| `box-guard` / `box-guard-agy` | Run PreToolUse command policy checks for Claude Code or Antigravity |
| `boxq hostpulse` | Publish per-box `box-locks.json` state for [hostpulse](https://github.com/ToxicBakery/hostpulse) (`dump`, `push`, `watch`) |
| `boxq install` | Run safety checks, back up current files, install `boxq` and symlinks, or `--restore` a backup |

### Exit Codes

- `0` or remote exit code: Command completed.
- `64`: Usage error, unknown box, invalid option, or invalid estimate.
- `75`: Refused for now (wait ended, mode `hold`/`off`, quota limit, or light/copy slots busy).
- `76`: Stopped at the hard time limit.
- `77`: Cancelled by the owner or agent, or all target boxes are in `drain` mode.

## Configuration and State

Configuration files live in `~/.config/box-locks/` (override with `BOX_CONF_DIR`):

- `queue.conf`: Global defaults (`grace_factor`, `grace_min`, `freeze_window`, `overrun_step`, `require_est`, `local_guard`, `local_box`, `owner_commands`, `local_guard_exempt`, `local_guard_eval_exempt`, `pin_hint`, `pin_hint_min`, `est_hint_low`, quotas, timeouts, and `light_rate`). See `config/queue.conf`.
- `<box>.conf`: Per-box options (`ssh`, `hosts`, `class`, `tags`, `slots`, `mode`, `os`, `arch`, `mem_gb`, `slot_threads`, `slot_mem_gb`, `gpus`, `perf_epoch`, `transport`, `copy_tool`, per-box quota overrides, and optional cgroup/CPU limits). See `config/examples/`.

Runtime state lives in `~/.local/state/box-locks/` (override with `BOX_STATE_DIR`):

- `queue.lock`, `queue.json`, `queue.json.bak`, `queue.epoch`, `errors.log`
- `history.jsonl`, `history.lock`, `light-rate.json`, `light-rate.lock`
- `<box>/slotN.lock`, `<box>/slotN.info`, `<box>/light.lock.K`, `<box>/copy.lock.K`

## Build and Install

Build release binaries into `dist/`:

```bash
# Build native targets for this host OS.
./scripts/build-release.sh

# Build Linux x86_64 and aarch64 targets (locally on Linux, or via a remote Linux box on macOS).
./scripts/build-release.sh --linux --linux-box worker-01

# Build macOS arm64 and x86_64 targets (locally on macOS, or via a remote macOS box on Linux).
./scripts/build-release.sh --macos --macos-box macos-01

# Build all four Linux and macOS targets from Linux or macOS.
./scripts/build-release.sh --all --macos-box macos-01
./scripts/build-release.sh --all --linux-box worker-01
```

Check and install `boxq` when no job is active (use `boxq-darwin-arm64` or `boxq-darwin-x86_64` on macOS):

```bash
# Preview safety checks, backup list, and links without changes.
./dist/boxq-linux-x86_64 install --dry-run --repo . --bin ./dist/boxq-linux-x86_64

# Install boxq, command symlinks, and hook wrappers.
./dist/boxq-linux-x86_64 install --repo . --bin ./dist/boxq-linux-x86_64

# Restore a previous backup folder if necessary.
./dist/boxq-linux-x86_64 install --restore ~/.local/share/box-locks/backup-<timestamp>
```

## Tests

Run the Rust unit and integration tests and linter:

```bash
cargo test
cargo clippy --all-targets -- -D warnings
```

Run the hook guard suite and the `hostpulse` watcher plugin tests:

```bash
cargo build --release
BOX_TEST_BIN="$PWD/target/release/boxq" bash tests/test_hook.sh
node --test tests/test_hostpulse_watcher.mjs
```

## Documentation

- `docs/queue-design.md`: Full queue architecture, scheduler math, worked examples, and JSON schema.
- `docs/queue-impl.md`: Implementation decisions, clock rules, agent identity, drain mode, and local host cgroup caps.
- `plugins/hostpulse/README.md`: Setup and schema for the [hostpulse](https://github.com/ToxicBakery/hostpulse) dashboard plugin.

## License

This project uses the Apache License, Version 2.0. See `LICENSE`.
