# Box queue: design

Status: design, not built. Date: 2026-12-14. Scope: the box lock tools on `workstation`
(`box-run`, `box-cp`, `box-status`, `box-mode`, the library `~/.local/lib/box-lock.sh`,
and the hook `~/.claude/hooks/box-guard.sh`).

This document gives a real queue for the extra compute boxes (`worker-01`, the macOS box
`macos-01`, and a second worker box that comes soon). The queue shares the boxes fairly among
several agents. Each request tells its kind of work and its run time, so that each agent
can see when its turn comes.

## 0. Summary

- One queue for all boxes. The queue state is one JSON file on `workstation`, under one `flock`.
  There is no daemon. Each waiter does the scheduler pass itself.
- The slot `flock` files stay. They are the true record of the running jobs, because the
  kernel releases a lock when its process dies.
- Each request must give a run-time estimate (`--est 30m`). The scheduler uses the estimates
  to make a start time (ETA) for each request.
- Scheduling rule: conservative backfill. The queue order is round-robin among agents and
  FIFO for each agent. Each request gets a reservation in that order. A later request can
  start earlier only if it ends, at its hard limit, before each earlier reservation. A request
  with an ETA within 15 min is frozen: it keeps its place and its box.
- A request can name one box (`worker-01`), a class (`@worker`), a list (`--any a,b`), or a tag
  (`--tag gpu`). The scheduler puts it on the box that can start it first.
- Owner modes stay: `shared`, `exclusive-only`, `drain`, `hold`, `off`. The `drain` mode lets
  active jobs finish and refuses new queue jobs. Other mode changes do not remove a queued
  request: it stays until the mode lets it start, until `--wait` ends, or until a cancel.
- A new box needs only a config file. The hook, `box-cp`, and the name resolver read the
  box names from the config files.
- The core moves from Bash to Python 3 (stdlib only, Python 3.14 is on `workstation`). The command
  names stay the same. A new command `box-queue` shows and changes the queue.

## 1. The current system and its problems

### 1.1 How it works now

- `box-run` takes one slot (`flock` on `slotN.lock`) for a shared job, or all slots for an
  exclusive job. It writes `slotN.info` (pid, kind, label, start, cwd, cmd).
- An exclusive request writes its pid to `pending-exclusive`. While this file names a live
  pid, a new shared job does not start. A second exclusive request waits until the file is
  free (poll each 15 s), then takes it.
- `check_mode` runs at each poll. If the mode is `off` or `hold`, `box-run` stops at once
  with exit code 75.
- `--light` takes no slot. `box-cp` takes no slot. Both are refused during an exclusive job.
- The box names are fixed in `box_resolve` and in the hook regular expression.

### 1.2 Problems (seen on 2026-12-14)

| No. | Problem | Cause in the code | Fix in this design |
|-----|---------|-------------------|--------------------|
| P1 | An exclusive request waited with no position and no ETA. | There is no queue, only one `pending-exclusive` marker, and no run-time data. | Queue with positions; required estimates; ETA in `box-status`, `box-queue`, and `box-run` output (sections 3, 4, 5). |
| P2 | `hold` and then `off` stopped a waiting request at once. | `check_mode` calls `box_die` in the wait loop. | A mode change does not remove a request (section 6). |
| P3 | `box-status` shows only "pending exclusive request: pid N". | Only one marker exists. | `box-status` shows the full queue: order, kind, estimate, probable box, ETA (section 5.1). |
| P4 | No fairness rule. A shared stream can starve an exclusive job, or the reverse. | The marker blocks all shared jobs, and a second exclusive request must poll for the marker. | Round-robin order plus conservative backfill (section 3). |
| P5 | Other agents cannot plan around a 30-minute thermal benchmark. | No estimates. | The benchmark gives `--est 30m`. The queue shows its reservation (section 3, example E1). |
| P6 | A new box needs code changes. | Box names are fixed in `box_resolve` and in the hook. | Names, classes, and tags come from config files (section 2.3). |
| P7 | The hook blocks `ssh -G worker-01` (a local config query). | The hook matches any `ssh` with a box name. | Low priority; see open question Q11. |
| P8 | A remote job continues after its `box-run` dies, but the slot is free. | ssh has no terminal, so the remote side gets no hangup signal. | A remote wrapper stops the job at the end of its stdin (section 4.3). |

## 2. Queue model

### 2.1 Where the state lives: files and flock, not a daemon

Decision: keep the state in files under `~/.local/state/box-locks/`, with `flock`. Do not
add a daemon.

Reasons:

1. All callers are on one host (`workstation`). A local file lock is enough.
2. A daemon is one more service that can stop. If it stops, no agent can use a box. With
   files, each `box-run` process does the work itself.
3. The slot `flock` files already give crash-safe ownership of a running job. The kernel
   releases the lock when the process dies. A daemon must rebuild this.
4. The load is small: a few agents, passes each 5 to 10 s. One JSON file of a few kB is
   fast to read and write.
5. Agents already run `box-run` as a background task that stays alive for the full job.
   This process is the natural owner of the request.

The cost: each waiter repeats the same scheduler calculation. The calculation is pure and
small (tens of requests, a few boxes), so the cost is less than 10 ms for each pass.

### 2.2 Files

```
~/.config/box-locks/
    queue.conf            global queue settings (limits, grace, defaults)
    <box>.conf            one file for each box (section 2.3)
    docs/queue-design.md  this document

~/.local/state/box-locks/
    queue.lock            the global queue lock (flock); empty file
    queue.json            the queue state (section 2.4)
    queue.json.bak        the last good copy of queue.json
    history.jsonl         one line for each finished job (estimate, real run time)
    <box>/slotN.lock      slot locks (as now)
    <box>/slotN.info      job info (as now, plus id=, est_s=, agent=)
    <box>/light.lock.K    light-job locks, K = 1 .. light_max
```

`pending-exclusive` goes away. The queue replaces it.

### 2.3 Box config

A box is one file `~/.config/box-locks/<name>.conf`. The file name is the box name. A new
box needs only this file. The code has no list of box names.

```
# worker-02 (Linux worker, 192.0.2.12).
ssh=worker-02                     # ssh alias or address (required)
hosts=worker-02 192.0.2.12      # all names and addresses of the box (hook, box-cp, resolver)
class=worker                      # hardware class; requests can ask for "@worker"
tags=cpu                   # free tags; requests can ask for "--tag cpu"
slots=2                         # shared slots; an exclusive job takes all of them
mode=shared                     # shared | exclusive-only | drain | hold | off
mode_until=                     # optional ISO time: the owner expects this mode to end then
mode_note=                      # optional text for box-status, for example "BIOS work"
os=linux                        # linux | darwin (selects the copy tool default and the shell path)
arch=x86_64                     # optional: x86_64 | arm64 (aliases amd64, aarch64)
threads=32                      # total CPU threads; used by --need and slot shares
mem_gb=64                       # optional: total memory in GB
slot_threads=                   # optional override for threads per slot (default: threads / slots)
slot_mem_gb=                    # optional override for memory per slot in GB (default: mem_gb / slots)
gpus=                           # optional: GPU list TYPE[:MEM],... or "none" (absent = not known)
perf_epoch=2026-12-13b          # changes when BIOS, governor, or case changes timing
light_max=3                     # concurrent light jobs
max_est_shared=12h              # longest estimate for a shared job on this box
max_est_exclusive=3h            # longest estimate for an exclusive job on this box
transport=ssh                   # ssh | local (local = test fake box, runs bash -c on workstation)
```

Rules:

- `ssh`, `slots`, and `mode` keep their current meaning. An old config with only these three
  keys still works. The other keys have defaults: `hosts` = the `ssh` value and the file name;
  `class` = the file name; `tags` empty; `os=linux`; `light_max=3`.
- `class` is one word. Two worker boxes have `class=worker`. The Mac has `class=macos`.
- `tags` tell per-box facts that some work needs. Examples: `gpu` (the box with the
  printed case, for the thermal benchmark), `cpu`, `bench-data`.
- `arch` accepts `x86_64` or `arm64` (`amd64` and `aarch64` normalize to them). `mem_gb` is
  the total box memory in GB. `slot_threads` and `slot_mem_gb` override the default share
  (`threads / slots` and `mem_gb / slots`). `box-config check` rejects a slot share times
  `slots` above the box total. `gpus` lists `TYPE[:MEM]` items (`amd`, `nvidia`, `intel`,
  `apple`) in index order from 0, or `none` for no GPU. An absent `gpus` key means the GPU
  state is not known.
- `perf_epoch` is a short text. `box-run` writes it in its start line, so that a timed result
  records the box and its setup. Change it when the BIOS profile, the power limit, the
  governor, or the case changes. Bench compares timings only within one box and one epoch.
- A name in `hosts` must be unique across all box files. `box-config check` (task T23) reports
  a duplicate or a missing name.
- The old alias `worker` (now mapped to `worker-01` in `box_resolve`) becomes ambiguous when a class
  `worker` exists. Decision: a bare name must be a box name or a name in `hosts`. A class always
  has the `@` prefix. `box-run worker ...` then fails with this message:
  `box: 'worker' is not a box; use @worker for any box of class worker, or worker-01`.

`queue.conf` (global, all keys optional):

```
grace_factor=0.25        # hard limit = est + max(est * grace_factor, grace_min)
grace_min=10m
freeze_window=15m        # a request with an ETA this near keeps its place
overrun_step=0.10        # an overrun job is assumed to need max(overrun_step * est, 2m) more
require_est=warn         # warn (transition) | error
default_est_shared=60m   # used only while require_est=warn
default_est_exclusive=60m
max_slots_per_agent=2    # running shared slots of one agent, all boxes together
max_queued_per_agent=4   # queued (not running) requests of one agent
max_exclusive_per_agent=1  # queued or running exclusive requests of one agent
heartbeat_timeout=60s    # a waiter with an older heartbeat is removed
light_timeout=60s
light_rate=20/10m        # light jobs for each agent
copy_timeout=30m
copy_max=2
pin_hint=on              # on | off: hint when another box can start a pinned shared request earlier
pin_hint_min=5m          # minimum time the other box must be earlier for the pin hint
est_hint_low=0.5         # real/est ratio below which box-run prints a low-estimate hint (0 = off)
```

### 2.4 queue.json

```json
{
  "version": 1,
  "next_seq": 143,
  "reset_epoch": 0,
  "requests": [
    {
      "id": "q142",
      "seq": 142,
      "agent": "bench-7c1e",
      "label": "suite3",
      "kind": "exclusive",
      "slots": 2,
      "est_s": 5100,
      "hard_s": 6375,
      "target": {"boxes": null, "class": "worker", "tags": []},
      "prefer": "worker-01",
      "allow_io": false,
      "pid": 1021985,
      "pid_start": 88123456,
      "cwd": "/home/alice/projects/bench",
      "cmd": "timeout 85m bash ~/bench/suite3/run.sh",
      "submitted": "2026-12-14T09:10:02-08:00",
      "wait_until": "2026-12-14T12:10:02-08:00",
      "heartbeat": "2026-12-14T09:31:40-08:00",
      "priority": 0,
      "round": 1,
      "frozen": false,
      "sub": 0,
      "reserved_box": null,
      "state": "waiting",
      "box": null,
      "started": null
    }
  ],
  "tombstones": [
    {"id": "q139", "reason": "cancelled by owner", "at": "2026-12-14T09:20:00-08:00"}
  ]
}
```

Fields:

- `seq`: increases by 1 for each new request. It never goes back. `id` is `q<seq>`.
- `agent`: the fairness key (section 3.4).
- `kind`: `shared` or `exclusive`. Light jobs and copies are not in the queue (section 7).
- `slots`: 1 for shared; the slot count of the box for exclusive (set at placement).
- `target`: `boxes` (a list of box names, or null), `class` (a class name, or null), `tags`
  (a list, maybe empty), and an optional `need` object. `need` holds only the active keys
  among `os`, `arch`, `mem_mb`, `threads`, `gpu`, and `vram_mb`, and is absent when empty.
  A box is a candidate when it matches `boxes`, `class`, and `tags` and satisfies `need`.
  A target with one box in `boxes` and no `class` is a pinned request.
- `sub`: a sub-order among requests with equal `priority` (for `box-queue move`).
- `reserved_box`: set when the request becomes frozen (section 3.2). Null before.
- `reset_epoch`: increases by 1 each time the cleanup must start an empty queue (section 2.6).
- `prefer`: a soft preference. The scheduler uses it only to break a tie.
- `pid`, `pid_start`: the `box-run` process and its start time (field 22 of
  `/proc/<pid>/stat`). The pair detects pid reuse.
- `priority`: 0 by default. The owner can set it (section 6.3).
- `state`: `waiting` or `running`. A finished request leaves the file and goes to
  `history.jsonl`.
- `box`: null while it waits; the box name when it runs.
- `tombstones`: the ids of requests that the owner cancelled or that the queue removed, kept
  for 1 hour. A waiter that finds its id here stops with the reason (section 2.6).

The plan (probable box and ETA) is not stored. Each reader calculates it from the file and the
slot locks. Thus the plan is never out of date.

### 2.5 Atomicity

- Each change to `queue.json` occurs under `flock -x queue.lock`. Hold the lock only for a
  read-change-write. Do not run ssh or wait while you hold it.
- Write a copy of the old file to `queue.json.bak.tmp`, `fsync` it, and `rename` it onto
  `queue.json.bak`. Then write the new state to `queue.json.tmp`, `fsync` it, and `rename` it
  onto `queue.json`. A crash leaves complete files only.
- `box-mode` also changes `<box>.conf` with a temporary file, `fsync`, and `rename`, under the
  exclusive `queue.lock`.
- A slot probe (`slot_busy`) occurs only while the caller holds `queue.lock` (shared or
  exclusive). A start holds `queue.lock` exclusive, so a probe and a start never overlap. The
  probe uses `LOCK_SH | LOCK_NB` and releases it at once.
- Readers that only show data (`box-status`, `box-queue`) take `flock -s` (shared).
- Lock order: `queue.lock` first, then slot locks. With `queue.lock` held, use only
  `flock -n` (no wait) on a slot lock. This order prevents a deadlock.
- A slot lock is held by the `box-run` process from start to end of the job, as now. The
  queue entry only describes the job. The slot lock is the proof that the job is alive.
- The start is one locked step. Under the exclusive `queue.lock`, the waiter runs the plan,
  finds `t = now` for its own request, takes the slot locks with `flock -n`, writes
  `slotN.info`, sets `state=running` and `box`, saves `queue.json`, and only then releases
  `queue.lock`. Thus two waiters cannot both take the same slot: the second one runs its plan
  after the first one is `running`. If a `flock -n` fails (a foreign process holds the slot),
  the waiter releases the slots that it took, stays `waiting`, and tries again on the next pass.
- The end is also one locked step. Under the exclusive `queue.lock`, `box-run` removes its
  request, writes the history line, removes `slotN.info`, and closes the slot locks. Thus no
  pass sees a half-finished job as "lost" or as a foreign job.
- A signal to a `box-run` process (cancel, `--stop-running`) is sent only after a check of the
  pair `pid` and `pid_start`. Thus a reused pid never gets the signal.
### 2.6 Crash recovery

Each scheduler pass starts with a cleanup step (under the exclusive lock):

1. A `waiting` request is removed (tombstone "waiter died") when its pid is dead, when the pid
   is a zombie (state `Z`), or when the pid now has a different `pid_start`. Read the fields of
   `/proc/<pid>/stat` after the last `)` character, because the command name can hold spaces.
2. A `waiting` request is removed (tombstone "no heartbeat") when its heartbeat is older than
   `heartbeat_timeout` (60 s) and the process is stopped (state `T` or `t`), or when the
   heartbeat is older than 10 min in any state. A waiter writes its heartbeat on each pass
   (each 5 s). A live waiter that waits for `queue.lock`, or a clock jump, does not lose its
   place.
3. A `running` request is removed when none of its slot locks is held (the job process died).
   The cleanup writes a history line with `"end": "lost"`.
4. A slot lock that is held, but no `running` request names it, is a foreign job (for example
   an old `box-run` from before the upgrade). The scheduler reads `slotN.info` for the kind,
   label, and start. If `slotN.info` has `est_s=`, it uses it. If not, the end is unknown; the
   scheduler assumes `default_est_shared` from the start time and marks the ETA "approximate".
5. If `queue.json` does not parse, the pass uses `queue.json.bak`. If that also fails, it starts
   an empty queue, sets `next_seq` above the largest `seq` in `history.jsonl` and in all
   `slotN.info` files, increases `reset_epoch`, and logs the event to
   `~/.local/state/box-locks/errors.log`. It rebuilds the `running` entries from the
   `slotN.info` files, which hold all job keys (`id`, `seq`, `agent`, `kind`, `est_s`, `hard_s`,
   `allow_io`, `start`).
6. Self-repair: each waiter copies its own request from `queue.json` on each pass (so it keeps
   the owner changes). If its id is missing and `reset_epoch` increased since its last pass,
   the waiter puts its last copy back with its old `seq`. If its id is missing and
   `reset_epoch` did not change, the request was removed; the waiter reads the tombstone (or
   stops with exit code 75 if there is none). Running jobs are safe in all cases, because the
   slot locks protect them.

A stopped waiter (SIGSTOP, or a suspended session) loses its place after 60 s. When it
continues, it finds the tombstone "no heartbeat" and stops with exit code 75 and a clear
message. It does not put itself back silently, because its place is gone.

## 3. Request kinds and the scheduling rule

### 3.1 Kinds

| Kind | Option | Slots | In the queue | Estimate | Use |
|------|--------|-------|--------------|----------|-----|
| shared | (default) | 1 | yes | required | normal jobs: builds, untimed simulations |
| exclusive | `--exclusive` | all of the box | yes | required | timed rows, the thermal benchmark |
| light | `--light` | 0 | no | fixed, 60 s hard limit | ls, ps, tail, df, md5sum |
| copy | `box-cp` | 0 | no | fixed, 30 min hard limit | rsync or scp of files |

Decision on `--light`: keep it, with limits (section 7). A short check must not wait 2 hours
behind an exclusive job of a different box, so it does not enter the queue.

### 3.2 The rule

Two parts:

1. **Order.** Sort all `waiting` requests by this key:
   `(-priority, sub, frozen, round, seq)`.
   `round` is set one time, at submit: the number of `waiting` and `running` requests of the
   same agent at that time (0 when the agent has none). It is stored in `queue.json` and does
   not change. Thus the order is round-robin among agents and FIFO for each agent, and an agent
   with jobs that run gets a lower place than an agent with none. The owner `priority` comes
   first. `frozen` is 0 for a request whose ETA was within `freeze_window` (default 15 min) on
   an earlier pass, and 1 for all others. A frozen request keeps its place: a new request of a
   different agent with a smaller `round` cannot pass it. The `frozen` mark is stored and stays.
2. **Conservative backfill.** Walk the sorted list. For each request, find each box that the
   target allows and the mode accepts. On each box, find the earliest time `t` at which the
   needed slots are free for the full hard length (`hard`, not `est`), after the jobs that
   run and the reservations already made. Take the box with the smallest `t`. Make a
   reservation on that box from `t` to `t + est`. A request with `t = now` starts now.

Because each earlier request has a reservation before a later request is placed, a later
request can never delay an earlier one, if the earlier jobs end by their estimates. A job that
starts in a gap must end by its hard limit before the next reservation, so even a backfill job
that runs to its hard limit does not delay an earlier request. A short job can fill a gap
before an exclusive reservation. A long job cannot.

Sticky box. When a request becomes frozen (ETA within `freeze_window`), the pass stores its box
in `reserved_box`. After that, the scheduler places the request only on `reserved_box`, unless
a different candidate box can start it now. Without this rule, a class request could move
between boxes each time a job runs late, while shared jobs fill the box that it left.

Tie-break for the box, in this order: the `prefer` box of the request; the box with fewer
reservations made earlier in this pass; the box name in alphabetical order.

### 3.3 Why this rule

- An exclusive request cannot starve: it gets a reservation at the earliest time when all
  slots of the box are free. A shared job can start before it only if the shared job ends
  before the reservation.
- A shared request cannot starve: an exclusive request does not jump the queue. It only
  stops jobs that would end after its reservation. `max_est_exclusive` (3 h) limits the time
  that one exclusive job can block a box.
- No aging is necessary. A later request passes an earlier one only when its `round` is
  smaller. Each agent has at most `max_queued_per_agent` waiting requests, so the number of
  passes is limited. When an ETA comes within `freeze_window`, no new request can pass it.
- Round-robin order stops one agent with many requests from blocking the others.
- ETA stability. The ETA of a waiting request moves later only for these causes: a job in front
  of it runs past its estimate (limited by the hard limit); the owner changes the priority or
  the mode; or a new request with a smaller `round` arrives before the request is frozen.
  `box-run` prints the cause with each ETA change, for example
  `ETA 11:40 -> 11:55 (q163 of agent D has round 0)`.

### 3.4 Agents and per-agent limits

The agent name comes from, in this order: `--agent NAME`; the environment variable
`BOX_AGENT`; the first 8 characters of `CLAUDE_CODE_SESSION_ID` (Claude Code sets it); else
`user-<session id of the process>`.

Note: subagents of one Claude session share `CLAUDE_CODE_SESSION_ID`, so they count as one
agent. An orchestrator that wants a separate share for each subagent sets `BOX_AGENT`. See
open question Q3.

Limits (from `queue.conf`), checked at submit time:

- `max_queued_per_agent=4`: a fifth `waiting` request of the same agent is refused (exit 75).
- `max_exclusive_per_agent=1`: one queued or running exclusive request for each agent.
- `max_slots_per_agent=2`: the scheduler does not start a shared request that would give the
  agent more than 2 running shared slots on all boxes together. Exclusive jobs do not count
  here, because `max_exclusive_per_agent` limits them.
  The request keeps its order, and the scheduler does not give it a `now` start until the
  agent has free share. Thus one agent cannot hold both worker boxes with shared jobs.
  The owner can set `--limit-free` on a request (section 6.3).

### 3.5 Placement algorithm (pseudocode)

```
plan(now, boxes, requests):
    for each box b:
        b.timeline = intervals of running jobs:
            [start, planned_end(job)) with job.slots
        b.open_at = now           if mode in (shared, exclusive-only)
                  = mode_until    if mode in (hold, off) and mode_until > now
                  = NEVER         if mode in (hold, off) and (mode_until is empty or <= now)
    order = sort waiting requests by (-priority, sub, frozen, round, seq)
    for r in order:
        cands = filter candidates(r) by need_miss; if empty: r.plan = {box: none, eta: unknown, reason: "no box satisfies the need: ..."}; continue
        if r.kind == shared and agent_shared_slots(r.agent) >= max_slots_per_agent
                and not r.limit_free:
            r.plan = {box: none, eta: unknown, reason: "agent limit"}   # no reservation
            continue
        best = none
        for b in cands:                   # sticky box, mode, max_est filters
            if b.mode == exclusive-only and r.kind == shared: continue
            if b.open_at == NEVER: continue
            if r.est > b.max_est(r.kind): continue
            need = 1 if shared else b.slots
            t = earliest_fit(b.timeline, max(now, b.open_at), r.hard, need, b.slots)
            if r.reserved_box and b != r.reserved_box and t != now: continue
            if r.settle: t = first time >= t with [t - r.settle, t + r.hard) free of all jobs
            if best is none or (t, tiebreak(r, b)) < best: best = (t, b)
        if best is none:
            r.plan = {box: none, eta: unknown, reason: "no box accepts it now"}
            continue
        add [t, t + r.est) with need slots to best.timeline
        r.plan = {box: best.b, eta: t, eta_end: t + r.est}
        if t - now <= freeze_window: r.frozen = true; r.reserved_box = best.b   # stored

earliest_fit(timeline, t0, length, need, slots):
    for t in sorted({t0} + {end of each interval >= t0}):
        if max_used(timeline, t, t + length) + need <= slots: return t

planned_end(job):
    end = job.start + job.est
    if now < end: return end
    step = max(overrun_step * job.est, 2m)
    k = floor((now - end) / step) + 1
    return min(job.start + job.hard + stop_margin, end + k * step)
```

`planned_end` of an overrun job moves forward in whole steps (6 min for a 60 min job), not on
each pass, so the waiters do not print a new ETA each 5 s. It never moves past the hard limit
plus `stop_margin` (95 s: the 60 s remote kill delay, plus the 30 s local guard, plus one pass).

If no candidate box passes `need_miss`, the plan sets `reason` to `no box satisfies the need: ...`
with each cause and makes no reservation.

A request that the per-agent limit blocks gets no reservation, so it does not block requests
of other agents behind it (example E10). Its displayed ETA is the planned end of the first
shared job of the same agent, marked "approximate".

The latest ETA (`eta_latest`) uses a second plan with no backfill: each box serves its
requests in queue order, each running job ends at its hard limit plus `stop_margin`, and each
reserved job takes its hard length. It is a true upper limit when all jobs obey their hard
limits and the modes do not change.

### 3.6 Worked examples, one box

All times are local. `worker-01` has 2 slots. `S` = shared, `X` = exclusive.

**E1. Exclusive behind running jobs, with backfill.** At 10:00:

- Running: S1 (agent A) to 10:20 on slot 1. S2 (agent B) to 10:50 on slot 2.
- Queue order: X1 (agent C, thermal benchmark, `--est 30m`), S3 (agent A, `--est 15m`),
  S4 (agent B, `--est 60m`).

Plan:

- X1 needs 2 slots for 30 min. Both are free at 10:50. Reservation 10:50 to 11:20.
- S3 needs 1 slot for 15 min. Slot 1 is free at 10:20, and 10:20 + 15 min = 10:35 ends before
  10:50. S3 starts at 10:20 (backfill).
- S4 needs 60 min. At 10:35, 10:35 + 60 min ends after 10:50, so it hits X1. The first fit is
  11:20. Reservation 11:20 to 12:20.

```
          10:00     10:20     10:35     10:50     11:20           12:20
slot 1    |== S1 ===|== S3 ===|  idle   |======= X1 =======|== S4 ==========|
slot 2    |============ S2 ============|======= X1 =======|  free
```

S3 has a hard limit of 25 min (15 + 10), and 10:20 + 25 min = 10:45 is before 10:50, so the
backfill is safe. The idle gap on slot 1 (10:35 to 10:50) is the cost of a guaranteed start
for X1. A request that arrives at time `a` in that gap fills it if its hard length is at most
`10:50 - a`.

**E2. Two exclusive requests (problem P1).** At 10:00: S1 runs to 10:40. S2 started at 09:50 with
`--est 80m`, so it runs to 11:10 (hard limit 09:50 + 80 + 20 = 11:30).
X1 (agent C, 30 min) and then X2 (agent D, 90 min) wait.

- X1: 11:10 to 11:40, position 1.
- X2: 11:40 to 13:10, position 2.

`box-run` of agent D prints:
`box: q151 waits: position 2 on worker-01, ETA 11:40 (in 1h40m), latest 12:12; next update at 10:15`.
The latest ETA is the hard limit of S2 (11:30) plus `stop_margin` (95 s, rounded up to 2 min
here) plus the hard length of X1 (40 min). The next update is 15 min later, because
6000 s / 4 is more than the 900 s maximum of the poll rule.
Agent D knows it has 1 h 40 min. It does not need to poll (section 5).

**E3. A running job passes its estimate.** Same as E1, but S2 is not done at 10:50.
S2 started at 09:50 with `--est 60m`, so its hard limit is 09:50 + 60 + 15 = 11:05
(grace = max(0.25 x 60 min, 10 min) = 15 min).

- 10:50: S2 is late. `planned_end` = 10:50 + 6 min = 10:56. X1 moves to 10:56. S4 moves to
  11:26. `box-status` shows S2 as "over estimate by 0m".
- 10:56: S2 is still running. `planned_end` = 11:02. X1 moves to 11:02.
- 11:02: S2 is still running. `planned_end` = 11:05 + `stop_margin`. X1 moves to 11:06:35.
- 11:05: the hard limit. The remote wrapper of S2 sends SIGTERM to its process group, and
  SIGKILL 60 s later (section 4.3). X1 starts at 11:06:35 at the latest.

S3 is not affected. It started by backfill only because its hard limit (10:45) was before
the X1 reservation. Thus a backfill job never adds to the delay of X1. Only S2, which was
already running, delays X1, and its hard limit limits the delay.

**E4. Hold and off with a waiter (problem P2).** At 10:30 the owner runs
`box-mode worker-01 hold --until 11:30`. X1 waits.

- Running jobs continue. X1 stays queued. Its ETA becomes max(11:30, the end of the running
  jobs). `box-run` prints: `box: worker-01 held by the owner until 11:30 (note: ...);
  q150 stays queued, position 1, ETA 11:30`.
- At 10:45 the owner runs `box-mode worker-01 off` with no time. X1 stays queued. Its ETA is
  "unknown (box off)". `box-run` keeps the wait until its own `--wait` time ends. Then it exits
  with code 75 and the message `box: q150: the wait time (2h) ended; worker-01 is off`.
- At 11:10 the owner runs `box-mode worker-01 shared`. On the next pass X1 gets its old place
  (position 1) and starts when the slots are free.

**E5. Round-robin.** Agent A sends a1, a2, a3, a4 at 10:00. Agent B sends b1 at 10:01.
Agent C sends c1 at 10:02. The order is a1 (A round 0), b1 (B round 0), c1 (C round 0), a2,
a3, a4. With pure FIFO, b1 and c1 would wait behind four jobs of agent A.

### 3.7 Worked examples, two worker boxes and the Mac

Boxes:

| Box | class | tags | slots |
|-----|-------|------|-------|
| worker-01 | worker | gpu | 2 |
| worker-02 | worker | cpu | 2 |
| mac | mac | | 2 |

**E6. Placement across boxes.** At 10:00: on `worker-01`, S1 (agent A) runs to 10:40 on slot 1.
`worker-02` and `macos-01` are idle. Queue order:

1. T: agent C, thermal benchmark, `box-run worker-01 --exclusive --est 30m` (pinned: the
   printed case is on `worker-01`).
2. F1: agent A, `box-run @worker --exclusive --est 90m` (Bench timed rows, any worker).
3. F2: agent B, `box-run @worker --est 45m` (shared, any worker).
4. M1: agent B, `box-run macos-01 --est 20m`.

Plan:

- T: only `worker-01`. Both slots free at 10:40. Reservation 10:40 to 11:10.
- F1: on `worker-01` the first fit is 11:10. On `worker-02` it is 10:00. F1 goes to `worker-02` and
  starts now (10:00 to 11:30).
- F2: on `worker-01`, slot 2 is free from 10:00 to 10:40 (40 min). 45 min does not fit before T.
  The next fit is 11:10. On `worker-02`, the first fit is 11:30 (after F1). F2 probably starts on
  `worker-01` at 11:10.
- M1: starts now on `macos-01`.

```
          10:00          10:40     11:10          11:30     11:55
worker-01 1 |===== S1 =====|=== T ===|====== F2 ======|
worker-01 2 |    idle      |=== T ===|  free
worker-02 1 |=============== F1 ==============|
worker-02 2 |=============== F1 ==============|
mac     1 |= M1 =|
```

If F2 had `--est 30m`, it would start now on `worker-01` slot 2 (10:00 to 10:30), before T.

`box-queue` at 10:00 shows:

```
id    agent  kind       est   target    box (probable)  pos  ETA            latest
q160  C      exclusive  30m   worker-01   worker-01         1    10:40 (40m)    10:52
q162  B      shared     45m   @worker     worker-01         2    11:10 (1h10m)  11:32
```

(F1 and M1 run, so they are in the "running" part of the view.)

**E7. Probable box changes.** In E6, at 10:20 agent A stops F1 early (its rows are done).
`worker-02` is idle at 10:20. On the next pass, F2 gets 10:20 on `worker-02` and starts there.
The probable box of a waiting `@worker` request is a forecast. It is fixed only at start.

**E8. A box goes off.** At 10:00 the owner runs `box-mode worker-02 off` (for example to work on
the BIOS). A waiting `@worker` request moves to `worker-01` on the next pass. A request pinned to
`worker-02` stays queued with ETA "unknown (box off)". The Mac queue does not change.

**E9. Class mode.** The owner runs `box-mode @worker hold --until 13:00`. This sets `hold` on
`worker-01` and `worker-02` (one config change for each box). All `@worker` and pinned worker
requests stay queued with ETA 13:00 or later. Requests for `macos-01` are not affected.

**E10. Per-agent limit across boxes.** Agent A has two shared jobs on `worker-01`
(`max_slots_per_agent=2`). Agent A sends a third request `@worker`. `worker-02` is idle. The
request stays queued (reason "agent limit: 2 slots in use") until one job of agent A ends.
A request of agent B behind it can use `worker-02` now, because the per-agent block is not a
reservation.

## 4. The required time estimate

### 4.1 Syntax

```
box-run <target> [--exclusive] --est DUR [--wait DUR] [--label TEXT] [other options] -- <command>
```

- `DUR` is `N`, `Ns`, `Nm`, `Nh`, or a combination such as `1h30m`. A bare number means
  minutes in `--est` (the usual unit), and seconds in `--wait` (as now). The help text says
  this. See open question Q8.
- `--est` is the expected run time of the command on the box, not the wait.

### 4.2 Validation

At submit time, before the request enters the queue:

1. `--est` is present. If not:
   - If the command starts with `timeout [options] DUR` (for example `timeout 85m bash ...`
     or `timeout -k 60 85m bash ...`), the estimate is that `DUR`. The parser skips the
     options of `timeout` (`-k DUR`, `-s SIG`, `--preserve-status`, `--foreground`). `box-run` prints `box: --est not given; using 85m from timeout`.
     This keeps the current Bench calls working.
   - Else, with `require_est=warn`, use the default estimate and print a warning. With
     `require_est=error`, exit with code 64 and this message:
     `box: --est is required (expected run time), for example --est 30m`.
2. `est` is at least 1 min and at most `max_est_shared` or `max_est_exclusive` of each
   candidate box. If no candidate box accepts it, exit with code 64.
3. If the command has a leading `timeout DUR` with `DUR` larger than the hard limit, print a
   warning: the queue stops the job before its own timeout.
4. `--wait` cannot be smaller than 0. `--wait inf` waits with no limit.
5. The current guard stays: a command with `nohup`, `setsid`, or `disown`, or with a final `&`,
   is refused (exit code 64), because a detached remote job runs outside the slot. The remote
   wrapper (section 4.3) is generated by `box-run` and is not subject to this check.

### 4.3 When a job runs past its estimate

- Hard limit: `hard = est + max(est * grace_factor, grace_min)`. With the defaults:
  `--est 30m` gives 40 min; `--est 85m` gives 106 min 15 s; `--est 2h` gives 2 h 30 min.
- At `est`: `box-run` writes a warning to stderr. `box-status` shows "over estimate by N".
  The history records the overrun.
- Between `est` and `hard`: the scheduler moves the planned end forward in steps (section 3.5).
  The ETAs of the requests behind it move by the same time.
- At `hard`: the remote command stops. `box-run` sends a small remote wrapper (a fixed Bash
  text, `boxq/remote_wrap.sh`, that works with Bash 3.2 on macOS and Bash 5 on Linux) through
  ssh. The user command goes to the wrapper as one argument, quoted with `shlex.quote`, so a
  single quote in the command is safe. The wrapper:
  1. starts the command in its own process group (`set -m`, then `bash -c "$cmd" &`);
  2. sends SIGTERM to the process group at `hard_s`, and SIGKILL 60 s later;
  3. reads its stdin, which `box-run` keeps open and never writes; at end of file (the ssh
     session closed, `box-run` died, or the network broke), it sends SIGTERM to the process
     group, and SIGKILL 30 s later;
  4. exits with the exit code of the command, or 124 after a hard-limit stop.
  Step 3 fixes a gap of the current tools: today ssh has no terminal, so a remote job keeps
  running after its local `box-run` dies, but the slot lock is free.
- As a second guard, `box-run` sends SIGTERM to its local ssh at `hard + 90 s`. On exit code
  124, or after the guard, `box-run` exits with code 76 and the message
  `box: q142 stopped at its hard limit (est 30m, hard 40m)`.
- The remote limit starts when ssh starts, so the hard limit is counted on the box. The
  queue counts from the start in `queue.json`. The difference is less than one second.

### 4.4 Estimates feed the ETAs

- The plan uses `est` for queued requests and `planned_end` for active jobs (section 3.5).
- `history.jsonl` records `est_s`, `real_s`, `rc`, `agent`, `label`, `box`, `target`, `pinned`,
  `submitted`, and `wait_s`.
- `box-queue --history [--label L]` shows `real/est` ratios. When entries have `pinned` data,
  it adds a summary line:
  `pinned: 6 of 10 jobs (60%); median wait: pinned 12m, other 2m`.
- If the last 5 jobs of a label have a median ratio above 1.2, `box-run` prints a hint at
  submit time:
  `box: hint: jobs with label 'suite3' ran 1.4x their estimate; consider --est 2h`.
- Two low-estimate hints use `est_hint_low` (default `0.5`; `0` turns both off). At submit,
  when `--est` is above 10 min, `box-run` reads `recent_ok(label, 5)` (jobs with `rc == 0`).
  If at least 3 jobs have a median ratio below `est_hint_low`, it prints a hint with a smaller
  `--est`:
  `box: hint: jobs with label 'build' ran 0.21x their estimate (median 12m40s); consider --est 20m`.
- At job end, when a successful job (`rc == 0`, reason `done`) finishes below `est_hint_low`
  of an estimate above 10 min, `box-run` prints:
  `box: q41 ran 4m10s of its 1h estimate (0.07x); give a smaller --est for this work`.
- The scheduler does not change estimates itself. The agent stays responsible.

## 5. Waiting and polling

### 5.1 What a waiter sees

`box-run --wait DUR` blocks until the start, as now. It prints a status line to stderr:

- at submit,
- when its position, probable box, ETA, or the box mode changes,
- at the "next update" time (rule in 5.3).

Example:

```
box: q162 queued (shared, est 45m, target @worker); position 2; probable box worker-01; ETA 11:10 (in 1h10m), latest 11:32
box: q162 worker-02 is off (owner: BIOS work); still queued; position 2; probable box worker-01; ETA 11:10
box: q162 starts on worker-01 (class worker, perf_epoch 2026-12-13b) at 11:09:58; hard limit 12:06:13
```

The start line goes to stdout and stderr, so the job log records the box and the epoch.

`box-run` sets these variables in the remote command, by a prefix on the remote shell line:
`BOX_NAME`, `BOX_REQUEST_ID`, `BOX_EST_S`, `BOX_HARD_S`.

### 5.2 Commands for the queue

- `box-status [target]`: as now, plus the queue. Example:

```
worker-01: mode=shared slots=2 class=worker tags=gpu os=linux arch=x86_64 mem=64G slot=8t/32G gpus=nvidia:24g epoch=2026-12-13b
  slot 1: S1 q158 agent=A shared label='plate' since 10:00 est 40m (ends 10:40)
  slot 2: free
  queue: 1) q160 C exclusive 30m (pinned)  ETA 10:40
         2) q162 B shared 45m (@worker)       ETA 11:10
worker-02: mode=shared slots=2 class=worker tags=cpu os=linux arch=x86_64 mem=64G slot=8t/32G epoch=2026-12-13b
  slots 1-2: F1 q161 agent=A exclusive label='suite3' since 10:00 est 90m (ends 11:30)
  queue: (empty)
macos-01: mode=shared slots=2 class=macos os=darwin arch=arm64 mem=32G slot=16G
  slot 1: M1 q163 agent=B shared label='mac-build' since 10:00 est 20m (ends 10:20)
  slot 2: free
```

- `box-queue [target] [--json]`: the full queue, all boxes, in scheduler order, with probable
  box, position, ETA, latest ETA, reason (if blocked), and the running jobs.
- `box-queue --what-if [TARGET] [--any LIST] [--tag TAG]... [--need K=V]... [--exclusive | --slots N] --est DUR [--json]`:
  the ETA that a new request gets now, without a submit. When the pin hint triggers (section 8.4),
  text output adds two `what-if: hint:` lines and JSON output sets `pin_hint` to a hint object
  (else `null`).
- `box-queue cancel <id>`: an agent can cancel its own request (same agent name). Other
  requests need the owner (section 6.3). A cancel of a waiting request removes it and writes a
  tombstone. A cancel of a running job sends SIGTERM to its `box-run` process (which stops the
  remote command and exits with code 77).

### 5.3 Poll interval rule

Agents should not poll in a loop. The recommended pattern: run `box-run --wait DUR` as a
background task and wait for the task notification. The start line and the exit code tell the
result.

If an agent must poll (for example to decide between two tasks), it uses `poll_after_s` from
the JSON output. The rule:

```
if eta is unknown:   poll_after = 600
else:
    remaining = eta - now           (seconds)
    poll_after = clamp(remaining / 4, 30, 900)
    if remaining <= 120: poll_after = 30
```

Examples: ETA in 2 h -> poll in 15 min. ETA in 20 min -> poll in 5 min. ETA in 1 min -> poll in
30 s. Unknown ETA (box off) -> poll in 10 min.

`box-run` uses the same rule for its "next update" line. Inside `box-run`, the scheduler pass
itself runs each 5 s (a small file read), so a start is never late by more than 5 s.

### 5.4 JSON form

`box-queue --json` (and `box-status --json`) gives this. The top-level key `version` changes
only for a change that is not compatible.

```json
{
  "version": 1,
  "now": "2026-12-14T10:00:05-08:00",
  "boxes": [
    {
      "name": "worker-01", "class": "worker", "tags": ["gpu"],
      "os": "linux", "arch": "x86_64", "mem_gb": 64, "threads": 16,
      "slot_threads": 8, "slot_mem_gb": 32,
      "gpus": [{"index": 0, "type": "nvidia", "mem_gb": 24}],
      "mode": "shared", "mode_until": null, "mode_note": "",
      "slots": 2, "slots_free": 1, "perf_epoch": "2026-12-13b",
      "jobs_running": 1, "light_running": 0, "copies_running": 0, "drained": null,
      "running": [
        {"id": "q158", "agent": "A", "kind": "shared", "label": "plate", "slots": 1,
         "started": "2026-12-14T10:00:00-08:00", "est_s": 2400, "hard_s": 3000,
         "planned_end": "2026-12-14T10:40:00-08:00", "overrun_s": 0, "foreign": false}
      ]
    }
  ],
  "queue": [
    {"id": "q160", "position": 1, "agent": "C", "label": "thermal-printed-v1",
     "kind": "exclusive", "est_s": 1800, "hard_s": 2400,
     "target": {"boxes": ["worker-01"], "class": null, "tags": []}, "pinned": true,
     "probable_box": "worker-01", "position_on_box": 1,
     "eta": "2026-12-14T10:40:00-08:00", "eta_latest": "2026-12-14T10:51:35-08:00",
     "eta_end": "2026-12-14T11:10:00-08:00", "eta_known": true,
     "blocked_reason": null, "poll_after_s": 598,
     "submitted": "2026-12-14T09:58:00-08:00", "wait_until": "2026-12-14T12:58:00-08:00"}
  ]
}
```

`what-if` gives one object of the `queue` form with `"id": null` and `"pin_hint"` (a hint
object with `box`, `eta`, `any`, and `local_folder`, or `null`).

In each box object, `arch`, `mem_gb`, `threads`, `slot_threads`, `slot_mem_gb`, and `gpus` are
`null` when not configured (`gpus` is `[]` for `gpus=none`).

`jobs_running` and `copies_running` give the active job and copy counts; `drained` is `true`
when a drain box is idle, `false` when busy, else `null`.

## 6. Owner controls

### 6.1 Modes and the queue

| Mode | New shared start | New exclusive start | Light, copy | Queued requests | Running jobs |
|------|------------------|---------------------|-------------|-----------------|--------------|
| shared | yes | yes | yes (not during an exclusive job) | normal | continue |
| exclusive-only | no; stays queued | yes | yes (not during an exclusive job) | shared requests wait or go to another box | continue |
| drain | refused at once (exit 77) | refused at once (exit 77) | yes | requests whose candidate boxes all drain leave the queue (exit 77); others skip the box | continue to their end |
| hold | no; stays queued | no; stays queued | no | stay; ETA = `mode_until` or unknown | continue |
| off | no; stays queued | no; stays queued | no | stay; ETA = `mode_until` or unknown | continue |

- Only `drain` removes queued requests whose candidate boxes all drain; the other modes remove
  none. Otherwise, only a start, the end of `--wait`, a cancel, or crash cleanup removes a
  request.
- `drain` prepares a box for maintenance without loss of active work. `box-run` refuses a new
  queue job at once with exit code 77 when each candidate box drains, and prints
  `box: <box> is draining for maintenance (<note>); it takes no new jobs; use a different box`.
  Light jobs and copies stay permitted so agents can pull results and clean up. `box-status`
  shows the count of active jobs, light jobs, and copies, or `drained (idle)` when all counts
  are 0.
- `hold` and `off` have the same effect on the queue. The difference is the meaning for people
  and agents: `hold` = the owner uses the box; `off` = the box is down or paused. `box-status`
  shows the mode and `mode_note`.
- `--wait 0` (the default) keeps its current meaning: start now or exit with code 75. Thus a
  call with no `--wait` in `hold` mode still fails at once, with the message
  `box: worker-01 is held by the owner; use --wait DUR to stay in the queue`.
- A mode change does not stop a running job, as now. To stop running jobs, the owner uses
  `box-queue cancel` or `box-mode ... --stop-running` (section 6.2).

### 6.1.1 Maintenance procedure

1. Run `BOX_LEAD_ADMIN=1 box-mode BOX drain --note TEXT` to refuse new jobs and let active jobs finish.
2. Wait until `box-status BOX` shows `drained (idle)` (or `box-status --json` gives `"drained": true`).
3. Run `BOX_LEAD_ADMIN=1 box-mode BOX off --note TEXT` to stop light jobs and copies too.
4. Do the maintenance on the box.
5. Run `BOX_LEAD_ADMIN=1 box-mode BOX shared` to open the box again.

### 6.2 box-mode syntax

```
box-mode <box|@class> shared|exclusive-only|drain|off|hold|release [--until TIME] [--note TEXT]
                                                                    [--slots N] [--cancel-queue] [--stop-running]
```

- In `drain` mode, `--until` is only information for people; the scheduler does not open the box
  at that time.
- `--until TIME` (for example `13:00`, `+45m`, or an ISO time) sets `mode_until`. The scheduler
  uses it for ETAs. At that time the mode does not change itself; `box-status` shows "owner
  time passed" and the ETAs fall back to "unknown". See open question Q5.
- `--note TEXT` sets `mode_note`.
- `--cancel-queue` cancels all waiting requests pinned to this box (requests with other
  candidate boxes stay). Each waiter exits with code 77 and the note.
- `--stop-running` sends SIGTERM to each running `box-run` of the box (exit code 77).
- `@class` applies the change to each box of the class.

### 6.3 Queue changes by the owner

```
box-queue cancel <id> [--reason TEXT]      any request (owner); own requests (agent)
box-queue bump <id> [--priority N]         default N=10: the request goes first
box-queue move <id> --before <id2>         set priority so that <id> comes before <id2>
box-queue retarget <id> --box <name>|@class   change the target of a waiting request
box-queue set <id> --limit-free            no per-agent limit for this request
box-queue set <id> --est DUR               waiting request: owner or the same agent, within max_est;
                                           running job: owner only (it also moves the hard limit)
```

`bump` changes `priority`. `move <id> --before <id2>` gives `<id>` the `priority` of `<id2>`
and a `sub` value one less than the `sub` of `<id2>`. Neither changes `seq`. Thus round-robin
and FIFO stay valid for all other requests.

For a running job, `set --est` changes only the plan (the ETAs of the requests behind it).
The remote hard limit stays as it was at the start, because the remote wrapper cannot read
the state on `workstation`. To give a running job more time, the owner cancels it and starts it
again, or the agent gives a larger `--est` at submit.

`--agent NAME` with a name that is different from the default name (section 3.4) needs
`BOX_LEAD_ADMIN=1`. Thus an agent cannot avoid the per-agent limits with a new name.

The hook stops agents from the owner commands unless the command has the prefix
`BOX_LEAD_ADMIN=1` (the same rule as `box-admin` now). Owner commands: `box-mode`;
`box-queue cancel` of a request of a different agent; `bump`; `move`; `retarget`; and
`set --limit-free`. The tool itself also checks: an agent with a different agent name cannot
cancel a request unless `BOX_LEAD_ADMIN=1` is set. See open question Q4.

## 7. Light jobs and copies

Decision: light jobs and copies do not enter the queue. They have hard limits, so that they
cannot become a hidden queue bypass.

Light jobs (`box-run <box> --light -- <cmd>`):

1. A light job names one box (not a class).
2. The remote wrapper (section 4.3) stops the command at `light_timeout` (60 s). At 60 s the command stops,
   and `box-run` exits with code 76.
3. At most `light_max` (3) light jobs run on one box at the same time (`light.lock.K`,
   `flock -n`). If all are busy, `--light` waits up to 10 s, then exits with code 75.
4. Each agent can start `light_rate` (20 in 10 min) light jobs. The count is in
   `~/.local/state/box-locks/light-rate.json`, changed only under `flock` on
   `light-rate.lock`.
5. Light is refused in `hold` and `off`. It is refused while an exclusive job runs on the box,
   unless that job has `--allow-io` (section 7.1).
6. `--light` refuses `--est` and `--exclusive`.
7. No command allowlist. The 60 s limit is the guard. See open question Q6.

Copies (`box-cp <box> -- rsync|scp <args>`):

1. `box-cp` checks the copy arguments. Each remote path must name the given box (a name of its
   `hosts=` list). A remote path on a different box is refused.
2. A local timeout of `copy_timeout` (30 min) stops the copy. Exit code 76.
3. At most `copy_max` (2) copies run to one box at the same time (`copy.lock.K`, `flock -n`).
4. Copies are refused in `hold` and `off`, and during an exclusive job without `--allow-io`.
   A copy is also refused when an exclusive reservation without `--allow-io` on that box
   starts within `copy_timeout`. The message gives the ETA of that job and tells the agent to
   put the copy into the job (section 7.2) or to copy after the job.
5. A large copy should go into the job itself (section 7.2), so that its time counts in a slot.
6. Host names in the copy arguments can have a `user@` prefix. `box-cp` removes it before the
   check.

Start rule of an exclusive job without `--allow-io`: under the exclusive `queue.lock`, the
start also takes all `light.lock.K` and `copy.lock.K` locks of the box with `flock -n`. If one
is busy, the start waits for the next pass (at most 60 s for a light job, and a copy cannot
start within `copy_timeout` of the reservation, so this wait is short). The exclusive job holds
these locks to its end, so no light job or copy can start on the box.

### 7.1 `--allow-io` on an exclusive request

An exclusive request can say `--allow-io`. Then light jobs and copies can run on that box while
the exclusive job runs. Bench timed rows do not need a quiet disk for status checks, so they
can use it. The thermal benchmark must not use it.

### 7.2 Copies inside a job, for class targets

A class request does not know its box until it starts. Thus a copy before the job cannot use
`box-cp`. `box-run` gets two new options:

```
--push LOCAL:REMOTE    rsync -a LOCAL <ssh of the box>:REMOTE after the start, before the command
--pull REMOTE:LOCAL    rsync -a <ssh of the box>:REMOTE LOCAL after the command (also after a failure)
```

Both run inside the slot reservation, so their time counts in `--est`. With
`transport=local` (the test fake box), they copy with a local `rsync`. Each option can occur
more than one time. On `macos-01`, `box-run` uses `scp -r` if `rsync` is not there (config key
`copy_tool=rsync|scp`).

Rule for data that is on one box: pin the request to that box (`box-run worker-01 ...`), or tag
the box (`tags=bench-data`) and use `--tag bench-data`.

## 8. Several boxes

### 8.1 Targets

| Form | Meaning | Pinned |
|------|---------|--------|
| `box-run worker-01 ...` | this box only | yes |
| `box-run @worker ...` | any box with `class=worker` | no |
| `box-run --any worker-01,worker-02 ...` | any box of the list | no |
| `box-run --tag gpu ...` | any box with this tag | no (pinned in effect if one box has the tag) |
| `box-run --need K=V[,K=V] ...` | any box that satisfies the facts | no |
| `--prefer worker-01` | soft preference, tie-break only | no |

The first argument stays the target, for compatibility: `box-run <box|@class> [options]`.
`--any`, `--tag`, and `--need` can stand alone without a positional target.
A target can combine `--need` with a box, a class, `--any`, or `--tag`, and `--need` can repeat.
All forms map to the `target` structure of section 2.4 (`boxes`, `class`, `tags`, `need`).

### 8.2 Per-box differences that the scheduler uses

- `slots`: the capacity. An exclusive job takes all slots of the box where it starts.
- `class` and `tags`: which requests a box accepts.
- `mode`, `mode_until`: per box. `@class` in `box-mode` is only a loop over the boxes.
- `max_est_shared`, `max_est_exclusive`, `light_max`: per box.
- `os`: the default copy tool, the remote shell path, and `--need os=`.
- `arch`, `threads`, `mem_gb`, `slot_threads`, and `slot_mem_gb`: facts that the need filter uses.
  A shared job compares with the slot share times `--slots`, up to the box total.
  An exclusive job compares with the full box.
  A box with no data for a named key does not match.
- `gpus`: GPU list (`TYPE[:MEM]`, or `none`) that `--need gpu=` and `--need vram=` use.
  Both `gpu` and `vram` match on the same GPU, and `vram` compares with the full memory of that GPU.
  `--need gpu=` selects a box, but it does not reserve the GPU; two shared jobs can use one GPU
  at the same time. Use `--exclusive` for sole box access to the GPU.

Per-box facts that the scheduler does not use, but shows to agents: `perf_epoch`,
the BIOS profile (in `mode_note` or in a `notes=` key), and the case (as a tag). Bench
rule: a timed comparison must use one box and one `perf_epoch`. Pin timed rows that you
compare with earlier rows. The start line records both values.

Thermal state: an exclusive job that heats the box (the thermal benchmark) can leave the box
hot for the next timed job. A request option `--settle DUR` asks for an idle box for `DUR`
before the start. The scheduler adds `DUR` of empty time before the reservation. The thermal
benchmark has its own idle phase (`--idle 300`), so it does not need it. See open question Q7.

### 8.3 Add a new box

1. Copy `worker-01.conf` to `worker-02.conf`. Change `ssh`, `hosts`, `tags`, and `perf_epoch`.
2. Add the ssh alias to `~/.ssh/config` (with `IdentitiesOnly yes`).
3. Run `box-config check`. It reads all box files, finds duplicate names, makes sure that each
   `ssh` value is in `hosts`, and runs `ssh -o BatchMode=yes <ssh> true` (the owner runs it
   with `BOX_LEAD_ADMIN=1`; see section 9.2).
4. Run `box-status`. The new box shows. The hook blocks a direct ssh to it at once, because
   the hook reads the same files.

No code change is necessary. The `mode` of a new box should start as `off` until the owner
releases it.

### 8.4 The pin hint

When `pin_hint=on`, `box-run` (at submit) and `box-queue --what-if` check each pinned shared
request that cannot start now on its pinned box.
The check looks for other boxes that match all `target.tags`.
If `target.need` is not empty, a candidate box must pass `need_miss`.
Otherwise, the pinned box must declare `arch`, and a candidate box must have the same `os`
and `arch`.

The check runs a second pure plan over the pinned box and those compatible boxes.
If another box wins at least `pin_hint_min` (default `5m`) earlier, or the pinned ETA is
unknown, the tool prints two hint lines.
When the pinned box uses the local work folder (`preserve_cwd=true` or `transport=local`),
the other box does not have that folder.
In that case, the second line suggests `--any` with `--push LOCAL:REMOTE` and `--pull REMOTE:LOCAL`.
Otherwise, the second line suggests `--any`.
The hint never moves a request, never copies files, and never changes stored state.

### 8.5 GPU reservation (later change)

GPU reservation is not built. Today, `--need gpu=` and `--need vram=` only filter candidate
boxes, and two shared jobs can use one GPU at the same time.

The future design builds on the `gpus` list in `<box>.conf`:

- Each GPU keeps its zero-based number from the order of the `gpus` list.
- Each box state folder holds one lock file for each GPU (`<box>/gpuN.lock`), in the same
  crash-safe `flock` model as `slotN.lock`.
- The scheduler plans over both slots and GPUs, so a job with a GPU need reserves specific
  GPU numbers for its run.
- At job start, `box-run` exports environment variables (such as `CUDA_VISIBLE_DEVICES` or
  `ROCR_VISIBLE_DEVICES`) for the selected GPU numbers.

## 9. Compatibility

### 9.1 Current calls

| Current call | New behavior |
|--------------|--------------|
| `box-run worker-01 -- cmd` | Works. Shared, `--wait 0`. Needs `--est` (warning in the transition, error after). |
| `box-run worker-01 --exclusive --wait 3h --label quiet -- 'timeout 115m bash ...'` | Works with no change. The estimate comes from `timeout 115m`. Hard limit 115 + 28.75 min. The request queues for up to 3 h, through `hold` and `off`. |
| `box-run worker ...` | Fails with a message to use `worker-01` or `@worker` (exit 64). |
| `box-run <box> --light -- ls` | Works. New 60 s limit and rate limit. |
| `box-cp worker-01 -- rsync -a worker-01:x y` | Works. New check that the path names the box; new 30 min limit. |
| `box-mode worker-01 off` | Works. Now needs `BOX_LEAD_ADMIN=1` from an agent. Queued requests stay. |
| `box-status` | Works. Shows more lines. Scripts that parse "pending exclusive request" must change (Bench does not parse it). |

Exit codes:

| Code | Meaning | Change |
|------|---------|--------|
| (remote code) | the command ran; its exit code | same |
| 64 | usage error (bad option, missing `--est`, unknown box) | new (was 75) |
| 75 | refused for now: wait time ended, box mode, limit, light busy | same |
| 76 | stopped at the hard limit (job, light job, or copy) | new |
| 77 | cancelled by the owner or the agent, or each target box drains | new |

A script that retries on 75 does not retry a usage error any more. This is the reason for 64.

The transition: `require_est=warn` for 7 days after the install. Then the owner sets
`require_est=error`. Update the Bench note `box-tools.md`, the Bench
`bench-loop.md` section 27.2 example, and the hook help text at the install.

Config update at install: the current `worker-01.conf` and `macos-01.conf` load with the defaults,
but the defaults are wrong for them. With the owner approval, the installer adds these keys:
`worker-01.conf`: `hosts=worker-01 worker 192.0.2.11`, `class=worker`, `tags=gpu`;
`macos-01.conf`: `hosts=macos-01 macos-box 192.0.2.20`, `class=macos`, `os=darwin`, `copy_tool=rsync`.
The old name `worker` stays in `hosts` of `worker-01` until the second box comes; then it is
removed, and `worker` without `@` gives the error of section 2.3.

Install safety: the installer refuses to replace the tools while an old `box-run` waits (an old
`pending-exclusive` file with a live pid). Old running jobs are safe: they hold the slot locks,
and the new code shows them as foreign jobs (section 2.6, step 4).

### 9.2 The hook

Changes to `box-guard.sh`:

1. The host pattern comes from the config files: all `hosts=` and `ssh=` values of
   `~/.config/box-locks/*.conf`, with comments (`#` to the end of the line) removed and dots
   escaped. The hook builds it on each call with one `sed` over the small files (less than
   5 ms). A new box is blocked at once.
2. `boxcall` also accepts `box-queue` and `box-config`.
3. The hook checks the owner commands before the `boxcall` rule lets a segment pass. Owner
   commands need `BOX_LEAD_ADMIN=1` (section 6.3): `box-mode`, `box-queue` with
   `cancel` (any id; the tool checks the agent), `bump`, `move`, `retarget`, `set --limit-free`,
   and `box-config check`.
4. The block message lists each box with its class, tags, and facts (`os`, `arch`, `mem`,
   `slot`, `gpus`). It shows `--est`, `@class`, `--any`, `--need`, `box-queue`, and a
   `--push` / `--pull` example with a compatible class. It also states the valid reasons to
   name one box: a timed comparison, special hardware or tags, or a very short job.
5. Tests: extend the scratchpad test file of the Bench note into a test script next to the
   tools (task T24).

### 9.3 The agy container

The `agy-docker` container mounts the `box-locks` repository, `~/.config/box-locks`, and
`~/.local/state/box-locks`, runs with `--pid=host`, installs `rsync`, and mounts box SSH
keys from `~/.agy-docker/ssh`. The `agy` `PreToolUse` hook (`hooks/box-guard-agy.sh`,
configured in `~/.gemini/config/hooks.json`) blocks direct `ssh`, `scp`, and `rsync` calls
and owner commands. `box-config check` fails if `~/.agy-docker/ssh` has a box key without
an enabled `box-guard` `PreToolUse` hook in `~/.gemini/config/hooks.json`.

## 10. Code structure

The core is a Python 3 package (stdlib only). The four current commands and two new commands
are small entry scripts in `~/.local/bin`.

Decision: Python, not Bash. Reasons: the scheduler needs interval arithmetic, sorting, and
JSON. The tests need a fake clock and fake boxes. In Bash this is slow to write and hard to
test.

Recommendation: put the tools in a git repository (for example
`~/workspace/box-locks`) with an install script that makes links in `~/.local/bin`
and `~/.local/lib`. See open question Q1.

```
boxq/
    __init__.py
    duration.py     parse_duration(text, bare_unit) -> int seconds; format_duration(s) -> str
    clock.py        Clock (real or scaled by BOX_CLOCK_SCALE), FakeClock for unit tests
    history.py      append(entry); max_seq(); ratio(label, n) -> float or None
    remote_wrap.sh  the remote wrapper (process group, hard limit, stdin end of file)
    config.py       BoxConfig, QueueConfig dataclasses; load_boxes(conf_dir) -> dict[str, BoxConfig];
                    load_queue_config(conf_dir) -> QueueConfig; resolve_target(spec, boxes) -> Target;
                    host_names(boxes) -> set[str]; set_box_keys(conf_dir, box, **keys)
    model.py        Request, RunningJob, Target, Plan, PlanEntry dataclasses; to_json / from_json
    store.py        QueueStore(state_dir): with store.locked(exclusive=True) as q: ... ;
                    load() -> QueueState; save(state) (tmp + fsync + rename + .bak)
    liveness.py     pid_start(pid) -> int|None; pid_state(pid) -> str|None; pid_alive(pid, start) -> bool;
                    slot_busy(box_dir, n) -> bool; read_slot_info(box_dir, n) -> dict
    schedule.py     plan(now, boxes, running, waiting, qconf) -> Plan   (pure; no I/O)
                    plan_latest(now, boxes, running, waiting, qconf) -> dict[str, int]
                    earliest_fit(timeline, t0, est, need, slots) -> int
                    planned_end(job, now, qconf) -> int
                    queue_order(waiting) -> list[Request]
    cleanup.py      cleanup(state, boxes, now, qconf) -> list[Tombstone]
    runner.py       submit(req) -> id; wait_loop(req, clock) -> Box; start(req, box) -> list[slot fds];
                    remote_command(box, req) -> list[str]; run_job(...) -> int; finish(req, rc)
    light.py        run_light(box, cmd, agent) -> int; rate_check(agent) -> bool
    copy.py         check_copy_args(box, argv, boxes) -> None; run_copy(box, argv) -> int;
                    push(box, spec) -> int; pull(box, spec) -> int
    views.py        status_text(state, plan, boxes) -> str; queue_json(state, plan, boxes) -> dict;
                    poll_after(eta, now) -> int
    cli.py          main_run, main_status, main_queue, main_mode, main_cp, main_config
tests/
    test_duration.py test_config.py test_schedule.py test_cleanup.py test_store.py
    test_views.py test_runner_fake.py test_concurrency.py test_hook.sh
    fakebox/        config templates with transport=local; helper fake_agent.py
```

Environment overrides for tests: `BOX_CONF_DIR`, `BOX_STATE_DIR`, `BOX_CLOCK_SCALE` (the fake
clock runs N times faster: `--est 30m` at scale 600 lasts 3 s). `transport=local` runs the
command with `bash -c` on `workstation`, in a temporary folder, so the tests need no box.

## 11. Task list

Each task has one concern and about one commit. "Done" includes: the tests of the task pass
with `timeout 10m python3 -m unittest`, and the old tools still work. The new code is not
linked into `~/.local/bin` before task T24. All tests use `BOX_CONF_DIR` and `BOX_STATE_DIR`
in a temporary folder; no test reads the real state or connects to a box.

Owner answers that tasks need: Q1 before T0; Q8 before T1; Q3 before T9; Q2 before T13;
Q6 before T15; Q4 and Q11 before T21; Q7 before T23 (`--settle`); Q10 and Q12 before T24.

| Task | Concern | Files | Interfaces | Tests | Done when |
|------|---------|-------|------------|-------|-----------|
| T0 | Repository skeleton | new repo `box-locks/`; `legacy/` copy of the current scripts, library, and hook | none | none | repo exists; `legacy/` equals the current files (`diff -r`) |
| T1 | Durations | `boxq/duration.py` | `parse_duration(text, bare_unit) -> int`, `format_duration(s) -> str` | `1h30m`, `85m`, `90s`, `2h`, bare numbers for each unit, `inf`, bad text (ValueError) | all cases pass |
| T2 | Clock | `boxq/clock.py` | `Clock.now() -> float`, `Clock.sleep(s)`; `BOX_CLOCK_SCALE` makes a scaled clock; `FakeClock` for unit tests | scaled clock runs N times faster; fake clock advances only on `advance()` | tests pass |
| T3 | Data model | `boxq/model.py` | `Target`, `Request`, `RunningJob`, `Tombstone`, `PlanEntry`, `QueueState`; `to_json` and `from_json` | JSON round trip; unknown keys kept; `version` check | tests pass |
| T4 | Box config | `boxq/config.py` | `load_boxes`, `load_queue_config`, `host_names`, `set_box_keys` (temporary file and rename) | old 3-key file; defaults; comments kept by `set_box_keys`; duplicate host error | the current `worker-01.conf` and `macos-01.conf` load with no change |
| T5 | Target resolver | `boxq/config.py` (`resolve_target`) | `resolve_target(positional, any_list, tags, boxes) -> Target` | box name; host alias; `@class`; `--any`; `--tag`; class plus tag; `worker` ambiguity message when a class `worker` exists | tests pass |
| T6 | Queue store | `boxq/store.py` | `QueueStore.locked(exclusive)`, `load`, `save` | atomic `save` (kill a child process during the write, then load); corrupt file uses `.bak`; both corrupt: empty queue, `reset_epoch` + 1, `next_seq` from history and slot info, log line | tests pass |
| T7 | History file | `boxq/history.py` | `append(entry)`, `max_seq()`, `ratio(label, n=5) -> float or None` | append under lock; `max_seq` over the file; median ratio | tests pass |
| T8 | Liveness | `boxq/liveness.py` | `pid_start`, `pid_state`, `pid_alive`, `slot_busy`, `read_slot_info` | live, dead, zombie, reused pid (fake start time); a command name with spaces and `)`; slot held by a child; slot free after `kill -9` | tests pass |
| T9 | Queue order | `boxq/schedule.py` (`queue_order`) | `queue_order(waiting) -> list[Request]` | E5; `priority`; `sub` from `move`; frozen requests keep their place | tests pass |
| T10 | Placement | `boxq/schedule.py` (`earliest_fit`, `planned_end`, `plan`) | as in section 3.5 | E1, E2, E3 (fake now at each step), E6, E7, E8, E9, E10 as table tests; sticky box; `mode_until` in the past gives NEVER; property test with random jobs: no box over `slots`, a later request never delays an earlier one when jobs end by their estimates | each example gives the times in this document |
| T11 | Latest ETA | `boxq/schedule.py` (`plan_latest`) | `plan_latest(...) -> dict[id, time]` | E2 latest 12:12 (rounded); the counter-example of review finding 9; random test: simulated runs that obey hard limits never start after `eta_latest` | tests pass |
| T12 | Cleanup | `boxq/cleanup.py` | `cleanup(state, boxes, now, qconf) -> list[Tombstone]` | dead waiter; zombie; stopped waiter with stale heartbeat; live waiter with stale heartbeat kept below 10 min; running entry with free slots; foreign slot; tombstone expiry | tests pass |
| T13 | Remote wrapper | `boxq/remote_wrap.sh`, `boxq/runner.py` (`remote_command`) | `remote_command(box, req) -> list[str]` | local run of the wrapper: hard limit gives 124 and kills a child process tree; end of stdin kills the group; a single quote in the command; Bash 3.2 syntax check (`bash --posix -n` and a review of features) | tests pass |
| T14 | Submit and validation | `boxq/runner.py` (`submit`), `boxq/cli.py` (options of `main_run`) | `submit(req) -> id` | missing `--est` with and without `timeout` (with options); `require_est` warn and error; max estimate; per-agent queued and exclusive limits; `--agent` override needs `BOX_LEAD_ADMIN=1`; detached-job check; exit 64 | tests pass |
| T15 | Wait loop and start | `boxq/runner.py` (`wait_loop`, `start`) | `wait_loop(req, clock) -> BoxConfig`; `start` runs inside the same exclusive lock as the plan | fake clock: status lines at change and at `poll_after`; `--wait` end gives 75; hold and off keep the request; tombstone gives 77 or 75; self-repair only after `reset_epoch` changes; owner edits kept; two waiters never take one slot | tests pass |
| T16 | Run and finish | `boxq/runner.py` (`run_job`, `finish`) | as named | `transport=local`: `slotN.info` with all keys; env prefix; local guard at `hard + 90 s`; exit 76 on 124; `finish` under the exclusive lock; history line | tests pass |
| T17 | Views and JSON | `boxq/views.py` | `status_text`, `queue_json`, `poll_after` | golden text of E6; JSON keys of section 5.4; `poll_after` values of section 5.3 | tests pass |
| T18 | Light jobs | `boxq/light.py`, `boxq/cli.py` (`--light`) | `run_light`, `rate_check` | 60 s limit (scaled clock); `light_max` busy gives 75; rate limit with concurrent callers; refused during exclusive, allowed with `--allow-io`; refused in hold | tests pass |
| T19 | Copies | `boxq/copy.py`, `boxq/cli.py` (`main_cp`) | `check_copy_args`, `run_copy` | wrong box refused; `user@host` paths; option values that look like paths; `copy_max`; refused near an exclusive reservation; timeout gives 76 | tests pass |
| T20 | Push and pull | `boxq/runner.py`, `boxq/cli.py` (`--push`, `--pull`) | uses `copy.py` | local fake box: files copied before and after; `--pull` after a failed command | tests pass |
| T21 | Mode command | `boxq/cli.py` (`main_mode`) | `box-mode <box or @class> MODE --until --note --cancel-queue --stop-running` | each option on a fake state; `--cancel-queue` keeps class requests; `--stop-running` checks `pid_start` | tests pass |
| T22 | Queue command | `boxq/cli.py` (`main_queue`) | `box-queue [--json]`, `cancel`, `bump`, `move`, `retarget`, `set`, `--what-if`, `--history` | each subcommand on a fake state; cancel of an other agent refused without `BOX_LEAD_ADMIN=1`; `--what-if` with `--any` and `--tag` | tests pass |
| T23 | Status and config commands | `boxq/cli.py` (`main_status`, `main_config`), `--settle`, history hint | `box-status [target] [--json]`, `box-config check [--no-ssh]` | status text of E6; duplicate host; `ssh` not in `hosts`; box alias in a fake `~/.agy-docker/ssh/config`; hint when the median ratio is above 1.2 | tests pass |
| T24 | Hook | `hooks/box-guard.sh` (repo copy), `tests/test_hook.sh` | host pattern from config; owner rule before the `boxcall` rule; new help text | all old cases; a fake `worker-02` blocked with no hook change; comments in config ignored; `box-queue` allowed; `box-mode` without prefix blocked; run time below 50 ms | tests pass |
| T25 | Concurrency tests | `tests/test_concurrency.py`, `tests/fakebox/fake_agent.py` | `fake_agent.py --agent A --target @fake --est 3s --kind shared --log FILE` | (a) 3 fake boxes (2 of class `fake`, 1 other), 10 fake agents, 40 requests, scale 600: no box over capacity, no overlap with an exclusive job, each start within 5 s (scaled) of its ETA when jobs end by their estimates; (b) `kill -9` of a waiter and of a running `box-run`: the queue continues within 2 passes, and the fake remote job stops; (c) hold, off, then shared during waits: no request lost; (d) one agent with 4 requests and 3 other agents: round-robin starts; (e) overrun jobs: stop at hard, exit 76; (f) E7 move to a box that becomes free early; (g) light jobs and copies during an exclusive job | all pass 5 times in a row |
| T26 | Entry scripts and installer | `bin/box-run`, `bin/box-status`, `bin/box-mode`, `bin/box-cp`, `bin/box-queue`, `bin/box-config`, `install.sh` | each script runs `python3 -m boxq.cli <name> "$@"`; `install.sh [--dry-run]` refuses while a legacy waiter lives, and proposes the config keys of section 9.1 | dry run in a fake home | dry run lists the links and the config changes |
| T27 | Install and migration | real install by the owner; text proposals for the Bench note and `bench-loop.md` | none | `box-status` on `workstation`; one `--light` call and one short shared job on `macos-01` or a released box, with owner approval | the owner approves; `require_est=warn` |

Order: T0 to T12 (pure parts and storage), T13 to T20 (runner), T21 to T23 (commands), T24
(hook), T25 (main gate), T26, T27. T10, T11, and T25 are the main gates. Do not install before
T25 passes.

## 12. Open questions for the owner

- Q1. May the box tools move into a git repository (proposal: `~/workspace/box-locks`,
  with links into `~/.local/bin`)? The design document can move there too.
- Q2. Hard limit: is `est + max(25 %, 10 min)` correct? Should the queue really stop a job at
  the hard limit, or only warn and let the owner decide?
- Q3. Fairness key: one Claude session = one agent (`CLAUDE_CODE_SESSION_ID`), or each
  subagent separately (`BOX_AGENT`)? Should the owner (a shell with no Claude session) have
  priority by default?
- Q4. May agents change modes themselves? This design needs `BOX_LEAD_ADMIN=1` for
  `box-mode`, as for `box-admin`. The Bench lead sets modes now on owner request.
- Q5. When `mode_until` passes, should the mode change back to `shared` itself, or stay until
  the owner changes it (this design: it stays)?
- Q6. Light jobs: is a 60 s limit with 3 at a time and 20 in 10 min enough, or do you also want
  a command allowlist (ls, cat, tail, head, ps, df, du, free, uptime, md5sum, sha256sum, wc)?
- Q7. Is `--settle DUR` (idle time before a start) necessary for timed rows after a thermal
  job, or is a fixed box setting `cooldown_after_exclusive=5m` better?
- Q8. In `--est`, does a bare number mean minutes (this design) or seconds (as in `--wait`)?
  A different unit for each option can confuse. The other choice: refuse a bare number in
  `--est`.
- Q9. Limits: `max_slots_per_agent=2`, `max_queued_per_agent=4`, `max_exclusive_per_agent=1`,
  `max_est_exclusive=3h`, `max_est_shared=12h`. Are these values correct? Does the Mac need
  different values? With these values, one agent can hold one worker box with an exclusive job
  and the second box with two shared jobs (all 4 slots). Should an exclusive job count in
  `max_slots_per_agent` when there are two worker boxes?
- Q10. Name and tags of the second worker box (`worker-02`?). Which box keeps the printed case
  (`gpu` tag)?
- Q11. The hook now blocks `ssh -G <box>` (a local config query). Should the hook permit
  `ssh -G`, or should `box-config` show the ssh settings instead?
- Q12. `require_est`: 7 days of `warn`, then `error`? Or `error` from the first day?
