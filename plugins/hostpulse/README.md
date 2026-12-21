# hostpulse Plugin for box-locks

This plugin connects `box-locks` to [hostpulse](https://github.com/ToxicBakery/hostpulse) without changes to `hostpulse`.
It shows each box mode, slot usage, exclusive lock state, active jobs, and queue count on each host card in `hostpulse-watcher`.

## Architecture

`box-locks` keeps all box configs and queue state on the coordinator host.
`boxq hostpulse` reads a read-only snapshot from the coordinator and writes `box-locks.json` atomically into the `--plugin-data-dir` folder of each monitored host:

- On the local coordinator box (`transport=local` or `local_box`), `boxq hostpulse` writes directly to disk with mode `0644`.
- On remote SSH boxes, `boxq hostpulse` writes over `ssh` to a hidden temporary file, sets mode `0644`, and renames it to `box-locks.json`.
- `hostpulse-agent` reads `box-locks.json` from `--plugin-data-dir` and sends tag `box-locks` in each UDP report.
- `hostpulse-watcher` loads `box-locks.js` and `box-locks.css` from `--plugin-dir` and renders the `Box Locks` section inside each host card.

## Setup

### 1. Prepare the Data Folder on Each Monitored Host

Install `hostpulse-agent` on each monitored host and `hostpulse-watcher` on the dashboard host from [hostpulse](https://github.com/ToxicBakery/hostpulse) first.

On Linux, `hostpulse-agent` runs with `DynamicUser=yes` and `ProtectSystem=strict`.
Put the data folder outside `/home` with mode `0755`, owned by the SSH user of `box-locks`:

```sh
# Copy deploy/box-locks-hostpulse.tmpfiles.conf to /etc/tmpfiles.d/ on each Linux host,
# replace USER and GROUP with your SSH user, then run:
sudo systemd-tmpfiles --create /etc/tmpfiles.d/box-locks-hostpulse.conf
```

On macOS, `hostpulse-agent` runs as `nobody`.
Create a world-readable folder owned by your SSH user:

```sh
sudo mkdir -p /usr/local/var/hostpulse/data
sudo chown "$USER" /usr/local/var/hostpulse/data
sudo chmod 0755 /usr/local/var/hostpulse/data
```

### 2. Configure `hostpulse_data_dir` in `box-locks`

Set the default folder in `~/.config/box-locks/queue.conf`:

```ini
hostpulse_data_dir=/run/hostpulse/data
```

Override the folder in `<box>.conf` for hosts with a different path (such as macOS), or set `hostpulse_data_dir=off` to skip a box:

```ini
# ~/.config/box-locks/mac.conf
hostpulse_data_dir=/usr/local/var/hostpulse/data
```

Check the config with `box-config check --no-ssh` and `box-config show`.

### 3. Enable `--plugin-data-dir` on Each `hostpulse-agent`

Configure each agent to read `box-locks.json`:

```sh
# Linux (systemd):
sudo deploy/install-linux.sh --watcher <dashboard-host> --plugin-data-dir /run/hostpulse/data

# macOS (launchd):
sudo deploy/install-macos.sh --watcher <dashboard-host> --plugin-data-dir /usr/local/var/hostpulse/data
```

### 4. Install the Watcher View on the Dashboard Host

Copy `watcher/box-locks.js` and `watcher/box-locks.css` into the watcher plugin folder (for example `/etc/hostpulse/plugins`), with mode `0644`:

```sh
sudo install -d -m 0755 /etc/hostpulse/plugins
sudo install -m 0644 plugins/hostpulse/watcher/box-locks.js /etc/hostpulse/plugins/box-locks.js
sudo install -m 0644 plugins/hostpulse/watcher/box-locks.css /etc/hostpulse/plugins/box-locks.css
```

Configure `hostpulse-watcher` with `--plugin-dir /etc/hostpulse/plugins`.

### 5. Run the Publisher on the Coordinator Host

Test a dry run and a single push:

```sh
boxq hostpulse push --dry-run
boxq hostpulse push
```

Start the continuous publisher (pushes on state change and refreshes every 30 s):

```sh
boxq hostpulse watch --interval 2s --refresh 30s
```

To run the publisher as a user service on Linux, install `deploy/box-locks-hostpulse.service` into `~/.config/systemd/user/`:

```sh
mkdir -p ~/.config/systemd/user
cp plugins/hostpulse/deploy/box-locks-hostpulse.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now box-locks-hostpulse.service
```

## Commands

| Command | Role |
| --- | --- |
| `boxq hostpulse dump [BOX] [--all] [--pretty]` | Print one box payload or all box payloads as JSON |
| `boxq hostpulse push [TARGET ...] [OPTIONS]` | Push `box-locks.json` once to each configured host |
| `boxq hostpulse watch [TARGET ...] [OPTIONS]` | Poll queue state and push on change or refresh |

## Payload Schema (`box-locks.json`)

Each file holds one compact UTF-8 JSON object (maximum 4096 bytes):

| Field | Type | Meaning |
| --- | --- | --- |
| `v` | integer | Schema version (`1`) |
| `box` | string | Box name in `box-locks` |
| `class` | string | Box class |
| `tags` | string[] | Optional box tags |
| `perf_epoch` | string | Optional benchmark epoch label |
| `mode` | string | `shared`, `exclusive-only`, `drain`, `hold`, or `off` |
| `mode_until_ms` | integer | Optional epoch milliseconds when the mode ends |
| `mode_note` | string | Optional owner note |
| `drained` | boolean | Present in `drain` mode (`true` when idle) |
| `exclusive` | boolean | `true` when an exclusive job holds the box |
| `allow_io` | boolean | Present and `true` when an exclusive job permits light and copy I/O |
| `slots_total` | integer | Configured slot count |
| `slots_used` | integer | Busy slot count |
| `slots_free` | integer | Free slot count |
| `jobs_running` | integer | Active queued or foreign job count |
| `light_running` | integer | Active `--light` command count |
| `light_max` | integer | Configured light slot cap |
| `light` | object | Light command concurrency, rate-window counts, top agents, and 1 h pressure counters (`waited`, `wait_max_ms`, `saturated`, `busy_refused`, `rate_refused`, `excl_refused`, `timeouts`) |
| `copies_running` | integer | Active `box-cp` count |
| `queued` | integer | Queued requests placed on this box |
| `queued_exclusive` | integer | Optional count of queued exclusive requests on this box |
| `slots` | object[] | Per-slot entries (`id`, `state`, `kind`, `job`, `project`, `agent`, `label`, `started_ms`, `est_s`, `ends_ms`, `overrun`, `approx`, `foreign`) |
| `next_queue` | object[] | Up to 5 next queued entries on this box (`id`, `kind`, `est_s`, `project`, `agent`, `label`, `pinned`, `eta_ms`, `approx`, `reason`) |
| `updated_ms` | integer | Snapshot timestamp in epoch milliseconds |
