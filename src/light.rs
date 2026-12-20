//! Light job checks, rate limit, lock wait, and execution for box-run --light.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

use crate::cleanup::{box_dir, slot_numbers};
use crate::clock::Clock;
use crate::config::{self, BoxConfig, QueueConfig};
use crate::duration::format_duration;
use crate::errors::{BoxError, BoxResult, EX_HARDLIMIT, EX_REFUSED};
use crate::identity;
use crate::liveness::{lock_busy, read_slot_info, slot_busy, take_lock};
use crate::model::RunArgs;
use crate::platform::{FileLock, SignalGuard};
use crate::remote;

const LIGHT_WAIT_S: f64 = 10.0;
const LIGHT_RETRY_S: f64 = 0.5;
const LIGHT_GUARD_DELAY_S: f64 = 10.0;
const STOP_TERM_DELAY_S: f64 = 35.0;
const STOP_KILL_DELAY_S: f64 = 10.0;
const RUN_POLL_S: f64 = 0.05;

/// Rolling window in seconds for light command pressure counters.
pub const LIGHT_STATS_WINDOW_S: i64 = 3600;
const LIGHT_STATS_FILE: &str = "light-stats.json";
const MAX_STAT_EVENTS: usize = 500;
const MAX_LIGHT_AGENTS: usize = 5;

static RATE_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Recent light command count for one agent on one box.
#[derive(Debug, Clone, PartialEq)]
pub struct LightAgentUsage {
    pub agent: String,
    pub count: usize,
    pub last_ts: f64,
}

/// Read-only light command statistics for one box.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BoxLightStats {
    pub recent: usize,
    pub rate_limit: Option<usize>,
    pub rate_window_s: Option<i64>,
    pub agents: Vec<LightAgentUsage>,
    pub stats_window_s: i64,
    pub waited: usize,
    pub wait_max_ms: u64,
    pub saturated: usize,
    pub busy_refused: usize,
    pub rate_refused: usize,
    pub excl_refused: usize,
    pub timeouts: usize,
}

#[derive(Debug, Clone, Default)]
struct BoxStatLog {
    rate_refused: Vec<f64>,
    busy_refused: Vec<f64>,
    excl_refused: Vec<f64>,
    saturated: Vec<f64>,
    timeouts: Vec<f64>,
    waited: Vec<(f64, u64)>,
}

#[derive(Debug, Clone, Copy)]
enum LightEvent {
    RateRefused,
    BusyRefused,
    ExclRefused,
    Saturated,
    Timeout,
    Waited(u64),
}

/// Busy slot number and parsed slot info keys for one box slot.
#[derive(Debug, Clone)]
pub struct RunningSlot {
    pub slot: usize,
    pub info: BTreeMap<String, String>,
}

/// Return a busy exclusive slot without allow_io=1 on box_cfg, or None.
pub fn exclusive_blocks_io(state_dir: &Path, box_cfg: &BoxConfig) -> Option<RunningSlot> {
    let bdir = box_dir(state_dir, &box_cfg.name);
    for num in slot_numbers(&bdir, box_cfg.slots) {
        if !slot_busy(&bdir, num) {
            continue;
        }
        let info = read_slot_info(&bdir, num);
        if info.get("kind").map(|s| s.trim()) != Some("exclusive") {
            continue;
        }
        if info.get("allow_io").map(|s| s.trim()) != Some("1") {
            return Some(RunningSlot { slot: num, info });
        }
    }
    None
}

fn read_rate_file(path: &Path) -> BTreeMap<String, Vec<f64>> {
    let Ok(raw) = fs::read_to_string(path) else {
        return BTreeMap::new();
    };
    let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&raw) else {
        return BTreeMap::new();
    };
    let mut out = BTreeMap::new();
    for (k, v) in map {
        let Some(arr) = v.as_array() else {
            continue;
        };
        let mut times = Vec::new();
        for item in arr {
            if !item.is_boolean() {
                if let Some(f) = item.as_f64() {
                    if f.is_finite() {
                        times.push(f);
                    }
                }
            }
        }
        if !times.is_empty() {
            out.insert(k, times);
        }
    }
    out
}

fn write_rate_file(path: &Path, data: &BTreeMap<String, Vec<f64>>) -> Result<(), String> {
    let payload = serde_json::to_string(data)
        .map_err(|e| format!("cannot serialize light-rate: {e}"))?
        + "\n";
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let pid = std::process::id();
    let seq = RATE_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".light-rate.{pid}.{seq}.tmp"));

    let res = (|| -> Result<(), String> {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o644)
            .open(&tmp_path)
            .map_err(|e| format!("cannot create {}: {e}", tmp_path.display()))?;
        f.write_all(payload.as_bytes())
            .map_err(|e| format!("cannot write {}: {e}", tmp_path.display()))?;
        f.sync_all()
            .map_err(|e| format!("cannot sync {}: {e}", tmp_path.display()))?;
        drop(f);
        fs::rename(&tmp_path, path)
            .map_err(|e| format!("cannot rename to {}: {e}", path.display()))?;
        Ok(())
    })();

    if res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    res
}

fn parse_f64_vec(val: Option<&Value>) -> Vec<f64> {
    let Some(arr) = val.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in arr {
        if !item.is_boolean() {
            if let Some(f) = item.as_f64() {
                if f.is_finite() {
                    out.push(f);
                }
            }
        }
    }
    out
}

fn parse_waited_vec(val: Option<&Value>) -> Vec<(f64, u64)> {
    let Some(arr) = val.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in arr {
        let Some(pair) = item.as_array() else {
            continue;
        };
        if pair.len() != 2 || pair[0].is_boolean() || pair[1].is_boolean() {
            continue;
        }
        let Some(ts) = pair[0].as_f64().filter(|f| f.is_finite()) else {
            continue;
        };
        let Some(ms) = pair[1].as_u64() else {
            continue;
        };
        out.push((ts, ms));
    }
    out
}

fn read_stats_file(path: &Path) -> BTreeMap<String, BoxStatLog> {
    let Ok(raw) = fs::read_to_string(path) else {
        return BTreeMap::new();
    };
    let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&raw) else {
        return BTreeMap::new();
    };
    let mut out = BTreeMap::new();
    for (box_name, v) in map {
        let Some(obj) = v.as_object() else {
            continue;
        };
        out.insert(
            box_name,
            BoxStatLog {
                rate_refused: parse_f64_vec(obj.get("rate_refused")),
                busy_refused: parse_f64_vec(obj.get("busy_refused")),
                excl_refused: parse_f64_vec(obj.get("excl_refused")),
                saturated: parse_f64_vec(obj.get("saturated")),
                timeouts: parse_f64_vec(obj.get("timeouts")),
                waited: parse_waited_vec(obj.get("waited")),
            },
        );
    }
    out
}

fn prune_ts(list: &mut Vec<f64>, now: f64, window: f64) {
    list.retain(|&ts| now - ts <= window);
    if list.len() > MAX_STAT_EVENTS {
        let drop_n = list.len() - MAX_STAT_EVENTS;
        list.drain(0..drop_n);
    }
}

fn prune_waited(list: &mut Vec<(f64, u64)>, now: f64, window: f64) {
    list.retain(|&(ts, _)| now - ts <= window);
    if list.len() > MAX_STAT_EVENTS {
        let drop_n = list.len() - MAX_STAT_EVENTS;
        list.drain(0..drop_n);
    }
}

fn write_stats_file(path: &Path, data: &BTreeMap<String, BoxStatLog>) -> Result<(), String> {
    let mut root = Map::new();
    for (box_name, log) in data {
        let mut obj = Map::new();
        if !log.rate_refused.is_empty() {
            obj.insert(
                "rate_refused".to_string(),
                Value::Array(log.rate_refused.iter().copied().map(Value::from).collect()),
            );
        }
        if !log.busy_refused.is_empty() {
            obj.insert(
                "busy_refused".to_string(),
                Value::Array(log.busy_refused.iter().copied().map(Value::from).collect()),
            );
        }
        if !log.excl_refused.is_empty() {
            obj.insert(
                "excl_refused".to_string(),
                Value::Array(log.excl_refused.iter().copied().map(Value::from).collect()),
            );
        }
        if !log.saturated.is_empty() {
            obj.insert(
                "saturated".to_string(),
                Value::Array(log.saturated.iter().copied().map(Value::from).collect()),
            );
        }
        if !log.timeouts.is_empty() {
            obj.insert(
                "timeouts".to_string(),
                Value::Array(log.timeouts.iter().copied().map(Value::from).collect()),
            );
        }
        if !log.waited.is_empty() {
            obj.insert(
                "waited".to_string(),
                Value::Array(
                    log.waited
                        .iter()
                        .map(|&(ts, ms)| Value::Array(vec![Value::from(ts), Value::from(ms)]))
                        .collect(),
                ),
            );
        }
        if !obj.is_empty() {
            root.insert(box_name.clone(), Value::Object(obj));
        }
    }

    let payload = serde_json::to_string(&Value::Object(root))
        .map_err(|e| format!("cannot serialize light-stats: {e}"))?
        + "\n";
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let pid = std::process::id();
    let seq = RATE_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".light-stats.{pid}.{seq}.tmp"));

    let res = (|| -> Result<(), String> {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o644)
            .open(&tmp_path)
            .map_err(|e| format!("cannot create {}: {e}", tmp_path.display()))?;
        f.write_all(payload.as_bytes())
            .map_err(|e| format!("cannot write {}: {e}", tmp_path.display()))?;
        f.sync_all()
            .map_err(|e| format!("cannot sync {}: {e}", tmp_path.display()))?;
        drop(f);
        fs::rename(&tmp_path, path)
            .map_err(|e| format!("cannot rename to {}: {e}", path.display()))?;
        Ok(())
    })();

    if res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    res
}

fn record_event_locked(state_dir: &Path, box_name: &str, now: f64, event: LightEvent) {
    let stats_path = state_dir.join(LIGHT_STATS_FILE);
    let mut data = read_stats_file(&stats_path);
    let win = LIGHT_STATS_WINDOW_S as f64;
    for log in data.values_mut() {
        prune_ts(&mut log.rate_refused, now, win);
        prune_ts(&mut log.busy_refused, now, win);
        prune_ts(&mut log.excl_refused, now, win);
        prune_ts(&mut log.saturated, now, win);
        prune_ts(&mut log.timeouts, now, win);
        prune_waited(&mut log.waited, now, win);
    }
    let entry = data.entry(box_name.to_string()).or_default();
    match event {
        LightEvent::RateRefused => entry.rate_refused.push(now),
        LightEvent::BusyRefused => entry.busy_refused.push(now),
        LightEvent::ExclRefused => entry.excl_refused.push(now),
        LightEvent::Saturated => entry.saturated.push(now),
        LightEvent::Timeout => entry.timeouts.push(now),
        LightEvent::Waited(ms) => entry.waited.push((now, ms)),
    }
    let _ = write_stats_file(&stats_path, &data);
}

fn record_event(state_dir: &Path, box_name: &str, now: f64, event: LightEvent) {
    let _ = fs::create_dir_all(state_dir);
    let lock_path = state_dir.join("light-rate.lock");
    if let Ok(_lock) = FileLock::lock(&lock_path, true) {
        record_event_locked(state_dir, box_name, now, event);
    }
}

/// Read light rate counts and pressure counters for all boxes without disk writes.
pub fn read_light_stats(
    state_dir: &Path,
    boxes: &BTreeMap<String, BoxConfig>,
    qconf: &QueueConfig,
    now: f64,
) -> BTreeMap<String, BoxLightStats> {
    let rate_path = state_dir.join("light-rate.json");
    let stats_path = state_dir.join(LIGHT_STATS_FILE);
    let lock_path = state_dir.join("light-rate.lock");

    let (rate_data, stat_data) = if rate_path.exists() || stats_path.exists() {
        let _lock = if lock_path.exists() {
            FileLock::lock(&lock_path, false).ok()
        } else {
            None
        };
        (read_rate_file(&rate_path), read_stats_file(&stats_path))
    } else {
        (BTreeMap::new(), BTreeMap::new())
    };

    let stat_win = LIGHT_STATS_WINDOW_S as f64;
    let mut out = BTreeMap::new();

    for (box_name, cfg) in boxes {
        let (rate_limit, rate_window_s) = match cfg.effective_light_rate(qconf) {
            Some((c, w)) => (Some(c), Some(w)),
            None => (None, None),
        };
        let suffix = format!("@{box_name}");
        let mut recent = 0usize;
        let mut agents: Vec<LightAgentUsage> = Vec::new();

        if let Some(win_s) = rate_window_s {
            let win_f = win_s as f64;
            for (k, times) in &rate_data {
                let Some(agent) = k.strip_suffix(&suffix) else {
                    continue;
                };
                if agent.is_empty() {
                    continue;
                }
                let mut cnt = 0usize;
                let mut last_ts = f64::NEG_INFINITY;
                for &ts in times {
                    if now - ts <= win_f {
                        cnt += 1;
                        if ts > last_ts {
                            last_ts = ts;
                        }
                    }
                }
                if cnt > 0 {
                    recent += cnt;
                    agents.push(LightAgentUsage {
                        agent: agent.to_string(),
                        count: cnt,
                        last_ts,
                    });
                }
            }
            agents.sort_by(|a, b| {
                b.count
                    .cmp(&a.count)
                    .then_with(|| {
                        b.last_ts
                            .partial_cmp(&a.last_ts)
                            .unwrap_or(std::cmp::Ordering::Equal)
                    })
                    .then_with(|| a.agent.cmp(&b.agent))
            });
            agents.truncate(MAX_LIGHT_AGENTS);
        }

        let mut stats = BoxLightStats {
            recent,
            rate_limit,
            rate_window_s,
            agents,
            stats_window_s: LIGHT_STATS_WINDOW_S,
            ..BoxLightStats::default()
        };

        if let Some(log) = stat_data.get(box_name) {
            stats.rate_refused = log
                .rate_refused
                .iter()
                .filter(|&&ts| now - ts <= stat_win)
                .count();
            stats.busy_refused = log
                .busy_refused
                .iter()
                .filter(|&&ts| now - ts <= stat_win)
                .count();
            stats.excl_refused = log
                .excl_refused
                .iter()
                .filter(|&&ts| now - ts <= stat_win)
                .count();
            stats.saturated = log
                .saturated
                .iter()
                .filter(|&&ts| now - ts <= stat_win)
                .count();
            stats.timeouts = log
                .timeouts
                .iter()
                .filter(|&&ts| now - ts <= stat_win)
                .count();
            for &(ts, ms) in &log.waited {
                if now - ts <= stat_win {
                    stats.waited += 1;
                    if ms > stats.wait_max_ms {
                        stats.wait_max_ms = ms;
                    }
                }
            }
        }

        out.insert(box_name.clone(), stats);
    }

    out
}

/// Check and record one light job start for agent under light-rate.lock.
pub fn rate_check(
    state_dir: &Path,
    agent: &str,
    now: f64,
    qconf: &QueueConfig,
    box_cfg: Option<&BoxConfig>,
) -> BoxResult<()> {
    let (rate_count, window, rate_key) = if let Some(b) = box_cfg {
        let Some((c, w)) = b.effective_light_rate(qconf) else {
            return Ok(());
        };
        (c, w, format!("{agent}@{}", b.name))
    } else {
        (
            qconf.light_rate_count,
            qconf.light_rate_window,
            agent.to_string(),
        )
    };

    let _ = fs::create_dir_all(state_dir);
    let lock_path = state_dir.join("light-rate.lock");
    let rate_path = state_dir.join("light-rate.json");

    let _lock = FileLock::lock(&lock_path, true)
        .map_err(|e| BoxError::refused(format!("cannot lock light-rate: {e}")))?;

    let raw_data = read_rate_file(&rate_path);
    let keep_window = window.max(qconf.light_rate_window) as f64;
    let win_f = window as f64;

    let mut pruned: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for (k, times) in raw_data {
        let key_win = if k == rate_key { win_f } else { keep_window };
        let kept: Vec<f64> = times.into_iter().filter(|&ts| now - ts <= key_win).collect();
        if !kept.is_empty() {
            pruned.insert(k, kept);
        }
    }

    let agent_times = pruned.entry(rate_key).or_default();
    if agent_times.len() >= rate_count {
        if let Some(b) = box_cfg {
            record_event_locked(state_dir, &b.name, now, LightEvent::RateRefused);
        }
        let win_text = format_duration(win_f);
        return Err(BoxError::new(
            EX_REFUSED,
            format!(
                "agent {agent} started {} light jobs in the last {win_text} \
                 (light_rate={rate_count}/{win_text}); wait, or use a queued job",
                agent_times.len()
            ),
        ));
    }

    agent_times.push(now);
    let _ = write_rate_file(&rate_path, &pruned);
    Ok(())
}

fn try_take_light_lock(bdir: &Path, light_max: usize) -> Option<FileLock> {
    for idx in 1..=light_max {
        if let Some(lock) = take_lock(&bdir.join(format!("light.lock.{idx}"))) {
            return Some(lock);
        }
    }
    None
}

fn sleep_cancelable(seconds: f64, sigs: &SignalGuard) -> bool {
    if seconds <= 0.0 {
        return sigs.is_cancelled();
    }
    let end = Instant::now() + Duration::from_secs_f64(seconds);
    loop {
        if sigs.is_cancelled() {
            return true;
        }
        let now = Instant::now();
        if now >= end {
            return sigs.is_cancelled();
        }
        let rem = (end - now).as_secs_f64();
        std::thread::sleep(Duration::from_secs_f64(rem.min(RUN_POLL_S)));
    }
}

fn count_busy_light_locks(bdir: &Path, light_max: usize) -> usize {
    (1..=light_max)
        .filter(|idx| lock_busy(&bdir.join(format!("light.lock.{idx}"))))
        .count()
}

fn acquire_light_lock(
    state_dir: &Path,
    bdir: &Path,
    box_cfg: &BoxConfig,
    clock: &Clock,
    sigs: &SignalGuard,
) -> BoxResult<Option<FileLock>> {
    if box_cfg.light_max == 0 {
        record_event(state_dir, &box_cfg.name, clock.now(), LightEvent::BusyRefused);
        return Err(BoxError::refused(format!(
            "all {} light slots of {} are busy; try again later",
            box_cfg.light_max, box_cfg.name
        )));
    }
    let start_mono = Instant::now();
    let deadline = clock.now() + LIGHT_WAIT_S;
    let mut waited = false;
    loop {
        if sigs.is_cancelled() {
            return Ok(None);
        }
        if let Some(lock) = try_take_light_lock(bdir, box_cfg.light_max) {
            if waited {
                let wait_ms = start_mono.elapsed().as_millis() as u64;
                record_event(
                    state_dir,
                    &box_cfg.name,
                    clock.now(),
                    LightEvent::Waited(wait_ms),
                );
            }
            if count_busy_light_locks(bdir, box_cfg.light_max) >= box_cfg.light_max {
                record_event(state_dir, &box_cfg.name, clock.now(), LightEvent::Saturated);
            }
            return Ok(Some(lock));
        }
        waited = true;
        let now = clock.now();
        if now >= deadline {
            record_event(state_dir, &box_cfg.name, now, LightEvent::BusyRefused);
            return Err(BoxError::refused(format!(
                "all {} light slots of {} are busy; try again later",
                box_cfg.light_max, box_cfg.name
            )));
        }
        let wait_real = LIGHT_RETRY_S.min(clock.real(deadline - now).max(0.0));
        if sleep_cancelable(wait_real, sigs) {
            return Ok(None);
        }
    }
}

fn run_light_process(
    state_dir: &Path,
    box_cfg: &BoxConfig,
    cmd: &str,
    qconf: &QueueConfig,
    clock: &Clock,
    sigs: &SignalGuard,
    cwd: Option<&str>,
) -> BoxResult<i32> {
    if sigs.is_cancelled() {
        return Ok(sigs.exit_code());
    }

    let limit_s = qconf.light_timeout;
    let hard_real_s = clock.real(limit_s as f64);
    let (cpus, cpu_quota, threads) = remote::slot_resources(box_cfg, None, true);
    let slots_env = if cpus.is_some()
        || cpu_quota.is_some()
        || threads.is_some()
        || (box_cfg.os != "darwin" && !box_cfg.cgroup_slice.is_empty())
    {
        Some("light")
    } else {
        None
    };
    let job_env = remote::job_env(
        &box_cfg.name,
        "light",
        limit_s,
        limit_s,
        slots_env,
        cpus.as_deref(),
        threads,
    );
    let argv = remote::remote_command(
        box_cfg,
        cmd,
        &job_env,
        hard_real_s,
        60.0,
        30.0,
        cwd,
        cpus.as_deref(),
        cpu_quota.as_deref(),
    )
    .map_err(BoxError::usage)?;

    let start_mono = Instant::now();
    let mut child = Command::new(&argv[0])
        .args(&argv[1..])
        .stdin(Stdio::piped())
        .spawn()
        .map_err(|e| BoxError::new(127, format!("cannot run '{}': {e}", argv[0])))?;
    let mut child_stdin = child.stdin.take();

    let guard_deadline = start_mono + Duration::from_secs_f64(hard_real_s + LIGHT_GUARD_DELAY_S);
    let mut stop_kind: Option<&str> = None;
    let mut stop_stage = 0u8;
    let mut next_escalate = start_mono;

    let status = loop {
        if let Some(st) = child
            .try_wait()
            .map_err(|e| BoxError::new(1, format!("wait error: {e}")))?
        {
            break st;
        }

        let now_mono = Instant::now();
        if stop_stage == 0 {
            if sigs.is_cancelled() {
                stop_kind = Some("cancelled");
                drop(child_stdin.take());
                stop_stage = 1;
                next_escalate = now_mono + Duration::from_secs_f64(STOP_TERM_DELAY_S);
            } else if now_mono >= guard_deadline {
                stop_kind = Some("guard");
                drop(child_stdin.take());
                stop_stage = 1;
                next_escalate = now_mono + Duration::from_secs_f64(STOP_TERM_DELAY_S);
            }
        } else if stop_stage == 1 {
            if sigs.is_cancelled() {
                stop_kind = Some("cancelled");
            }
            if now_mono >= next_escalate {
                let _ = crate::platform::send_signal(child.id() as i32, libc::SIGTERM);
                stop_stage = 2;
                next_escalate = now_mono + Duration::from_secs_f64(STOP_KILL_DELAY_S);
            }
        } else if stop_stage == 2 {
            if sigs.is_cancelled() {
                stop_kind = Some("cancelled");
            }
            if now_mono >= next_escalate {
                let _ = child.kill();
                stop_stage = 3;
            }
        } else if sigs.is_cancelled() {
            stop_kind = Some("cancelled");
        }

        let next_event = if stop_stage == 1 || stop_stage == 2 {
            next_escalate
        } else if stop_stage >= 3 {
            now_mono + Duration::from_secs_f64(RUN_POLL_S)
        } else {
            guard_deadline
        };

        let wait_s = if next_event > now_mono {
            (next_event - now_mono).as_secs_f64().clamp(0.005, RUN_POLL_S)
        } else {
            0.005
        };
        std::thread::sleep(Duration::from_secs_f64(wait_s));
    };

    drop(child_stdin);
    let elapsed_real = start_mono.elapsed().as_secs_f64();

    if stop_kind == Some("cancelled") || sigs.is_cancelled() {
        return Ok(sigs.exit_code());
    }

    let child_rc = match status.code() {
        Some(code) => code,
        None => status.signal().map(|s| 128 + s).unwrap_or(1),
    };

    if stop_kind == Some("guard") || (child_rc == 124 && elapsed_real >= hard_real_s - 1.0) {
        record_event(state_dir, &box_cfg.name, clock.now(), LightEvent::Timeout);
        let limit_text = format_duration(limit_s as f64);
        eprintln!(
            "box: light job stopped at the {limit_text} limit; \
             use a queued job for longer work"
        );
        return Ok(EX_HARDLIMIT);
    }

    Ok(child_rc)
}

/// Validate and run a box-run --light command and return its exit code.
pub fn main_light(args: &RunArgs, env: &HashMap<String, String>) -> i32 {
    match run_light_inner(args, env) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("box: {}", err.message);
            err.code
        }
    }
}

fn run_light_inner(args: &RunArgs, env: &HashMap<String, String>) -> BoxResult<i32> {
    if args.est_text.is_some() {
        return Err(BoxError::usage("cannot use --est with --light"));
    }
    let Some(ref pos) = args.positional else {
        return Err(BoxError::usage("a light job names one box"));
    };
    if args.any_list.is_some() || !args.tags.is_empty() || pos.starts_with('@') {
        return Err(BoxError::usage("a light job names one box"));
    }

    let cdir = config::conf_dir(env);
    let sdir = config::state_dir(env);
    let boxes = config::load_boxes(&cdir);
    let qconf = config::load_queue_config(&cdir);
    let clock = Clock::from_env(env).map_err(BoxError::usage)?;

    let box_name = config::resolve_box(pos, &boxes)?;
    let box_cfg = &boxes[&box_name];

    remote::check_detached(&args.cmd)?;

    if box_cfg.mode == "hold" {
        return Err(BoxError::refused(format!(
            "{} is held by the owner; light jobs are refused",
            box_cfg.name
        )));
    }
    if box_cfg.mode == "off" {
        return Err(BoxError::refused(format!(
            "{} is off (owner pause); light jobs are refused",
            box_cfg.name
        )));
    }

    if exclusive_blocks_io(&sdir, box_cfg).is_some() {
        record_event(&sdir, &box_cfg.name, clock.now(), LightEvent::ExclRefused);
        return Err(BoxError::refused(format!(
            "an exclusive job runs on {}; light commands wait until it ends",
            box_cfg.name
        )));
    }

    let agent = identity::resolve_agent(
        args.agent.as_deref(),
        env,
        std::process::id() as i32,
        None,
    )?;
    rate_check(&sdir, &agent, clock.now(), &qconf, Some(box_cfg))?;

    let run_cwd: Option<String> = if let Some(ref c) = args.cwd {
        Some(c.clone())
    } else if box_cfg.preserve_cwd {
        std::env::current_dir()
            .ok()
            .map(|p| p.to_string_lossy().to_string())
    } else {
        None
    };

    let sigs = SignalGuard::install()
        .map_err(|e| BoxError::new(1, format!("signal setup failed: {e}")))?;
    let bdir = box_dir(&sdir, &box_cfg.name);
    let Some(_lock) = acquire_light_lock(&sdir, &bdir, box_cfg, &clock, &sigs)? else {
        return Ok(sigs.exit_code());
    };

    run_light_process(
        &sdir,
        box_cfg,
        &args.cmd,
        &qconf,
        &clock,
        &sigs,
        run_cwd.as_deref(),
    )
}
