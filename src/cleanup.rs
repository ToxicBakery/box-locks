//! Queue cleanup and active job view for the box queue.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};

use chrono::NaiveDateTime;
use serde_json::{Map, Value};

use crate::clock::{iso, local_naive_to_epoch, parse_iso};
use crate::config::{BoxConfig, QueueConfig};
use crate::errors::EX_REFUSED;
use crate::history::History;
use crate::liveness::{pid_alive, pid_state, read_slot_info, remove_slot_info, slot_busy};
use crate::model::{QueueState, Request, RunningJob, Tombstone};
use crate::project;

const HARD_HEARTBEAT_S: f64 = 600.0;

/// Return the state folder for one box.
pub fn box_dir(state_dir: &Path, box_name: &str) -> PathBuf {
    state_dir.join(box_name)
}

fn parse_slot_lock_num(name: &str) -> Option<usize> {
    let rest = name.strip_prefix("slot")?.strip_suffix(".lock")?;
    if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok()
}

fn parse_slot_info_num(name: &str) -> Option<usize> {
    let rest = name.strip_prefix("slot")?.strip_suffix(".info")?;
    if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok()
}

/// Return slot numbers from 1 to the max of slots and slot lock files.
pub fn slot_numbers(bdir: &Path, slots: usize) -> Vec<usize> {
    let mut highest = slots;
    if let Ok(entries) = fs::read_dir(bdir) {
        for entry in entries.flatten() {
            let p = entry.path();
            if !p.is_file() {
                continue;
            }
            if let Some(fname) = p.file_name().and_then(|s| s.to_str()) {
                if let Some(num) = parse_slot_lock_num(fname) {
                    if num > highest {
                        highest = num;
                    }
                }
            }
        }
    }
    (1..=highest).collect()
}

fn parse_int_min(raw: Option<&String>, minimum: i64) -> Option<i64> {
    let val = raw?.trim().parse::<i64>().ok()?;
    if val < minimum {
        return None;
    }
    Some(val)
}

fn parse_bool(raw: Option<&String>) -> bool {
    raw.map(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false)
}

fn parse_foreign_start(info: &BTreeMap<String, String>, now: f64) -> f64 {
    if let Some(raw_ts) = info.get("start_ts") {
        if let Ok(val) = raw_ts.trim().parse::<f64>() {
            if val.is_finite() {
                return val;
            }
        }
    }
    if let Some(raw_start) = info.get("start") {
        let cleaned = raw_start.trim();
        if !cleaned.is_empty() {
            if let Ok(naive) = NaiveDateTime::parse_from_str(cleaned, "%Y-%m-%d %H:%M:%S") {
                if let Ok(ts) = local_naive_to_epoch(naive) {
                    return ts;
                }
            }
            if let Ok(ts) = parse_iso(cleaned) {
                return ts;
            }
        }
    }
    now
}

fn merge_slot_info(entries: &[BTreeMap<String, String>]) -> BTreeMap<String, String> {
    let mut merged = BTreeMap::new();
    for item in entries {
        for (k, v) in item {
            match merged.get(k) {
                None => {
                    merged.insert(k.clone(), v.clone());
                }
                Some(cur) if cur.is_empty() && !v.is_empty() => {
                    merged.insert(k.clone(), v.clone());
                }
                _ => {}
            }
        }
    }
    merged
}

fn busy_slot_ids(bdir: &Path, slots: usize) -> BTreeSet<String> {
    let mut ids = BTreeSet::new();
    for num in slot_numbers(bdir, slots) {
        if !slot_busy(bdir, num) {
            continue;
        }
        let info = read_slot_info(bdir, num);
        if let Some(rid) = info.get("id").map(|s| s.trim()).filter(|s| !s.is_empty()) {
            ids.insert(rid.to_string());
        }
    }
    ids
}

fn remove_free_slot_infos(bdir: &Path) {
    let Ok(entries) = fs::read_dir(bdir) else {
        return;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if !p.is_file() {
            continue;
        }
        let Some(fname) = p.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        let Some(num) = parse_slot_info_num(fname) else {
            continue;
        };
        if num < 1 {
            continue;
        }
        if !slot_busy(bdir, num) {
            remove_slot_info(bdir, num);
        }
    }
}

/// Remove dead requests from state in memory without disk writes.
pub fn filter_live_state(
    state: &mut QueueState,
    boxes: &BTreeMap<String, BoxConfig>,
    state_dir: &Path,
    real_now: f64,
    qconf: &QueueConfig,
    proc_override: Option<&Path>,
) {
    let mut kept_requests: Vec<Request> = Vec::new();
    let mut busy_ids_cache: HashMap<String, BTreeSet<String>> = HashMap::new();

    for req in state.requests.drain(..) {
        if req.state == "waiting" {
            if !pid_alive(req.pid, Some(req.pid_start), proc_override) {
                continue;
            }
            let hb_age = real_now - req.heartbeat;
            let stopped = matches!(pid_state(req.pid, proc_override), Some('T' | 't'));
            if hb_age > HARD_HEARTBEAT_S
                || (hb_age > (qconf.heartbeat_timeout as f64) && stopped)
            {
                continue;
            }
            kept_requests.push(req);
        } else if req.state == "running" {
            if let Some(ref bname) = req.box_name {
                let ids = busy_ids_cache.entry(bname.clone()).or_insert_with(|| {
                    let slots = boxes.get(bname).map(|b| b.slots).unwrap_or(0);
                    busy_slot_ids(&box_dir(state_dir, bname), slots)
                });
                if ids.contains(&req.id) {
                    kept_requests.push(req);
                }
            }
        } else {
            kept_requests.push(req);
        }
    }

    state.requests = kept_requests;
}

/// Remove dead requests, stale slot info files, and old tombstones.
pub fn cleanup(
    state: &mut QueueState,
    boxes: &BTreeMap<String, BoxConfig>,
    state_dir: &Path,
    now: f64,
    real_now: f64,
    qconf: &QueueConfig,
    proc_override: Option<&Path>,
) -> Vec<Tombstone> {
    let mut new_tombstones: Vec<Tombstone> = Vec::new();
    let mut kept_requests: Vec<Request> = Vec::new();
    let mut lost_requests: Vec<Request> = Vec::new();

    let mut box_names: BTreeSet<String> = boxes.keys().cloned().collect();
    let mut busy_ids_cache: HashMap<String, BTreeSet<String>> = HashMap::new();

    for req in state.requests.drain(..) {
        if req.state == "waiting" {
            if !pid_alive(req.pid, Some(req.pid_start), proc_override) {
                new_tombstones.push(Tombstone::new(req.id, "waiter died", now, EX_REFUSED));
                continue;
            }
            let hb_age = real_now - req.heartbeat;
            let stopped = matches!(pid_state(req.pid, proc_override), Some('T' | 't'));
            if hb_age > HARD_HEARTBEAT_S
                || (hb_age > (qconf.heartbeat_timeout as f64) && stopped)
            {
                new_tombstones.push(Tombstone::new(req.id, "no heartbeat", now, EX_REFUSED));
                continue;
            }
            kept_requests.push(req);
        } else if req.state == "running" {
            if let Some(ref bname) = req.box_name {
                box_names.insert(bname.clone());
                let ids = busy_ids_cache.entry(bname.clone()).or_insert_with(|| {
                    let slots = boxes.get(bname).map(|b| b.slots).unwrap_or(0);
                    busy_slot_ids(&box_dir(state_dir, bname), slots)
                });
                if ids.contains(&req.id) {
                    kept_requests.push(req);
                    continue;
                }
            }
            lost_requests.push(req);
        } else {
            kept_requests.push(req);
        }
    }

    state.requests = kept_requests;

    if !lost_requests.is_empty() {
        let history = History::new(state_dir);
        for req in lost_requests {
            let mut m = Map::new();
            m.insert("id".to_string(), Value::String(req.id));
            m.insert("seq".to_string(), Value::from(req.seq));
            m.insert("agent".to_string(), Value::String(req.agent));
            m.insert("project".to_string(), Value::String(req.project));
            m.insert("label".to_string(), Value::String(req.label));
            m.insert("kind".to_string(), Value::String(req.kind));
            m.insert("slots".to_string(), Value::from(req.slots as u64));
            m.insert(
                "box".to_string(),
                req.box_name.map(Value::String).unwrap_or(Value::Null),
            );
            m.insert("est_s".to_string(), Value::from(req.est_s));
            m.insert("hard_s".to_string(), Value::from(req.hard_s));
            m.insert(
                "start".to_string(),
                req.started
                    .map(|t| Value::String(iso(t)))
                    .unwrap_or(Value::Null),
            );
            m.insert("end".to_string(), Value::String("lost".to_string()));
            m.insert("real_s".to_string(), Value::Null);
            m.insert("rc".to_string(), Value::Null);
            m.insert(
                "reason".to_string(),
                Value::String("job process died".to_string()),
            );
            let _ = history.append(&m);
        }
    }

    for bname in box_names {
        remove_free_slot_infos(&box_dir(state_dir, &bname));
    }

    state.tombstones.extend(new_tombstones.clone());
    let keep_s = qconf.tombstone_keep as f64;
    state.tombstones.retain(|tomb| now - tomb.at <= keep_s);

    new_tombstones
}

fn build_foreign_job(
    box_name: &str,
    infos: &[BTreeMap<String, String>],
    now: f64,
    qconf: &QueueConfig,
) -> RunningJob {
    let info = merge_slot_info(infos);
    let job_id = info
        .get("id")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let agent = info
        .get("agent")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let raw_kind = info.get("kind").map(|s| s.trim()).unwrap_or("");
    let kind = if raw_kind == "shared" || raw_kind == "exclusive" {
        raw_kind.to_string()
    } else {
        "shared".to_string()
    };
    let raw_proj = info.get("project").map(String::as_str).unwrap_or("");
    let raw_cwd = info.get("cwd").map(String::as_str).unwrap_or("");
    let project = project::effective_project(raw_proj, raw_cwd);
    let label = info.get("label").cloned().unwrap_or_default();
    let start = parse_foreign_start(&info, now);

    let (est_s, approximate) = match parse_int_min(info.get("est_s"), 1) {
        Some(v) => (v, false),
        None => (qconf.default_est_shared, true),
    };
    let hard_s = parse_int_min(info.get("hard_s"), 1).unwrap_or_else(|| qconf.hard_s(est_s));
    let allow_io = parse_bool(info.get("allow_io"));

    RunningJob {
        id: job_id,
        agent,
        project,
        kind,
        label,
        box_name: box_name.to_string(),
        slots: infos.len(),
        start,
        est_s,
        hard_s,
        allow_io,
        foreign: true,
        approximate,
    }
}

/// Return RunningJob entries for active queue requests and foreign jobs.
pub fn collect_running(
    state: &QueueState,
    boxes: &BTreeMap<String, BoxConfig>,
    state_dir: &Path,
    now: f64,
    qconf: &QueueConfig,
) -> Vec<RunningJob> {
    let mut jobs = Vec::new();
    let mut running_keys: BTreeSet<(String, String)> = BTreeSet::new();

    for req in state.running() {
        let bname = req.box_name.clone().unwrap_or_default();
        if let Some(ref bn) = req.box_name {
            running_keys.insert((bn.clone(), req.id.clone()));
        }
        let project = project::effective_project(&req.project, &req.cwd);
        jobs.push(RunningJob {
            id: Some(req.id),
            agent: Some(req.agent),
            project,
            kind: req.kind,
            label: req.label,
            box_name: bname,
            slots: req.slots,
            start: req.started.unwrap_or(now),
            est_s: req.est_s,
            hard_s: req.hard_s,
            allow_io: req.allow_io,
            foreign: false,
            approximate: false,
        });
    }

    for (box_name, cfg) in boxes {
        let bdir = box_dir(state_dir, box_name);
        let mut pid_group_idx: HashMap<String, usize> = HashMap::new();
        let mut ordered_groups: Vec<Vec<BTreeMap<String, String>>> = Vec::new();

        for num in slot_numbers(&bdir, cfg.slots) {
            if !slot_busy(&bdir, num) {
                continue;
            }
            let info = read_slot_info(&bdir, num);
            let info_id = info.get("id").map(|s| s.trim()).unwrap_or("");
            if !info_id.is_empty() && running_keys.contains(&(box_name.clone(), info_id.to_string()))
            {
                continue;
            }
            let pid_key = info.get("pid").map(|s| s.trim()).unwrap_or("");
            if !pid_key.is_empty() {
                if let Some(&idx) = pid_group_idx.get(pid_key) {
                    ordered_groups[idx].push(info);
                } else {
                    let idx = ordered_groups.len();
                    pid_group_idx.insert(pid_key.to_string(), idx);
                    ordered_groups.push(vec![info]);
                }
            } else {
                ordered_groups.push(vec![info]);
            }
        }

        for group in ordered_groups {
            jobs.push(build_foreign_job(box_name, &group, now, qconf));
        }
    }

    jobs
}
