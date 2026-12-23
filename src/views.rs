//! Snapshot capture and JSON and text views for the box queue.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;

use serde_json::{Map, Value};

use crate::cleanup::{box_dir, cleanup, collect_running, filter_live_state, slot_numbers};
use crate::clock::{hhmm, iso, real_now, Clock};
use crate::config::{self, BoxConfig, QueueConfig};
use crate::duration::format_duration;
use crate::light::{self, BoxLightStats};
use crate::liveness::{lock_busy, read_slot_info, slot_busy};
use crate::model::{Plan, PlanEntry, QueueState, Request, RunningJob, Target};
use crate::project;
use crate::schedule;
use crate::store::QueueStore;

const QUEUE_HEADERS: [&str; 10] = [
    "id",
    "project",
    "agent",
    "kind",
    "est",
    "target",
    "box (probable)",
    "pos",
    "ETA",
    "latest",
];
const QUEUE_MIN_WIDTHS: [usize; 9] = [4, 8, 5, 9, 4, 8, 14, 3, 13];
const CEIL_EPS: f64 = 1e-9;

/// State and info of one slot on a box.
#[derive(Debug, Clone)]
pub struct SlotView {
    pub n: usize,
    pub busy: bool,
    pub info: BTreeMap<String, String>,
}

/// Consistent view of the boxes, queue state, active jobs, and plan.
#[derive(Debug, Clone)]
pub struct Snapshot {
    pub now: f64,
    pub boxes: BTreeMap<String, BoxConfig>,
    pub qconf: QueueConfig,
    pub state: QueueState,
    pub running: Vec<RunningJob>,
    pub plan: Plan,
    pub slots: BTreeMap<String, Vec<SlotView>>,
    pub light: BTreeMap<String, usize>,
    pub light_stats: BTreeMap<String, BoxLightStats>,
    pub copies: BTreeMap<String, usize>,
}

fn opt_iso_val(value: Option<f64>) -> Value {
    match value {
        None => Value::Null,
        Some(t) => Value::String(iso(t)),
    }
}

fn hhmm_ceil(value: f64) -> String {
    let rounded = ((value - CEIL_EPS) / 60.0).ceil() * 60.0;
    hhmm(rounded)
}

/// Return the rounded time from now to eta.
pub fn rel_duration(eta: f64, now: f64) -> String {
    let rem_s = (eta - now).max(0.0);
    if rem_s < 60.0 {
        return format_duration(rem_s);
    }
    let rounded_s = (rem_s / 60.0).round_ties_even() * 60.0;
    format_duration(rounded_s)
}

fn overrun_seconds(job: &RunningJob, now: f64) -> i64 {
    let diff = now - (job.start + (job.est_s as f64));
    if diff <= 0.0 {
        0
    } else {
        diff as i64
    }
}

fn overrun_text(job: &RunningJob, now: f64) -> String {
    let over_s = overrun_seconds(job, now);
    if over_s == 0 {
        "0m".to_string()
    } else {
        format_duration(over_s as f64)
    }
}

struct BoxRuntime {
    slots: BTreeMap<String, Vec<SlotView>>,
    light: BTreeMap<String, usize>,
    light_stats: BTreeMap<String, BoxLightStats>,
    copies: BTreeMap<String, usize>,
}

fn read_box_runtime(
    boxes: &BTreeMap<String, BoxConfig>,
    state_dir: &Path,
    qconf: &QueueConfig,
    now: f64,
) -> BoxRuntime {
    let mut slots: BTreeMap<String, Vec<SlotView>> = BTreeMap::new();
    let mut light: BTreeMap<String, usize> = BTreeMap::new();
    let mut copies: BTreeMap<String, usize> = BTreeMap::new();

    for (box_name, cfg) in boxes {
        let bdir = box_dir(state_dir, box_name);
        let mut box_slots = Vec::new();
        for num in slot_numbers(&bdir, cfg.slots) {
            let busy = slot_busy(&bdir, num);
            let info = if busy {
                read_slot_info(&bdir, num)
            } else {
                BTreeMap::new()
            };
            box_slots.push(SlotView { n: num, busy, info });
        }
        slots.insert(box_name.clone(), box_slots);

        let light_cnt = (1..=cfg.light_max)
            .filter(|idx| lock_busy(&bdir.join(format!("light.lock.{idx}"))))
            .count();
        light.insert(box_name.clone(), light_cnt);

        let copy_cnt = (1..=qconf.copy_max)
            .filter(|idx| lock_busy(&bdir.join(format!("copy.lock.{idx}"))))
            .count();
        copies.insert(box_name.clone(), copy_cnt);
    }

    let light_stats = light::read_light_stats(state_dir, boxes, qconf, now);

    BoxRuntime {
        slots,
        light,
        light_stats,
        copies,
    }
}

/// Take a consistent queue snapshot under the exclusive queue lock.
pub fn take_snapshot(conf_dir: &Path, state_dir: &Path, clock: &Clock) -> Result<Snapshot, String> {
    let store = QueueStore::new(state_dir);
    let mut locked = store.lock_exclusive()?;

    let now = clock.now();
    let rnow = real_now();
    let boxes = config::load_boxes(conf_dir);
    let qconf = config::load_queue_config(conf_dir);
    let mut state = locked.load();

    cleanup(&mut state, &boxes, state_dir, now, rnow, &qconf, None);
    let running = collect_running(&state, &boxes, state_dir, now, &qconf);
    let waiting = state.waiting();
    let plan = schedule::full_plan(now, &boxes, &running, &waiting, &qconf);

    for (rid, box_name) in &plan.freeze {
        if let Some(frozen_req) = state.find_mut(rid) {
            frozen_req.frozen = true;
            frozen_req.reserved_box = Some(box_name.clone());
        }
    }

    locked.save(&state)?;

    let runtime = read_box_runtime(&boxes, state_dir, &qconf, now);

    Ok(Snapshot {
        now,
        boxes,
        qconf,
        state,
        running,
        plan,
        slots: runtime.slots,
        light: runtime.light,
        light_stats: runtime.light_stats,
        copies: runtime.copies,
    })
}

/// Take a read-only queue snapshot under a shared lock without state writes.
pub fn take_readonly_snapshot(
    conf_dir: &Path,
    state_dir: &Path,
    clock: &Clock,
) -> Result<Snapshot, String> {
    let store = QueueStore::new(state_dir);
    let mut locked = store.lock_shared()?;

    let now = clock.now();
    let rnow = real_now();
    let boxes = config::load_boxes(conf_dir);
    let qconf = config::load_queue_config(conf_dir);
    let mut state = locked.load();

    filter_live_state(&mut state, &boxes, state_dir, rnow, &qconf, None);
    let running = collect_running(&state, &boxes, state_dir, now, &qconf);
    let waiting = state.waiting();
    let plan = schedule::full_plan(now, &boxes, &running, &waiting, &qconf);
    let runtime = read_box_runtime(&boxes, state_dir, &qconf, now);

    Ok(Snapshot {
        now,
        boxes,
        qconf,
        state,
        running,
        plan,
        slots: runtime.slots,
        light: runtime.light,
        light_stats: runtime.light_stats,
        copies: runtime.copies,
    })
}

/// Return (jobs_running, light_running, copies_running, drained) for box_name.
pub fn drain_state(s: &Snapshot, box_name: &str) -> (usize, usize, usize, Option<bool>) {
    let jobs_running = s.running.iter().filter(|j| j.box_name == box_name).count();
    let light_running = *s.light.get(box_name).unwrap_or(&0);
    let copies_running = *s.copies.get(box_name).unwrap_or(&0);
    let drained = match s.boxes.get(box_name) {
        Some(b) if b.mode == "drain" => {
            Some(jobs_running == 0 && light_running == 0 && copies_running == 0)
        }
        _ => None,
    };
    (jobs_running, light_running, copies_running, drained)
}

/// Return the display kind text with the slot count for multi-slot shared jobs.
pub fn kind_label(kind: &str, slots: usize) -> String {
    if kind == "shared" && slots > 1 {
        format!("shared({slots})")
    } else {
        kind.to_string()
    }
}

/// Build the JSON object for one queued or what-if plan entry.
#[allow(clippy::too_many_arguments)]
pub fn entry_json(
    s: &Snapshot,
    req: Option<&Request>,
    entry: &PlanEntry,
    target: &Target,
    kind: &str,
    slots: usize,
    est_s: i64,
    hard_s: i64,
) -> Value {
    let mut out = Map::new();
    out.insert(
        "id".to_string(),
        req.map(|r| Value::String(r.id.clone()))
            .unwrap_or(Value::Null),
    );
    out.insert("position".to_string(), Value::from(entry.position as u64));
    out.insert(
        "agent".to_string(),
        req.map(|r| Value::String(r.agent.clone()))
            .unwrap_or(Value::Null),
    );
    out.insert(
        "project".to_string(),
        req.map(|r| Value::String(project::effective_project(&r.project, &r.cwd)))
            .unwrap_or(Value::Null),
    );
    out.insert(
        "label".to_string(),
        req.map(|r| Value::String(r.label.clone()))
            .unwrap_or(Value::Null),
    );
    out.insert("kind".to_string(), Value::String(kind.to_string()));
    let slots_val = if kind == "shared" {
        Value::from(slots.max(1) as u64)
    } else if let Some(bname) = entry.box_name.as_deref() {
        s.boxes
            .get(bname)
            .map(|b| Value::from(b.slots as u64))
            .unwrap_or(Value::Null)
    } else {
        Value::Null
    };
    out.insert("slots".to_string(), slots_val);
    out.insert("est_s".to_string(), Value::from(est_s));
    out.insert("hard_s".to_string(), Value::from(hard_s));
    out.insert("target".to_string(), target.to_json());
    out.insert("pinned".to_string(), Value::Bool(target.pinned()));
    out.insert(
        "probable_box".to_string(),
        entry
            .box_name
            .as_ref()
            .map(|b| Value::String(b.clone()))
            .unwrap_or(Value::Null),
    );
    out.insert(
        "position_on_box".to_string(),
        Value::from(entry.position_on_box as u64),
    );
    out.insert("eta".to_string(), opt_iso_val(entry.eta));
    out.insert("eta_latest".to_string(), opt_iso_val(entry.eta_latest));
    out.insert("eta_end".to_string(), opt_iso_val(entry.eta_end));
    out.insert("eta_known".to_string(), Value::Bool(entry.eta.is_some()));
    out.insert("approximate".to_string(), Value::Bool(entry.approximate));
    out.insert(
        "blocked_reason".to_string(),
        entry
            .reason
            .as_ref()
            .map(|r| Value::String(r.clone()))
            .unwrap_or(Value::Null),
    );
    out.insert(
        "poll_after_s".to_string(),
        Value::from(schedule::poll_after(entry.eta, s.now)),
    );
    out.insert(
        "submitted".to_string(),
        req.map(|r| Value::String(iso(r.submitted)))
            .unwrap_or(Value::Null),
    );
    out.insert(
        "wait_until".to_string(),
        req.and_then(|r| r.wait_until)
            .map(|t| Value::String(iso(t)))
            .unwrap_or(Value::Null),
    );
    Value::Object(out)
}

/// Build the full D5.4 JSON object for a snapshot.
pub fn queue_json(s: &Snapshot) -> Value {
    let mut boxes_out: Vec<Value> = Vec::new();
    for (box_name, box_cfg) in &s.boxes {
        let box_running: Vec<&RunningJob> = s
            .running
            .iter()
            .filter(|j| &j.box_name == box_name)
            .collect();
        let busy_slots: usize = if let Some(svs) = s.slots.get(box_name) {
            svs.iter().filter(|sv| sv.busy).count()
        } else {
            box_running.iter().map(|j| j.slots).sum()
        };
        let slots_free = box_cfg.slots.saturating_sub(busy_slots);

        let mut running_out: Vec<Value> = Vec::new();
        for job in &box_running {
            let pend = schedule::planned_end(job, s.now, &s.qconf);
            let mut jmap = Map::new();
            jmap.insert(
                "id".to_string(),
                job.id
                    .as_ref()
                    .map(|x| Value::String(x.clone()))
                    .unwrap_or(Value::Null),
            );
            jmap.insert(
                "agent".to_string(),
                job.agent
                    .as_ref()
                    .map(|x| Value::String(x.clone()))
                    .unwrap_or(Value::Null),
            );
            jmap.insert("project".to_string(), Value::String(job.project.clone()));
            jmap.insert("kind".to_string(), Value::String(job.kind.clone()));
            jmap.insert("label".to_string(), Value::String(job.label.clone()));
            jmap.insert("slots".to_string(), Value::from(job.slots as u64));
            jmap.insert("started".to_string(), Value::String(iso(job.start)));
            jmap.insert("est_s".to_string(), Value::from(job.est_s));
            jmap.insert("hard_s".to_string(), Value::from(job.hard_s));
            jmap.insert("planned_end".to_string(), Value::String(iso(pend)));
            jmap.insert(
                "overrun_s".to_string(),
                Value::from(overrun_seconds(job, s.now)),
            );
            jmap.insert("foreign".to_string(), Value::Bool(job.foreign));
            jmap.insert("approximate".to_string(), Value::Bool(job.approximate));
            running_out.push(Value::Object(jmap));
        }

        let (jobs_running, light_running, copies_running, drained) = drain_state(s, box_name);
        let mut bmap = Map::new();
        bmap.insert("name".to_string(), Value::String(box_cfg.name.clone()));
        bmap.insert("class".to_string(), Value::String(box_cfg.cls.clone()));
        bmap.insert(
            "tags".to_string(),
            Value::Array(
                box_cfg
                    .tags
                    .iter()
                    .cloned()
                    .map(Value::String)
                    .collect(),
            ),
        );
        bmap.insert("os".to_string(), Value::String(box_cfg.os.clone()));
        bmap.insert(
            "arch".to_string(),
            if box_cfg.arch.is_empty() {
                Value::Null
            } else {
                Value::String(box_cfg.arch.clone())
            },
        );
        bmap.insert(
            "mem_gb".to_string(),
            box_cfg.total_mem_gb().map(Value::from).unwrap_or(Value::Null),
        );
        bmap.insert(
            "threads".to_string(),
            box_cfg
                .total_threads()
                .map(|n| Value::from(n as u64))
                .unwrap_or(Value::Null),
        );
        bmap.insert(
            "slot_threads".to_string(),
            box_cfg
                .effective_slot_threads()
                .map(|n| Value::from(n as u64))
                .unwrap_or(Value::Null),
        );
        bmap.insert(
            "slot_mem_gb".to_string(),
            box_cfg
                .effective_slot_mem_gb()
                .map(Value::from)
                .unwrap_or(Value::Null),
        );
        let gpus_val = match &box_cfg.gpus {
            None => Value::Null,
            Some(list) => Value::Array(
                list.iter()
                    .enumerate()
                    .map(|(idx, g)| {
                        let mut gmap = Map::new();
                        gmap.insert("index".to_string(), Value::from(idx as u64));
                        gmap.insert("type".to_string(), Value::String(g.kind.clone()));
                        let mem_val = match g.mem_mb {
                            None => Value::Null,
                            Some(mb) if mb.is_multiple_of(1024) => Value::from(mb / 1024),
                            Some(mb) => Value::from((mb as f64) / 1024.0),
                        };
                        gmap.insert("mem_gb".to_string(), mem_val);
                        Value::Object(gmap)
                    })
                    .collect(),
            ),
        };
        bmap.insert("gpus".to_string(), gpus_val);
        bmap.insert("mode".to_string(), Value::String(box_cfg.mode.clone()));
        bmap.insert("mode_until".to_string(), opt_iso_val(box_cfg.mode_until));
        bmap.insert(
            "mode_note".to_string(),
            Value::String(box_cfg.mode_note.clone()),
        );
        bmap.insert("slots".to_string(), Value::from(box_cfg.slots as u64));
        bmap.insert("slots_free".to_string(), Value::from(slots_free as u64));
        bmap.insert(
            "perf_epoch".to_string(),
            Value::String(box_cfg.perf_epoch.clone()),
        );
        bmap.insert(
            "jobs_running".to_string(),
            Value::from(jobs_running as u64),
        );
        bmap.insert(
            "light_running".to_string(),
            Value::from(light_running as u64),
        );
        bmap.insert(
            "copies_running".to_string(),
            Value::from(copies_running as u64),
        );
        bmap.insert(
            "drained".to_string(),
            drained.map(Value::Bool).unwrap_or(Value::Null),
        );
        bmap.insert("running".to_string(), Value::Array(running_out));
        boxes_out.push(Value::Object(bmap));
    }

    let waiting = s.state.waiting();
    let waiting_by_id: HashMap<&str, &Request> =
        waiting.iter().map(|r| (r.id.as_str(), r)).collect();
    let mut queue_out: Vec<Value> = Vec::new();
    for req_id in &s.plan.order {
        let Some(&req) = waiting_by_id.get(req_id.as_str()) else {
            continue;
        };
        let Some(entry) = s.plan.entries.get(req_id) else {
            continue;
        };
        queue_out.push(entry_json(
            s,
            Some(req),
            entry,
            &req.target,
            &req.kind,
            req.slots,
            req.est_s,
            req.hard_s,
        ));
    }

    let mut root = Map::new();
    root.insert("version".to_string(), Value::from(1));
    root.insert("now".to_string(), Value::String(iso(s.now)));
    root.insert("boxes".to_string(), Value::Array(boxes_out));
    root.insert("queue".to_string(), Value::Array(queue_out));
    Value::Object(root)
}

fn format_box_header(box_cfg: &BoxConfig, now: f64) -> String {
    let mut parts = vec![
        format!("{}: mode={}", box_cfg.name, box_cfg.mode),
        format!("slots={}", box_cfg.slots),
        format!("class={}", box_cfg.cls),
    ];
    if !box_cfg.tags.is_empty() {
        parts.push(format!("tags={}", box_cfg.tags.join(",")));
    }
    parts.push(box_cfg.facts_text());
    if box_cfg.gpus.as_ref().is_some_and(Vec::is_empty) {
        parts.push("gpus=none".to_string());
    }
    if !box_cfg.perf_epoch.is_empty() {
        parts.push(format!("epoch={}", box_cfg.perf_epoch));
    }
    if let Some(until) = box_cfg.mode_until {
        parts.push(format!("until={}", hhmm(until)));
    }
    if !box_cfg.mode_note.is_empty() {
        parts.push(format!("note='{}'", box_cfg.mode_note));
    }
    if let Some(until) = box_cfg.mode_until {
        if until <= now {
            parts.push("(owner time passed)".to_string());
        }
    }
    parts.join(" ")
}

pub(crate) fn format_slot_range(nums: &[usize]) -> String {
    let mut ordered = nums.to_vec();
    ordered.sort_unstable();
    if ordered.len() == 1 {
        return format!("slot {}", ordered[0]);
    }
    let first = ordered[0];
    let last = *ordered.last().unwrap();
    if ordered.len() == last - first + 1 && ordered.iter().enumerate().all(|(i, &n)| n == first + i)
    {
        return format!("slots {first}-{last}");
    }
    let joined = ordered
        .iter()
        .map(usize::to_string)
        .collect::<Vec<_>>()
        .join(",");
    format!("slots {joined}")
}

fn merge_infos(views: &[&SlotView]) -> BTreeMap<String, String> {
    let mut merged = BTreeMap::new();
    for view in views {
        for (k, v) in &view.info {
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

pub(crate) type SlotRow<'a> = (Vec<usize>, Option<&'a RunningJob>, BTreeMap<String, String>, bool);

pub(crate) fn match_box_slots<'a>(
    slot_views: &'a [SlotView],
    box_jobs: &'a [&'a RunningJob],
) -> Vec<SlotRow<'a>> {
    let mut rows: Vec<SlotRow<'a>> = Vec::new();
    let mut used_job_idx: BTreeSet<usize> = BTreeSet::new();
    let mut id_groups: BTreeMap<usize, Vec<&SlotView>> = BTreeMap::new();
    let mut unmatched_busy: Vec<&SlotView> = Vec::new();

    let mut jobs_by_id: HashMap<&str, usize> = HashMap::new();
    for (idx, job) in box_jobs.iter().enumerate() {
        if let Some(ref jid) = job.id {
            jobs_by_id.entry(jid.as_str()).or_insert(idx);
        }
    }

    let mut sorted_views: Vec<&SlotView> = slot_views.iter().collect();
    sorted_views.sort_by_key(|sv| sv.n);

    for sv in sorted_views {
        if !sv.busy {
            rows.push((vec![sv.n], None, BTreeMap::new(), false));
            continue;
        }
        let info_id = sv.info.get("id").map(|s| s.trim()).unwrap_or("");
        if !info_id.is_empty() {
            if let Some(&jidx) = jobs_by_id.get(info_id) {
                used_job_idx.insert(jidx);
                id_groups.entry(jidx).or_default().push(sv);
                continue;
            }
        }
        unmatched_busy.push(sv);
    }

    for (jidx, views) in id_groups {
        let nums: Vec<usize> = views.iter().map(|sv| sv.n).collect();
        rows.push((nums, Some(box_jobs[jidx]), merge_infos(&views), true));
    }

    let mut rem_jobs: Vec<(usize, &RunningJob)> = box_jobs
        .iter()
        .enumerate()
        .filter(|(idx, _)| !used_job_idx.contains(idx))
        .map(|(idx, &job)| (idx, job))
        .collect();

    if !unmatched_busy.is_empty() {
        let mut pid_groups: HashMap<String, usize> = HashMap::new();
        let mut ordered_groups: Vec<Vec<&SlotView>> = Vec::new();
        let mut has_pid_info = false;

        for sv in &unmatched_busy {
            let pid_key = sv.info.get("pid").map(|s| s.trim()).unwrap_or("");
            if !pid_key.is_empty() {
                has_pid_info = true;
                if let Some(&gidx) = pid_groups.get(pid_key) {
                    ordered_groups[gidx].push(sv);
                } else {
                    let gidx = ordered_groups.len();
                    pid_groups.insert(pid_key.to_string(), gidx);
                    ordered_groups.push(vec![sv]);
                }
            } else {
                ordered_groups.push(vec![sv]);
            }
        }

        if !has_pid_info && rem_jobs.len() == 1 && rem_jobs[0].1.slots == unmatched_busy.len() {
            let (_, job) = rem_jobs.remove(0);
            let nums: Vec<usize> = unmatched_busy.iter().map(|sv| sv.n).collect();
            rows.push((nums, Some(job), merge_infos(&unmatched_busy), true));
        } else {
            for group in ordered_groups {
                let job_match = if rem_jobs.is_empty() {
                    None
                } else {
                    let pick = rem_jobs
                        .iter()
                        .position(|(_, cand)| cand.foreign && cand.slots == group.len())
                        .or_else(|| {
                            rem_jobs
                                .iter()
                                .position(|(_, cand)| cand.slots == group.len())
                        })
                        .unwrap_or(0);
                    Some(rem_jobs.remove(pick).1)
                };
                let nums: Vec<usize> = group.iter().map(|sv| sv.n).collect();
                rows.push((nums, job_match, merge_infos(&group), true));
            }
        }
    }

    rows.sort_by_key(|item| *item.0.iter().min().unwrap_or(&0));
    rows
}

fn format_job_status_line(
    nums: &[usize],
    job: Option<&RunningJob>,
    info: &BTreeMap<String, String>,
    now: f64,
    qconf: &QueueConfig,
) -> String {
    let prefix = format!("  {}:", format_slot_range(nums));
    let Some(job) = job else {
        return format!("{prefix} busy");
    };

    let pend = schedule::planned_end(job, now, qconf);
    let tilde = if job.approximate { "~" } else { "" };
    let est_end = job.start + (job.est_s as f64);
    let end_part = if now >= est_end {
        let over = overrun_text(job, now);
        format!("(over estimate by {over}; ends {tilde}{})", hhmm(pend))
    } else {
        format!("(ends {tilde}{})", hhmm(pend))
    };

    let proj_disp = project::truncate_project(&job.project, project::PROJECT_DISPLAY_MAX);
    let mut parts: Vec<String> = Vec::new();
    if let Some(ref jid) = job.id {
        if !proj_disp.is_empty() {
            parts.push(format!("{proj_disp} ({jid})"));
        } else {
            parts.push(jid.clone());
        }
        if let Some(ref ag) = job.agent {
            parts.push(format!("agent={ag}"));
        }
    } else {
        if !proj_disp.is_empty() {
            parts.push(format!("{proj_disp} (legacy job)"));
        } else {
            parts.push("legacy job".to_string());
        }
        if let Some(pid_text) = info.get("pid").map(|s| s.trim()).filter(|s| !s.is_empty()) {
            parts.push(format!("pid={pid_text}"));
        }
    }
    parts.push(kind_label(&job.kind, job.slots));
    if !job.label.is_empty() {
        parts.push(format!("label='{}'", job.label));
    }
    parts.push(format!("since {}", hhmm(job.start)));
    if !job.approximate {
        parts.push(format!("est {}", format_duration(job.est_s as f64)));
    }
    parts.push(end_part);

    format!("{prefix} {}", parts.join(" "))
}

fn format_status_eta(entry: &PlanEntry, show_reason_with_eta: bool) -> String {
    let Some(eta) = entry.eta else {
        if let Some(ref reason) = entry.reason {
            if !reason.is_empty() {
                return format!("ETA unknown ({reason})");
            }
        }
        return "ETA unknown".to_string();
    };
    let tilde = if entry.approximate { "~" } else { "" };
    let base = format!("ETA {tilde}{}", hhmm(eta));
    if show_reason_with_eta {
        if let Some(ref reason) = entry.reason {
            if !reason.is_empty() {
                return format!("{base} ({reason})");
            }
        }
    }
    base
}

/// Format the D5.2 human status view for all boxes or selected boxes.
pub fn status_text(s: &Snapshot, only: Option<&[String]>) -> String {
    let box_names: Vec<String> = match only {
        None => s.boxes.keys().cloned().collect(),
        Some(list) => list
            .iter()
            .filter(|name| s.boxes.contains_key(*name))
            .cloned()
            .collect(),
    };
    let selected_set: BTreeSet<&str> = box_names.iter().map(String::as_str).collect();

    let waiting = s.state.waiting();
    let waiting_by_id: HashMap<&str, &Request> =
        waiting.iter().map(|r| (r.id.as_str(), r)).collect();
    let mut per_box_queue: HashMap<String, Vec<(&Request, &PlanEntry)>> = box_names
        .iter()
        .map(|name| (name.clone(), Vec::new()))
        .collect();
    let mut unplaced: Vec<(&Request, &PlanEntry)> = Vec::new();

    for req_id in &s.plan.order {
        let Some(&req) = waiting_by_id.get(req_id.as_str()) else {
            continue;
        };
        let Some(entry) = s.plan.entries.get(req_id) else {
            continue;
        };
        if let Some(ref bname) = entry.box_name {
            if let Some(list) = per_box_queue.get_mut(bname) {
                list.push((req, entry));
            }
        } else if only.is_none() {
            unplaced.push((req, entry));
        } else {
            let cands = config::request_candidates(&req.target, &req.kind, req.slots, &s.boxes);
            if cands.iter().any(|c| selected_set.contains(c.as_str())) {
                unplaced.push((req, entry));
            }
        }
    }

    let mut lines: Vec<String> = Vec::new();
    for box_name in &box_names {
        let box_cfg = &s.boxes[box_name];
        lines.push(format_box_header(box_cfg, s.now));

        let (jobs_running, light_running, copies_running, drained) = drain_state(s, box_name);
        if drained == Some(true) {
            lines.push(
                "  drain: drained (idle); no job runs; the maintenance can start".to_string(),
            );
        } else if drained == Some(false) {
            lines.push(format!(
                "  drain: not drained (jobs {jobs_running}, light {light_running}, copies {copies_running}); new jobs are refused"
            ));
        }

        let fallback_slots: Vec<SlotView>;
        let slot_views: &[SlotView] = if let Some(svs) = s.slots.get(box_name) {
            svs.as_slice()
        } else {
            fallback_slots = (1..=box_cfg.slots)
                .map(|n| SlotView {
                    n,
                    busy: false,
                    info: BTreeMap::new(),
                })
                .collect();
            fallback_slots.as_slice()
        };
        let box_jobs: Vec<&RunningJob> = s
            .running
            .iter()
            .filter(|j| &j.box_name == box_name)
            .collect();
        let matched = match_box_slots(slot_views, &box_jobs);

        let mut any_busy = false;
        for (nums, job, info, busy) in matched {
            if !busy {
                lines.push(format!("  {}: free", format_slot_range(&nums)));
            } else {
                any_busy = true;
                lines.push(format_job_status_line(&nums, job, &info, s.now, &s.qconf));
            }
        }

        let mut box_queue = per_box_queue.remove(box_name).unwrap_or_default();
        box_queue.sort_by_key(|(_, entry)| entry.position_on_box);

        if !any_busy && box_queue.is_empty() {
            lines.push("  no job runs".to_string());
        }

        if box_queue.is_empty() {
            lines.push("  queue: (empty)".to_string());
        } else {
            let mut qrows: Vec<(String, String)> = Vec::new();
            for (req, entry) in box_queue {
                let tgt = if req.target.pinned() {
                    "(pinned)".to_string()
                } else {
                    format!("({})", req.target.text())
                };
                let proj_disp = project::truncate_project(
                    &project::effective_project(&req.project, &req.cwd),
                    project::PROJECT_DISPLAY_MAX,
                );
                let id_disp = if !proj_disp.is_empty() {
                    format!("{proj_disp} ({})", req.id)
                } else {
                    req.id.clone()
                };
                let left = format!(
                    "{}) {} {} {} {} {tgt}",
                    entry.position_on_box,
                    id_disp,
                    req.agent,
                    kind_label(&req.kind, req.slots),
                    format_duration(req.est_s as f64)
                );
                let right = format_status_eta(entry, false);
                qrows.push((left, right));
            }
            let width = qrows.iter().map(|(l, _)| l.chars().count()).max().unwrap_or(0);
            for (idx, (left, right)) in qrows.into_iter().enumerate() {
                let lead = if idx == 0 { "  queue: " } else { "         " };
                lines.push(format!("{lead}{left:<width$}  {right}"));
            }
        }
    }

    if !unplaced.is_empty() {
        lines.push("unplaced:".to_string());
        let mut urows: Vec<(String, String)> = Vec::new();
        for (req, entry) in unplaced {
            let proj_disp = project::truncate_project(
                &project::effective_project(&req.project, &req.cwd),
                project::PROJECT_DISPLAY_MAX,
            );
            let id_disp = if !proj_disp.is_empty() {
                format!("{proj_disp} ({})", req.id)
            } else {
                req.id.clone()
            };
            let left = format!(
                "{} {} {} {} ({})",
                id_disp,
                req.agent,
                kind_label(&req.kind, req.slots),
                format_duration(req.est_s as f64),
                req.target.text()
            );
            let right = format_status_eta(entry, true);
            urows.push((left, right));
        }
        let width = urows.iter().map(|(l, _)| l.chars().count()).max().unwrap_or(0);
        for (left, right) in urows {
            lines.push(format!("  {left:<width$}  {right}"));
        }
    }

    lines.join("\n")
}

fn format_queue_eta_cell(entry: &PlanEntry, now: f64) -> String {
    let Some(eta) = entry.eta else {
        if let Some(ref reason) = entry.reason {
            if !reason.is_empty() {
                return format!("unknown ({reason})");
            }
        }
        return "unknown".to_string();
    };
    let tilde = if entry.approximate { "~" } else { "" };
    let rel = rel_duration(eta, now);
    if let Some(ref reason) = entry.reason {
        if !reason.is_empty() {
            return format!("{tilde}{} ({rel}; {reason})", hhmm(eta));
        }
    }
    format!("{tilde}{} ({rel})", hhmm(eta))
}

fn format_running_queue_line(job: &RunningJob, now: f64, qconf: &QueueConfig) -> String {
    let pend = schedule::planned_end(job, now, qconf);
    let tilde = if job.approximate { "~" } else { "" };
    let est_end = job.start + (job.est_s as f64);

    let proj_disp = project::truncate_project(&job.project, project::PROJECT_DISPLAY_MAX);
    let mut parts: Vec<String> = Vec::new();
    if let Some(ref jid) = job.id {
        if !proj_disp.is_empty() {
            parts.push(format!("{proj_disp} ({jid})"));
        } else {
            parts.push(jid.clone());
        }
        if let Some(ref ag) = job.agent {
            parts.push(ag.clone());
        }
    } else if !proj_disp.is_empty() {
        parts.push(format!("{proj_disp} (legacy job)"));
    } else {
        parts.push("legacy job".to_string());
    }
    parts.push(kind_label(&job.kind, job.slots));
    parts.push(job.box_name.clone());
    parts.push(format!("since {}", hhmm(job.start)));
    if !job.approximate {
        parts.push(format!("est {}", format_duration(job.est_s as f64)));
    }
    if now >= est_end {
        let over = overrun_text(job, now);
        parts.push(format!(
            "ends {tilde}{} (over estimate by {over})",
            hhmm(pend)
        ));
    } else {
        parts.push(format!("ends {tilde}{}", hhmm(pend)));
    }
    format!("  {}", parts.join(" "))
}

/// Format the queue table and active job list for a snapshot.
pub fn queue_text(s: &Snapshot) -> String {
    let waiting = s.state.waiting();
    let waiting_by_id: HashMap<&str, &Request> =
        waiting.iter().map(|r| (r.id.as_str(), r)).collect();
    let mut rows: Vec<[String; 10]> = Vec::new();

    for req_id in &s.plan.order {
        let Some(&req) = waiting_by_id.get(req_id.as_str()) else {
            continue;
        };
        let Some(entry) = s.plan.entries.get(req_id) else {
            continue;
        };
        let proj_disp = project::truncate_project(
            &project::effective_project(&req.project, &req.cwd),
            project::PROJECT_DISPLAY_MAX,
        );
        let proj_cell = if proj_disp.is_empty() {
            "-".to_string()
        } else {
            proj_disp
        };
        let box_cell = entry.box_name.clone().unwrap_or_else(|| "-".to_string());
        let eta_cell = format_queue_eta_cell(entry, s.now);
        let latest_cell = entry
            .eta_latest
            .map(hhmm_ceil)
            .unwrap_or_else(|| "-".to_string());
        rows.push([
            req.id.clone(),
            proj_cell,
            req.agent.clone(),
            kind_label(&req.kind, req.slots),
            format_duration(req.est_s as f64),
            req.target.text(),
            box_cell,
            entry.position.to_string(),
            eta_cell,
            latest_cell,
        ]);
    }

    let mut lines: Vec<String> = Vec::new();
    if rows.is_empty() {
        lines.push("queue: (empty)".to_string());
    } else {
        let header_row: [String; 10] = QUEUE_HEADERS.map(str::to_string);
        let mut all_rows: Vec<[String; 10]> = Vec::with_capacity(rows.len() + 1);
        all_rows.push(header_row);
        all_rows.extend(rows);

        let mut widths = [0usize; 9];
        for col in 0..9 {
            let max_cell = all_rows
                .iter()
                .map(|r| r[col].chars().count())
                .max()
                .unwrap_or(0);
            widths[col] = QUEUE_MIN_WIDTHS[col].max(max_cell);
        }
        for row in all_rows {
            let mut padded: Vec<String> = Vec::with_capacity(10);
            for col in 0..9 {
                let w = widths[col];
                padded.push(format!("{:<w$}", row[col]));
            }
            padded.push(row[9].clone());
            lines.push(padded.join("  "));
        }
    }

    if s.running.is_empty() {
        lines.push("running: (none)".to_string());
    } else {
        lines.push("running:".to_string());
        for job in &s.running {
            lines.push(format_running_queue_line(job, s.now, &s.qconf));
        }
    }

    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_box_header_with_and_without_facts() {
        let mut w1 = BoxConfig::default_for("worker-01");
        w1.mode = "shared".to_string();
        w1.slots = 2;
        w1.cls = "worker".to_string();
        w1.tags = vec!["gpu".to_string()];
        w1.os = "linux".to_string();
        w1.arch = "x86_64".to_string();
        w1.mem_gb = Some(64);
        w1.slot_threads = Some(8);
        w1.slot_mem_gb = Some(32);
        w1.perf_epoch = "2026-12-13b".to_string();
        assert_eq!(
            format_box_header(&w1, 1000.0),
            "worker-01: mode=shared slots=2 class=worker tags=gpu os=linux arch=x86_64 mem=64G slot=8t/32G epoch=2026-12-13b"
        );

        let mut mac = BoxConfig::default_for("macos-01");
        mac.mode = "shared".to_string();
        mac.slots = 2;
        mac.cls = "macos".to_string();
        mac.os = "darwin".to_string();
        assert_eq!(
            format_box_header(&mac, 1000.0),
            "macos-01: mode=shared slots=2 class=macos os=darwin"
        );

        let w2 = BoxConfig::default_for("worker-02");
        assert_eq!(
            format_box_header(&w2, 1000.0),
            "worker-02: mode=off slots=2 class=worker-02 os=linux"
        );
    }

    #[test]
    fn test_format_box_header_gpus() {
        let mut with_gpus = BoxConfig::default_for("worker-01");
        with_gpus.mode = "shared".to_string();
        with_gpus.slots = 2;
        with_gpus.cls = "worker".to_string();
        with_gpus.gpus = Some(config::parse_gpus("amd:16g,nvidia:24g").unwrap());
        with_gpus.perf_epoch = "2026-12-22".to_string();
        assert_eq!(
            format_box_header(&with_gpus, 1000.0),
            "worker-01: mode=shared slots=2 class=worker os=linux gpus=amd:16g,nvidia:24g epoch=2026-12-22"
        );

        let mut no_gpus = BoxConfig::default_for("worker-02");
        no_gpus.mode = "shared".to_string();
        no_gpus.slots = 2;
        no_gpus.cls = "worker".to_string();
        no_gpus.gpus = Some(Vec::new());
        no_gpus.perf_epoch = "2026-12-22".to_string();
        assert_eq!(
            format_box_header(&no_gpus, 1000.0),
            "worker-02: mode=shared slots=2 class=worker os=linux gpus=none epoch=2026-12-22"
        );

        let mut unknown = BoxConfig::default_for("workstation");
        unknown.mode = "shared".to_string();
        unknown.slots = 2;
        unknown.cls = "workstation".to_string();
        unknown.gpus = None;
        assert_eq!(
            format_box_header(&unknown, 1000.0),
            "workstation: mode=shared slots=2 class=workstation os=linux"
        );
    }

    #[test]
    fn test_queue_json_box_facts() {
        let mut w1 = BoxConfig::default_for("worker-01");
        w1.mode = "shared".to_string();
        w1.slots = 2;
        w1.cls = "worker".to_string();
        w1.os = "linux".to_string();
        w1.arch = "x86_64".to_string();
        w1.threads = Some(16);
        w1.mem_gb = Some(64);
        w1.slot_threads = Some(8);
        w1.slot_mem_gb = Some(32);

        let w2 = BoxConfig::default_for("worker-02");

        let mut boxes = BTreeMap::new();
        boxes.insert("worker-01".to_string(), w1);
        boxes.insert("worker-02".to_string(), w2);

        let snap = Snapshot {
            now: 1_700_000_000.0,
            boxes,
            qconf: QueueConfig::default(),
            state: QueueState::default(),
            running: Vec::new(),
            plan: Plan::default(),
            slots: BTreeMap::new(),
            light: BTreeMap::new(),
            light_stats: BTreeMap::new(),
            copies: BTreeMap::new(),
        };

        let val = queue_json(&snap);
        assert_eq!(val["version"], 1);
        let box_arr = val["boxes"].as_array().unwrap();
        assert_eq!(box_arr.len(), 2);

        let b1 = &box_arr[0];
        assert_eq!(b1["name"], "worker-01");
        assert_eq!(b1["os"], "linux");
        assert_eq!(b1["arch"], "x86_64");
        assert_eq!(b1["mem_gb"], 64);
        assert_eq!(b1["threads"], 16);
        assert_eq!(b1["slot_threads"], 8);
        assert_eq!(b1["slot_mem_gb"], 32);

        let b2 = &box_arr[1];
        assert_eq!(b2["name"], "worker-02");
        assert_eq!(b2["os"], "linux");
        assert!(b2["arch"].is_null());
        assert!(b2["mem_gb"].is_null());
        assert!(b2["threads"].is_null());
        assert!(b2["slot_threads"].is_null());
        assert!(b2["slot_mem_gb"].is_null());
        assert!(b2["gpus"].is_null());
    }

    #[test]
    fn test_queue_json_box_gpus() {
        let mut w1 = BoxConfig::default_for("worker-01");
        w1.gpus = Some(config::parse_gpus("amd:16g,nvidia:1536m,intel").unwrap());

        let mut w2 = BoxConfig::default_for("worker-02");
        w2.gpus = Some(Vec::new());

        let ws = BoxConfig::default_for("workstation");

        let mut boxes = BTreeMap::new();
        boxes.insert("worker-01".to_string(), w1);
        boxes.insert("worker-02".to_string(), w2);
        boxes.insert("workstation".to_string(), ws);

        let snap = Snapshot {
            now: 1_700_000_000.0,
            boxes,
            qconf: QueueConfig::default(),
            state: QueueState::default(),
            running: Vec::new(),
            plan: Plan::default(),
            slots: BTreeMap::new(),
            light: BTreeMap::new(),
            light_stats: BTreeMap::new(),
            copies: BTreeMap::new(),
        };

        let val = queue_json(&snap);
        let box_arr = val["boxes"].as_array().unwrap();
        assert_eq!(box_arr.len(), 3);

        assert_eq!(box_arr[0]["name"], "worker-01");
        assert_eq!(
            box_arr[0]["gpus"],
            serde_json::json!([
                {"index": 0, "type": "amd", "mem_gb": 16},
                {"index": 1, "type": "nvidia", "mem_gb": 1.5},
                {"index": 2, "type": "intel", "mem_gb": null}
            ])
        );

        assert_eq!(box_arr[1]["name"], "worker-02");
        assert_eq!(box_arr[1]["gpus"], serde_json::json!([]));

        assert_eq!(box_arr[2]["name"], "workstation");
        assert!(box_arr[2]["gpus"].is_null());
    }
}
