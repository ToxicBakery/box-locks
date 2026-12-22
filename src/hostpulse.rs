//! Hostpulse plugin payload builder and atomic pusher for box-locks.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

use crate::config::{BoxConfig, QueueConfig};
use crate::light::{BoxLightStats, LIGHT_STATS_WINDOW_S};
use crate::model::{PlanEntry, Request, RunningJob};
use crate::project;
use crate::remote::shlex_quote;
use crate::schedule;
use crate::views::{self, SlotView, Snapshot};

/// Tag name used by hostpulse agents and the hostpulse watcher plugin.
pub const PLUGIN_TAG: &str = "box-locks";
/// Drop-in JSON file name read by hostpulse-agent --plugin-data-dir.
pub const DATA_FILE_NAME: &str = "box-locks.json";
/// Maximum compact JSON payload length accepted by hostpulse.
pub const MAX_PAYLOAD_BYTES: usize = 4096;

const MAX_NEXT_QUEUE: usize = 5;
const REMOTE_WRITE_SCRIPT: &str = "\
dir=$1; \
mkdir -p \"$dir\" && \
tmp=\"$dir/.box-locks.json.$$.tmp\" && \
trap 'rm -f \"$tmp\"' EXIT HUP INT TERM && \
cat > \"$tmp\" && \
chmod 0644 \"$tmp\" && \
mv -f \"$tmp\" \"$dir/box-locks.json\" && \
trap - EXIT HUP INT TERM";

static LOCAL_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Delivery target for one box payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushTarget {
    pub box_name: String,
    pub data_dir: String,
    pub local: bool,
    pub ssh_host: String,
}

/// Outcome of one box payload push attempt.
#[derive(Debug, Clone)]
pub struct PushOutcome {
    pub box_name: String,
    pub data_dir: String,
    pub local: bool,
    pub bytes: usize,
    pub error: Option<String>,
}

fn sec_to_ms(value: f64) -> i64 {
    (value.round() as i64).saturating_mul(1000)
}

/// Return true when box_cfg writes directly to the local host filesystem.
pub fn is_local_box(box_cfg: &BoxConfig, qconf: &QueueConfig) -> bool {
    box_cfg.transport == "local"
        || (!qconf.local_box.is_empty() && box_cfg.name == qconf.local_box)
}

fn build_slot_entry(
    slot_id: usize,
    busy: bool,
    job: Option<&RunningJob>,
    info: &BTreeMap<String, String>,
    snap: &Snapshot,
) -> Value {
    let mut obj = Map::new();
    obj.insert("id".to_string(), Value::from(slot_id as u64));
    if !busy {
        obj.insert("state".to_string(), Value::String("free".to_string()));
        return Value::Object(obj);
    }

    obj.insert("state".to_string(), Value::String("busy".to_string()));

    let Some(job) = job else {
        obj.insert("kind".to_string(), Value::String("legacy".to_string()));
        let legacy_proj = project::effective_project(
            info.get("project").map(String::as_str).unwrap_or(""),
            info.get("cwd").map(String::as_str).unwrap_or(""),
        );
        if !legacy_proj.is_empty() {
            obj.insert("project".to_string(), Value::String(legacy_proj));
        }
        if let Some(pid) = info.get("pid").map(|s| s.trim()).filter(|s| !s.is_empty()) {
            obj.insert("label".to_string(), Value::String(format!("pid {pid}")));
        }
        return Value::Object(obj);
    };

    let pend = schedule::planned_end(job, snap.now, &snap.qconf);
    let est_end = job.start + (job.est_s as f64);
    let overrun = snap.now >= est_end;

    obj.insert("kind".to_string(), Value::String(job.kind.clone()));
    if let Some(ref jid) = job.id {
        obj.insert("job".to_string(), Value::String(jid.clone()));
    }
    if let Some(ref agent) = job.agent {
        if !agent.is_empty() {
            obj.insert("agent".to_string(), Value::String(agent.clone()));
        }
    }
    if !job.project.is_empty() {
        obj.insert("project".to_string(), Value::String(job.project.clone()));
    }
    if !job.label.is_empty() {
        obj.insert("label".to_string(), Value::String(job.label.clone()));
    }
    obj.insert("started_ms".to_string(), Value::from(sec_to_ms(job.start)));
    obj.insert("est_s".to_string(), Value::from(job.est_s));
    obj.insert("ends_ms".to_string(), Value::from(sec_to_ms(pend)));
    if overrun {
        obj.insert("overrun".to_string(), Value::Bool(true));
    }
    if job.approximate {
        obj.insert("approx".to_string(), Value::Bool(true));
    }
    if job.foreign {
        obj.insert("foreign".to_string(), Value::Bool(true));
    }
    Value::Object(obj)
}

fn build_queue_entry(req: &Request, entry: &PlanEntry) -> Value {
    let mut obj = Map::new();
    obj.insert("id".to_string(), Value::String(req.id.clone()));
    obj.insert("kind".to_string(), Value::String(req.kind.clone()));
    if req.kind == "shared" && req.slots > 1 {
        obj.insert("slots".to_string(), Value::from(req.slots as u64));
    }
    obj.insert("est_s".to_string(), Value::from(req.est_s));
    if !req.agent.is_empty() {
        obj.insert("agent".to_string(), Value::String(req.agent.clone()));
    }
    let proj = project::effective_project(&req.project, &req.cwd);
    if !proj.is_empty() {
        obj.insert("project".to_string(), Value::String(proj));
    }
    if !req.label.is_empty() {
        obj.insert("label".to_string(), Value::String(req.label.clone()));
    }
    if req.target.pinned() {
        obj.insert("pinned".to_string(), Value::Bool(true));
    }
    if let Some(eta) = entry.eta {
        obj.insert("eta_ms".to_string(), Value::from(sec_to_ms(eta)));
    }
    if entry.approximate {
        obj.insert("approx".to_string(), Value::Bool(true));
    }
    if let Some(ref reason) = entry.reason {
        if !reason.is_empty() {
            obj.insert("reason".to_string(), Value::String(reason.clone()));
        }
    }
    Value::Object(obj)
}

fn build_light_object(
    box_cfg: &BoxConfig,
    qconf: &QueueConfig,
    light_running: usize,
    stats: Option<&BoxLightStats>,
) -> Value {
    let mut obj = Map::new();
    obj.insert("active".to_string(), Value::from(light_running as u64));
    obj.insert("max".to_string(), Value::from(box_cfg.light_max as u64));
    obj.insert("timeout_s".to_string(), Value::from(qconf.light_timeout));

    let (recent, rate_limit, rate_window_s) = match stats {
        Some(st) => (st.recent, st.rate_limit, st.rate_window_s),
        None => match box_cfg.effective_light_rate(qconf) {
            Some((c, w)) => (0, Some(c), Some(w)),
            None => (0, None, None),
        },
    };
    obj.insert("recent".to_string(), Value::from(recent as u64));
    if let (Some(limit), Some(win_s)) = (rate_limit, rate_window_s) {
        obj.insert("rate_limit".to_string(), Value::from(limit as u64));
        obj.insert("rate_window_s".to_string(), Value::from(win_s));
    }

    if let Some(st) = stats {
        if !st.agents.is_empty() {
            let agents_json: Vec<Value> = st
                .agents
                .iter()
                .map(|a| {
                    let mut am = Map::new();
                    am.insert("agent".to_string(), Value::String(a.agent.clone()));
                    am.insert("count".to_string(), Value::from(a.count as u64));
                    am.insert("last_ms".to_string(), Value::from(sec_to_ms(a.last_ts)));
                    Value::Object(am)
                })
                .collect();
            obj.insert("agents".to_string(), Value::Array(agents_json));
        }

        let has_pressure = st.waited > 0
            || st.saturated > 0
            || st.busy_refused > 0
            || st.rate_refused > 0
            || st.excl_refused > 0
            || st.timeouts > 0;
        if has_pressure {
            obj.insert(
                "stats_window_s".to_string(),
                Value::from(if st.stats_window_s > 0 {
                    st.stats_window_s
                } else {
                    LIGHT_STATS_WINDOW_S
                }),
            );
            if st.waited > 0 {
                obj.insert("waited".to_string(), Value::from(st.waited as u64));
                obj.insert("wait_max_ms".to_string(), Value::from(st.wait_max_ms));
            }
            if st.saturated > 0 {
                obj.insert("saturated".to_string(), Value::from(st.saturated as u64));
            }
            if st.busy_refused > 0 {
                obj.insert(
                    "busy_refused".to_string(),
                    Value::from(st.busy_refused as u64),
                );
            }
            if st.rate_refused > 0 {
                obj.insert(
                    "rate_refused".to_string(),
                    Value::from(st.rate_refused as u64),
                );
            }
            if st.excl_refused > 0 {
                obj.insert(
                    "excl_refused".to_string(),
                    Value::from(st.excl_refused as u64),
                );
            }
            if st.timeouts > 0 {
                obj.insert("timeouts".to_string(), Value::from(st.timeouts as u64));
            }
        }
    }

    Value::Object(obj)
}

/// Build the hostpulse plugin JSON object for one configured box.
pub fn build_box_payload(snap: &Snapshot, box_name: &str) -> Option<Value> {
    let box_cfg = snap.boxes.get(box_name)?;

    let fallback_slots: Vec<SlotView>;
    let slot_views: &[SlotView] = if let Some(svs) = snap.slots.get(box_name) {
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

    let box_jobs: Vec<&RunningJob> = snap
        .running
        .iter()
        .filter(|j| j.box_name == box_name)
        .collect();

    let slots_used = slot_views.iter().filter(|sv| sv.busy).count();
    let slots_total = box_cfg.slots;
    let slots_free = slots_total.saturating_sub(slots_used);

    let exclusive_job = box_jobs.iter().copied().find(|j| j.kind == "exclusive");
    let exclusive = exclusive_job.is_some();
    let allow_io = exclusive_job.is_some_and(|j| j.allow_io);

    let matched = views::match_box_slots(slot_views, &box_jobs);
    let mut slot_rows: Vec<(usize, Value)> = Vec::new();
    for (nums, job, info, busy) in matched {
        for slot_id in nums {
            let item = build_slot_entry(slot_id, busy, job, &info, snap);
            slot_rows.push((slot_id, item));
        }
    }
    slot_rows.sort_by_key(|(id, _)| *id);
    let slots_json: Vec<Value> = slot_rows.into_iter().map(|(_, v)| v).collect();

    let waiting = snap.state.waiting();
    let waiting_by_id: HashMap<&str, &Request> =
        waiting.iter().map(|r| (r.id.as_str(), r)).collect();
    let mut box_queue: Vec<(&Request, &PlanEntry)> = Vec::new();
    for req_id in &snap.plan.order {
        let Some(&req) = waiting_by_id.get(req_id.as_str()) else {
            continue;
        };
        let Some(entry) = snap.plan.entries.get(req_id) else {
            continue;
        };
        if entry.box_name.as_deref() == Some(box_name) {
            box_queue.push((req, entry));
        }
    }
    box_queue.sort_by_key(|(_, entry)| entry.position_on_box);

    let queued = box_queue.len();
    let queued_exclusive = box_queue
        .iter()
        .filter(|(req, _)| req.kind == "exclusive")
        .count();
    let next_queue: Vec<Value> = box_queue
        .iter()
        .take(MAX_NEXT_QUEUE)
        .map(|(req, entry)| build_queue_entry(req, entry))
        .collect();

    let (jobs_running, light_running, copies_running, drained) = views::drain_state(snap, box_name);

    let mut out = Map::new();
    out.insert("v".to_string(), Value::from(1));
    out.insert("box".to_string(), Value::String(box_cfg.name.clone()));
    out.insert("class".to_string(), Value::String(box_cfg.cls.clone()));
    if !box_cfg.tags.is_empty() {
        out.insert(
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
    }
    if !box_cfg.perf_epoch.is_empty() {
        out.insert(
            "perf_epoch".to_string(),
            Value::String(box_cfg.perf_epoch.clone()),
        );
    }
    out.insert("mode".to_string(), Value::String(box_cfg.mode.clone()));
    if let Some(until) = box_cfg.mode_until {
        out.insert("mode_until_ms".to_string(), Value::from(sec_to_ms(until)));
    }
    if !box_cfg.mode_note.is_empty() {
        out.insert(
            "mode_note".to_string(),
            Value::String(box_cfg.mode_note.clone()),
        );
    }
    if let Some(is_drained) = drained {
        out.insert("drained".to_string(), Value::Bool(is_drained));
    }
    out.insert("exclusive".to_string(), Value::Bool(exclusive));
    if allow_io {
        out.insert("allow_io".to_string(), Value::Bool(true));
    }
    out.insert("slots_total".to_string(), Value::from(slots_total as u64));
    out.insert("slots_used".to_string(), Value::from(slots_used as u64));
    out.insert("slots_free".to_string(), Value::from(slots_free as u64));
    out.insert("jobs_running".to_string(), Value::from(jobs_running as u64));
    out.insert(
        "light_running".to_string(),
        Value::from(light_running as u64),
    );
    out.insert("light_max".to_string(), Value::from(box_cfg.light_max as u64));
    out.insert(
        "light".to_string(),
        build_light_object(
            box_cfg,
            &snap.qconf,
            light_running,
            snap.light_stats.get(box_name),
        ),
    );
    out.insert(
        "copies_running".to_string(),
        Value::from(copies_running as u64),
    );
    out.insert("queued".to_string(), Value::from(queued as u64));
    if queued_exclusive > 0 {
        out.insert(
            "queued_exclusive".to_string(),
            Value::from(queued_exclusive as u64),
        );
    }
    out.insert("slots".to_string(), Value::Array(slots_json));
    if !next_queue.is_empty() {
        out.insert("next_queue".to_string(), Value::Array(next_queue));
    }
    out.insert("updated_ms".to_string(), Value::from(sec_to_ms(snap.now)));

    Some(fit_payload(Value::Object(out)))
}

/// Trim optional detail fields so the compact JSON never exceeds MAX_PAYLOAD_BYTES.
pub fn fit_payload(mut val: Value) -> Value {
    let fits = |v: &Value| {
        serde_json::to_string(v)
            .map(|s| s.len() <= MAX_PAYLOAD_BYTES)
            .unwrap_or(false)
    };
    if fits(&val) {
        return val;
    }

    if let Some(obj) = val.as_object_mut() {
        obj.remove("next_queue");
    }
    if fits(&val) {
        return val;
    }

    if let Some(Value::Object(light_obj)) = val.as_object_mut().and_then(|o| o.get_mut("light")) {
        light_obj.remove("agents");
    }
    if fits(&val) {
        return val;
    }

    if let Some(Value::Array(slots)) = val.as_object_mut().and_then(|o| o.get_mut("slots")) {
        for item in slots.iter_mut() {
            if let Some(sobj) = item.as_object_mut() {
                sobj.remove("label");
                sobj.remove("agent");
            }
        }
    }
    if fits(&val) {
        return val;
    }

    if let Some(Value::Array(slots)) = val.as_object_mut().and_then(|o| o.get_mut("slots")) {
        for item in slots.iter_mut() {
            if let Some(sobj) = item.as_object_mut() {
                sobj.retain(|k, _| {
                    matches!(k.as_str(), "id" | "state" | "kind" | "job" | "project")
                });
            }
        }
    }
    if fits(&val) {
        return val;
    }

    if let Some(obj) = val.as_object_mut() {
        obj.remove("slots");
    }
    val
}

/// Encode a payload value as compact UTF-8 JSON.
pub fn encode_compact(val: &Value) -> Result<String, String> {
    serde_json::to_string(val).map_err(|e| format!("cannot encode payload: {e}"))
}

/// Return a comparison key for change detection without updated_ms.
pub fn canonical_payload_key(val: &Value) -> String {
    let mut stripped = val.clone();
    if let Some(obj) = stripped.as_object_mut() {
        obj.remove("updated_ms");
    }
    serde_json::to_string(&stripped).unwrap_or_default()
}

/// Write box-locks.json atomically into a local data folder with mode 0644.
pub fn write_local_atomic(dir: &Path, payload: &str) -> Result<(), String> {
    fs::create_dir_all(dir).map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
    let pid = std::process::id();
    let seq = LOCAL_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = dir.join(format!(".{DATA_FILE_NAME}.{pid}.{seq}.tmp"));
    let target_path = dir.join(DATA_FILE_NAME);

    let write_res = (|| -> Result<(), String> {
        let mut fh = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o644)
            .open(&tmp_path)
            .map_err(|e| format!("cannot create {}: {e}", tmp_path.display()))?;
        fh.write_all(payload.as_bytes())
            .map_err(|e| format!("cannot write {}: {e}", tmp_path.display()))?;
        fh.write_all(b"\n")
            .map_err(|e| format!("cannot write {}: {e}", tmp_path.display()))?;
        fh.sync_all()
            .map_err(|e| format!("cannot sync {}: {e}", tmp_path.display()))?;
        drop(fh);
        fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o644))
            .map_err(|e| format!("cannot chmod {}: {e}", tmp_path.display()))?;
        fs::rename(&tmp_path, &target_path)
            .map_err(|e| format!("cannot rename to {}: {e}", target_path.display()))?;
        Ok(())
    })();

    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    write_res
}

/// Write box-locks.json atomically on a remote box over SSH with a timeout.
pub fn push_remote_atomic(
    ssh_host: &str,
    data_dir: &str,
    payload: &str,
    timeout: Duration,
) -> Result<(), String> {
    if ssh_host.is_empty() {
        return Err("ssh host is empty".to_string());
    }
    let connect_s = timeout.as_secs().clamp(1, 30);
    let remote_cmd = format!(
        "sh -c {} _ {}",
        shlex_quote(REMOTE_WRITE_SCRIPT),
        shlex_quote(data_dir)
    );

    let mut child = Command::new("ssh")
        .args([
            "-o",
            "BatchMode=yes",
            "-o",
            &format!("ConnectTimeout={connect_s}"),
            ssh_host,
            &remote_cmd,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("cannot run ssh: {e}"))?;

    let write_err = if let Some(mut stdin) = child.stdin.take() {
        let mut buf = Vec::with_capacity(payload.len() + 1);
        buf.extend_from_slice(payload.as_bytes());
        buf.push(b'\n');
        stdin.write_all(&buf).err()
    } else {
        None
    };

    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if status.success() && write_err.is_none() {
                    return Ok(());
                }
                let mut err_text = String::new();
                if let Some(mut stderr) = child.stderr.take() {
                    use std::io::Read;
                    let _ = stderr.read_to_string(&mut err_text);
                }
                let detail = err_text.trim();
                if !detail.is_empty() {
                    return Err(format!("ssh push failed: {detail}"));
                }
                if let Some(we) = write_err {
                    return Err(format!("ssh stdin write failed: {we}"));
                }
                return Err(format!(
                    "ssh push exited with code {}",
                    status.code().unwrap_or(1)
                ));
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(format!(
                        "ssh push timed out after {}s",
                        timeout.as_secs_f64()
                    ));
                }
                thread::sleep(Duration::from_millis(25));
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("cannot wait for ssh: {e}"));
            }
        }
    }
}

/// Push payloads to all targets in parallel and return sorted outcomes.
pub fn push_targets(
    items: &[(PushTarget, String)],
    timeout: Duration,
) -> Vec<PushOutcome> {
    let mut outcomes: Vec<PushOutcome> = thread::scope(|scope| {
        let handles: Vec<_> = items
            .iter()
            .map(|(target, payload)| {
                scope.spawn(move || {
                    let res = if target.local {
                        write_local_atomic(Path::new(&target.data_dir), payload)
                    } else {
                        push_remote_atomic(&target.ssh_host, &target.data_dir, payload, timeout)
                    };
                    PushOutcome {
                        box_name: target.box_name.clone(),
                        data_dir: target.data_dir.clone(),
                        local: target.local,
                        bytes: payload.len(),
                        error: res.err(),
                    }
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("push worker thread panicked"))
            .collect()
    });
    outcomes.sort_by(|a, b| a.box_name.cmp(&b.box_name));
    outcomes
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Plan, QueueState, Request, Target};
    use serde_json::json;

    fn sample_snapshot(exclusive: bool, allow_io: bool) -> Snapshot {
        let mut boxes = BTreeMap::new();
        let mut cfg = BoxConfig::default_for("workstation");
        cfg.cls = "workstation".to_string();
        cfg.slots = 4;
        cfg.mode = "shared".to_string();
        cfg.tags = vec!["fast".to_string()];
        cfg.perf_epoch = "2026-12-20".to_string();
        cfg.light_max = 16;
        boxes.insert("workstation".to_string(), cfg);

        let now = 1_766_269_000.0;
        let (running, slots) = if exclusive {
            let job = RunningJob {
                id: Some("q10".to_string()),
                agent: Some("agy-1".to_string()),
                project: "box-locks".to_string(),
                kind: "exclusive".to_string(),
                label: "bench".to_string(),
                box_name: "workstation".to_string(),
                slots: 4,
                start: now - 300.0,
                est_s: 1800,
                hard_s: 2400,
                allow_io,
                foreign: false,
                approximate: false,
            };
            let mut info = BTreeMap::new();
            info.insert("id".to_string(), "q10".to_string());
            let svs: Vec<SlotView> = (1..=4)
                .map(|n| SlotView {
                    n,
                    busy: true,
                    info: info.clone(),
                })
                .collect();
            (vec![job], BTreeMap::from([("workstation".to_string(), svs)]))
        } else {
            let job = RunningJob {
                id: Some("q11".to_string()),
                agent: Some("cc-1".to_string()),
                project: "blaze".to_string(),
                kind: "shared".to_string(),
                label: "build".to_string(),
                box_name: "workstation".to_string(),
                slots: 1,
                start: now - 4000.0,
                est_s: 3600,
                hard_s: 4500,
                allow_io: false,
                foreign: false,
                approximate: false,
            };
            let mut info = BTreeMap::new();
            info.insert("id".to_string(), "q11".to_string());
            let svs = vec![
                SlotView {
                    n: 1,
                    busy: true,
                    info,
                },
                SlotView {
                    n: 2,
                    busy: false,
                    info: BTreeMap::new(),
                },
                SlotView {
                    n: 3,
                    busy: false,
                    info: BTreeMap::new(),
                },
                SlotView {
                    n: 4,
                    busy: false,
                    info: BTreeMap::new(),
                },
            ];
            (vec![job], BTreeMap::from([("workstation".to_string(), svs)]))
        };

        let mut state = QueueState::default();
        state.requests.push(Request {
            id: "q12".to_string(),
            seq: 12,
            agent: "agy-2".to_string(),
            project: "solver3d".to_string(),
            label: "next".to_string(),
            kind: "exclusive".to_string(),
            slots: 4,
            est_s: 900,
            hard_s: 1500,
            target: Target {
                boxes: Some(vec!["workstation".to_string()]),
                cls: None,
                tags: vec![],
                need: crate::model::Need::default(),
                extra: Map::new(),
            },
            prefer: None,
            allow_io: false,
            limit_free: false,
            settle_s: 0,
            pid: 100,
            pid_start: 1,
            cwd: "/tmp".to_string(),
            cmd: "true".to_string(),
            submitted: now - 60.0,
            wait_until: None,
            heartbeat: now,
            priority: 0,
            round: 0,
            frozen: false,
            sub: 0,
            reserved_box: None,
            state: "waiting".to_string(),
            box_name: None,
            started: None,
            extra: Map::new(),
        });

        let mut plan = Plan::default();
        plan.order.push("q12".to_string());
        plan.entries.insert(
            "q12".to_string(),
            PlanEntry {
                id: Some("q12".to_string()),
                box_name: Some("workstation".to_string()),
                eta: Some(now + 1500.0),
                eta_end: Some(now + 2400.0),
                eta_latest: Some(now + 2100.0),
                position: 1,
                position_on_box: 1,
                reason: None,
                approximate: false,
            },
        );

        Snapshot {
            now,
            boxes,
            qconf: QueueConfig::default(),
            state,
            running,
            plan,
            slots,
            light: BTreeMap::from([("workstation".to_string(), 2)]),
            light_stats: BTreeMap::new(),
            copies: BTreeMap::from([("workstation".to_string(), 1)]),
        }
    }

    #[test]
    fn test_build_payload_exclusive_and_shared() {
        let snap_excl = sample_snapshot(true, true);
        let val = build_box_payload(&snap_excl, "workstation").unwrap();
        assert_eq!(val["v"], 1);
        assert_eq!(val["box"], "workstation");
        assert_eq!(val["exclusive"], true);
        assert_eq!(val["allow_io"], true);
        assert_eq!(val["slots_total"], 4);
        assert_eq!(val["slots_used"], 4);
        assert_eq!(val["slots_free"], 0);
        assert_eq!(val["light_running"], 2);
        assert_eq!(val["copies_running"], 1);
        assert_eq!(val["queued"], 1);
        assert_eq!(val["queued_exclusive"], 1);
        assert_eq!(val["slots"].as_array().unwrap().len(), 4);
        assert_eq!(val["slots"][0]["kind"], "exclusive");
        assert_eq!(val["slots"][0]["job"], "q10");
        assert_eq!(val["slots"][0]["project"], "box-locks");
        assert_eq!(val["next_queue"][0]["id"], "q12");
        assert_eq!(val["next_queue"][0]["project"], "solver3d");
        assert!(encode_compact(&val).unwrap().len() <= MAX_PAYLOAD_BYTES);

        let snap_shared = sample_snapshot(false, false);
        let val_s = build_box_payload(&snap_shared, "workstation").unwrap();
        assert_eq!(val_s["exclusive"], false);
        assert!(val_s.get("allow_io").is_none());
        assert_eq!(val_s["slots_used"], 1);
        assert_eq!(val_s["slots_free"], 3);
        assert_eq!(val_s["slots"][0]["overrun"], true);
        assert_eq!(val_s["slots"][1]["state"], "free");
    }

    #[test]
    fn test_fit_payload_enforces_byte_limit() {
        let huge_slots: Vec<Value> = (1..=80)
            .map(|i| {
                json!({
                    "id": i,
                    "state": "busy",
                    "kind": "shared",
                    "job": format!("q{i}"),
                    "agent": "very-long-agent-identifier-string",
                    "label": "very-long-job-label-description-text",
                    "started_ms": 1_766_269_000_000i64,
                    "est_s": 3600,
                    "ends_ms": 1_766_272_600_000i64
                })
            })
            .collect();
        let raw = json!({
            "v": 1,
            "box": "big-box",
            "class": "big",
            "mode": "shared",
            "exclusive": false,
            "slots_total": 80,
            "slots_used": 80,
            "slots_free": 0,
            "queued": 10,
            "slots": huge_slots,
            "next_queue": [
                {"id": "q99", "kind": "shared", "est_s": 600, "label": "queued-job"}
            ],
            "updated_ms": 1_766_269_000_000i64
        });
        let fitted = fit_payload(raw);
        let encoded = encode_compact(&fitted).unwrap();
        assert!(encoded.len() <= MAX_PAYLOAD_BYTES, "len={}", encoded.len());
        assert_eq!(fitted["box"], "big-box");
        assert_eq!(fitted["slots_used"], 80);
    }

    #[test]
    fn test_canonical_key_ignores_updated_ms() {
        let a = json!({"v": 1, "box": "workstation", "slots_used": 1, "updated_ms": 1000});
        let b = json!({"v": 1, "box": "workstation", "slots_used": 1, "updated_ms": 9999});
        let c = json!({"v": 1, "box": "workstation", "slots_used": 2, "updated_ms": 9999});
        assert_eq!(canonical_payload_key(&a), canonical_payload_key(&b));
        assert_ne!(canonical_payload_key(&a), canonical_payload_key(&c));
    }

    #[test]
    fn test_write_local_atomic_creates_world_readable_json() {
        let dir = std::env::temp_dir().join(format!(
            "boxq-test-hp-local-{}-{}",
            std::process::id(),
            LOCAL_TMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        write_local_atomic(&dir, r#"{"v":1,"box":"workstation"}"#).unwrap();

        let target = dir.join(DATA_FILE_NAME);
        let raw = fs::read_to_string(&target).unwrap();
        assert_eq!(raw, "{\"v\":1,\"box\":\"workstation\"}\n");
        let mode = fs::metadata(&target).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o644);
        let _ = fs::remove_dir_all(&dir);
    }
}
