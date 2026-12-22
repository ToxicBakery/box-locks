//! Request validation, queue submit, wait loop, job run, and finish logic for box-run.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Write;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

use crate::cleanup::{self, box_dir};
use crate::clock::{hhmm, hhmmss, iso, legacy_timestamp, real_now, Clock};
use crate::config::{self, BoxConfig, QueueConfig};
use crate::copy as box_copy;
use crate::duration::{format_duration, parse_duration};
use crate::errors::{BoxError, BoxResult, EX_CANCELLED, EX_HARDLIMIT, EX_REFUSED, EX_USAGE};
use crate::history::History;
use crate::liveness;
use crate::model::{Plan, PlanEntry, QueueState, Request, RunArgs, Target, Tombstone};
use crate::platform::{FileLock, SignalGuard};
use crate::remote;
use crate::schedule;
use crate::store::QueueStore;

const TIMEOUT_ARG_OPTS: &[&str] = &["-k", "-s", "--kill-after", "--signal"];
const TIMEOUT_FLAG_OPTS: &[&str] = &["--preserve-status", "--foreground", "-v", "--verbose"];
const MIN_EST_S: i64 = 60;
const LOCAL_GUARD_DELAY_S: f64 = 90.0;
const STOP_TERM_DELAY_S: f64 = 35.0;
const STOP_KILL_DELAY_S: f64 = 10.0;
const RUN_POLL_S: f64 = 0.05;

/// Validated parameters for a queued box-run request.
#[derive(Debug, Clone)]
pub struct Validated {
    pub target: Target,
    pub kind: String,
    pub slots: usize,
    pub est_s: i64,
    pub hard_s: i64,
    pub wait_s: Option<i64>,
    pub settle_s: i64,
    pub warnings: Vec<String>,
}

/// Minimal POSIX shlex.split for timeout_est parsing.
fn shlex_split(input: &str) -> Result<Vec<String>, ()> {
    let chars: Vec<char> = input.chars().collect();
    let mut words = Vec::new();
    let mut cur = String::new();
    let mut in_word = false;
    let mut i = 0usize;
    let n = chars.len();

    while i < n {
        let ch = chars[i];
        if ch.is_whitespace() {
            if in_word {
                words.push(std::mem::take(&mut cur));
                in_word = false;
            }
            i += 1;
            continue;
        }
        in_word = true;
        if ch == '\'' {
            i += 1;
            while i < n && chars[i] != '\'' {
                cur.push(chars[i]);
                i += 1;
            }
            if i >= n {
                return Err(());
            }
            i += 1;
        } else if ch == '"' {
            i += 1;
            while i < n && chars[i] != '"' {
                if chars[i] == '\\' && i + 1 < n {
                    let nxt = chars[i + 1];
                    if matches!(nxt, '"' | '\\' | '$' | '`') {
                        cur.push(nxt);
                        i += 2;
                        continue;
                    }
                    if nxt == '\n' {
                        i += 2;
                        continue;
                    }
                }
                cur.push(chars[i]);
                i += 1;
            }
            if i >= n {
                return Err(());
            }
            i += 1;
        } else if ch == '\\' {
            if i + 1 >= n {
                return Err(());
            }
            if chars[i + 1] != '\n' {
                cur.push(chars[i + 1]);
            }
            i += 2;
        } else {
            cur.push(ch);
            i += 1;
        }
    }
    if in_word {
        words.push(cur);
    }
    Ok(words)
}

/// Return the duration in seconds of an initial timeout or gtimeout command, or None.
pub fn timeout_est(cmd: &str) -> Option<i64> {
    let words = shlex_split(cmd).ok()?;
    if !matches!(words.first().map(String::as_str), Some("timeout" | "gtimeout")) {
        return None;
    }

    let mut i = 1usize;
    while i < words.len() {
        let word = words[i].as_str();
        if TIMEOUT_ARG_OPTS.contains(&word) {
            i += 2;
            continue;
        }
        if word.starts_with("--kill-after=") || word.starts_with("--signal=") {
            i += 1;
            continue;
        }
        if TIMEOUT_FLAG_OPTS.contains(&word) {
            i += 1;
            continue;
        }
        if word == "--" {
            i += 1;
            break;
        }
        if (word.starts_with("-k") || word.starts_with("-s")) && word.len() > 2 {
            i += 1;
            continue;
        }
        if word.starts_with('-') {
            return None;
        }
        break;
    }

    let dur_word = words.get(i)?;
    parse_duration(dur_word, 's', false).ok().flatten()
}

/// Validate box-run arguments for a shared or exclusive request.
pub fn validate(
    args: &RunArgs,
    boxes: &BTreeMap<String, BoxConfig>,
    qconf: &QueueConfig,
) -> BoxResult<Validated> {
    if args.kind != "shared" && args.kind != "exclusive" {
        return Err(BoxError::usage(format!(
            "invalid queue request kind '{}'",
            args.kind
        )));
    }

    let need = config::parse_need(&args.need)?;
    let target = config::resolve_target_need(
        args.positional.as_deref(),
        args.any_list.as_deref(),
        &args.tags,
        &need,
        boxes,
    )?;
    if let Some(ref pref) = args.prefer {
        config::resolve_box(pref, boxes)?;
    }

    let mut warnings: Vec<String> = Vec::new();
    let t_est = timeout_est(&args.cmd);

    let est_s = if let Some(ref raw_est) = args.est_text {
        parse_duration(raw_est, 'm', false)
            .map_err(|_| BoxError::usage(format!("bad --est value '{raw_est}'")))?
            .ok_or_else(|| BoxError::usage(format!("bad --est value '{raw_est}'")))?
    } else if let Some(te) = t_est {
        warnings.push(format!(
            "--est not given; using {} from timeout",
            format_duration(te as f64)
        ));
        te
    } else if qconf.require_est == "warn" {
        let def = if args.kind == "shared" {
            qconf.default_est_shared
        } else {
            qconf.default_est_exclusive
        };
        warnings.push(format!(
            "--est not given; using the default {}; give --est DUR (expected run time)",
            format_duration(def as f64)
        ));
        def
    } else {
        return Err(BoxError::usage(
            "--est is required (expected run time), for example --est 30m",
        ));
    };

    if est_s < MIN_EST_S {
        return Err(BoxError::usage(format!(
            "estimate {} is too short (minimum 1m)",
            format_duration(est_s as f64)
        )));
    }

    let slots = if args.kind == "shared" {
        let n = args.slots.unwrap_or(1);
        if n < 1 {
            return Err(BoxError::usage(format!("bad --slots value '{n}'")));
        }
        n
    } else {
        0
    };

    if let Some(msg) = config::need_refusal(&target, &args.kind, slots, boxes) {
        return Err(BoxError::usage(msg));
    }

    let cand_names = config::request_candidates(&target, &args.kind, slots, boxes);
    let capable_names: Vec<&String> = if args.kind == "shared" {
        let fit: Vec<&String> = cand_names
            .iter()
            .filter(|name| slots <= boxes[*name].slots)
            .collect();
        if fit.is_empty() {
            let max_slots = cand_names
                .iter()
                .map(|name| boxes[name].slots)
                .max()
                .unwrap_or(0);
            return Err(BoxError::usage(format!(
                "slots {slots} is above box capacity ({max_slots}) for {}",
                target.text()
            )));
        }
        fit
    } else {
        cand_names.iter().collect()
    };

    let any_accepts = capable_names
        .iter()
        .any(|name| est_s <= boxes[*name].max_est(&args.kind).unwrap_or(0));
    if !any_accepts {
        let max_limit = capable_names
            .iter()
            .map(|name| boxes[*name].max_est(&args.kind).unwrap_or(0))
            .max()
            .unwrap_or(0);
        return Err(BoxError::usage(format!(
            "estimate {} is above max_est_{} ({}) for {}",
            format_duration(est_s as f64),
            args.kind,
            format_duration(max_limit as f64),
            target.text()
        )));
    }

    let hard_s = qconf.hard_s(est_s);
    if let Some(te) = t_est {
        if te > hard_s {
            warnings.push(format!(
                "timeout {} is longer than the hard limit {}; the queue stops the job first",
                format_duration(te as f64),
                format_duration(hard_s as f64)
            ));
        }
    }

    let wait_s = match &args.wait_text {
        None => Some(0),
        Some(raw_wait) => parse_duration(raw_wait, 's', true)
            .map_err(|_| BoxError::usage(format!("bad --wait value '{raw_wait}'")))?,
    };

    let settle_s = match &args.settle_text {
        None => 0,
        Some(raw_settle) => parse_duration(raw_settle, 'm', false)
            .map_err(|_| BoxError::usage(format!("bad --settle value '{raw_settle}'")))?
            .ok_or_else(|| BoxError::usage(format!("bad --settle value '{raw_settle}'")))?,
    };

    for spec in &args.push {
        box_copy::split_spec(spec, "--push")?;
    }
    for spec in &args.pull {
        box_copy::split_spec(spec, "--pull")?;
    }

    remote::check_detached(&args.cmd)?;

    Ok(Validated {
        target,
        kind: args.kind.clone(),
        slots,
        est_s,
        hard_s,
        wait_s,
        settle_s,
        warnings,
    })
}

fn request_boxes(req: &Request, boxes: &BTreeMap<String, BoxConfig>) -> BTreeSet<String> {
    if req.state == "running" {
        if let Some(ref bn) = req.box_name {
            if !bn.is_empty() {
                let mut s = BTreeSet::new();
                s.insert(bn.clone());
                return s;
            }
        }
    }
    config::request_candidates(&req.target, &req.kind, req.slots, boxes)
        .into_iter()
        .collect()
}

/// Add a validated request to queue.json under the exclusive lock.
#[allow(clippy::too_many_arguments)]
pub fn submit(
    store: &QueueStore,
    boxes: &BTreeMap<String, BoxConfig>,
    qconf: &QueueConfig,
    v: &Validated,
    args: &RunArgs,
    agent: &str,
    project: &str,
    clock: &Clock,
    pid: i32,
    pid_start: u64,
    cwd: &str,
    state_dir: &Path,
) -> BoxResult<Request> {
    let prefer = match &args.prefer {
        Some(p) => Some(config::resolve_box(p, boxes)?),
        None => None,
    };
    let cands = config::request_candidates(&v.target, &v.kind, v.slots, boxes);
    let cand_set: BTreeSet<String> = cands.iter().cloned().collect();

    let mut locked = store
        .lock_exclusive()
        .map_err(|e| BoxError::refused(format!("cannot lock queue: {e}")))?;
    let mut state = locked.load();
    let now = clock.now();
    let rnow = real_now();
    cleanup::cleanup(&mut state, boxes, state_dir, now, rnow, qconf, None);

    if let Some(drain_text) = config::drain_refusal(&v.target, &v.kind, v.slots, boxes) {
        return Err(BoxError::new(EX_CANCELLED, drain_text));
    }

    let mut waiting_by_box: HashMap<&str, usize> = HashMap::new();
    for bname in &cands {
        let count = state
            .requests
            .iter()
            .filter(|req| {
                req.state == "waiting"
                    && req.agent == agent
                    && request_boxes(req, boxes).contains(bname)
            })
            .count();
        waiting_by_box.insert(bname.as_str(), count);
    }
    if !cands.is_empty()
        && cands
            .iter()
            .all(|bname| waiting_by_box[bname.as_str()] >= boxes[bname].effective_max_queued(qconf))
    {
        let ref_box = &cands[0];
        let limit = boxes[ref_box].effective_max_queued(qconf);
        return Err(BoxError::new(
            EX_REFUSED,
            format!(
                "agent {agent} has {} queued requests on {ref_box} \
                 (max_queued_per_agent={limit})",
                waiting_by_box[ref_box.as_str()]
            ),
        ));
    }

    if v.kind == "exclusive" {
        let mut excl_by_box: HashMap<&str, usize> = HashMap::new();
        for bname in &cands {
            let count = state
                .requests
                .iter()
                .filter(|req| {
                    req.agent == agent
                        && req.kind == "exclusive"
                        && (req.state == "waiting" || req.state == "running")
                        && request_boxes(req, boxes).contains(bname)
                })
                .count();
            excl_by_box.insert(bname.as_str(), count);
        }
        if !cands.is_empty()
            && cands.iter().all(|bname| {
                excl_by_box[bname.as_str()] >= boxes[bname].effective_max_exclusive(qconf)
            })
        {
            let ref_box = &cands[0];
            let limit = boxes[ref_box].effective_max_exclusive(qconf);
            let cnt = excl_by_box[ref_box.as_str()];
            let noun = if cnt == 1 { "request" } else { "requests" };
            return Err(BoxError::new(
                EX_REFUSED,
                format!(
                    "agent {agent} has {cnt} exclusive {noun} on {ref_box} \
                     (max_exclusive_per_agent={limit})"
                ),
            ));
        }
    }

    let agent_round = state
        .requests
        .iter()
        .filter(|req| {
            req.agent == agent
                && (req.state == "waiting" || req.state == "running")
                && !request_boxes(req, boxes).is_disjoint(&cand_set)
        })
        .count() as i64;

    let (req_id, seq) = state.new_id();
    let wait_until = v.wait_s.map(|ws| now + (ws as f64));
    let slots = v.slots;

    let req = Request {
        id: req_id,
        seq,
        agent: agent.to_string(),
        project: project.to_string(),
        label: args.label.clone(),
        kind: v.kind.clone(),
        slots,
        est_s: v.est_s,
        hard_s: v.hard_s,
        target: v.target.clone(),
        prefer,
        allow_io: args.allow_io,
        limit_free: false,
        settle_s: v.settle_s,
        pid,
        pid_start,
        cwd: cwd.to_string(),
        cmd: args.cmd.clone(),
        submitted: now,
        wait_until,
        heartbeat: rnow,
        priority: 0,
        round: agent_round,
        frozen: false,
        sub: 0,
        reserved_box: None,
        state: "waiting".to_string(),
        box_name: None,
        started: None,
        extra: Map::new(),
    };

    state.requests.push(req.clone());
    locked
        .save(&state)
        .map_err(|e| BoxError::refused(format!("cannot save queue: {e}")))?;
    Ok(req)
}

/// Result of a queue start with its box, slots, and held lock guards.
pub struct Started {
    pub request: Request,
    pub box_cfg: BoxConfig,
    pub slots: Vec<usize>,
    pub locks: Vec<FileLock>,
}

fn find_tombstone<'a>(state: &'a QueueState, req_id: &str) -> Option<&'a Tombstone> {
    state.tombstones.iter().rev().find(|t| t.id == req_id)
}

fn acquire_locks(
    bdir: &Path,
    box_cfg: &BoxConfig,
    req: &Request,
    qconf: &QueueConfig,
) -> Option<(Vec<usize>, Vec<FileLock>)> {
    if req.kind == "shared" {
        let need = req.slots.max(1);
        if need > box_cfg.slots {
            return None;
        }
        let mut slots = Vec::with_capacity(need);
        let mut locks = Vec::with_capacity(need);
        for num in 1..=box_cfg.slots {
            if let Some(lock) = liveness::take_lock(&liveness::slot_lock_path(bdir, num)) {
                slots.push(num);
                locks.push(lock);
                if slots.len() == need {
                    return Some((slots, locks));
                }
            }
        }
        return None;
    }

    let mut slots = Vec::with_capacity(box_cfg.slots);
    let mut locks = Vec::new();
    for num in 1..=box_cfg.slots {
        let lock = liveness::take_lock(&liveness::slot_lock_path(bdir, num))?;
        slots.push(num);
        locks.push(lock);
    }

    if !req.allow_io {
        for idx in 1..=box_cfg.light_max {
            let lock = liveness::take_lock(&bdir.join(format!("light.lock.{idx}")))?;
            locks.push(lock);
        }
        for idx in 1..=qconf.copy_max {
            let lock = liveness::take_lock(&bdir.join(format!("copy.lock.{idx}")))?;
            locks.push(lock);
        }
    }

    Some((slots, locks))
}

fn slot_info_entries(req: &Request, box_cfg: &BoxConfig, now: f64) -> Vec<(&'static str, String)> {
    let cmd_trunc: String = req.cmd.chars().take(300).collect();
    vec![
        ("pid", req.pid.to_string()),
        ("pid_start", req.pid_start.to_string()),
        ("id", req.id.clone()),
        ("seq", req.seq.to_string()),
        ("agent", req.agent.clone()),
        ("project", req.project.clone()),
        ("kind", req.kind.clone()),
        ("label", req.label.clone()),
        ("box", box_cfg.name.clone()),
        ("est_s", req.est_s.to_string()),
        ("hard_s", req.hard_s.to_string()),
        ("allow_io", if req.allow_io { "1" } else { "0" }.to_string()),
        ("start", legacy_timestamp(now)),
        ("start_ts", format!("{now}")),
        ("cwd", req.cwd.clone()),
        ("cmd", cmd_trunc),
    ]
}

fn box_mode_text(box_cfg: &BoxConfig) -> String {
    let text = match box_cfg.mode.as_str() {
        "hold" => format!("{} is held by the owner", box_cfg.name),
        "off" => format!("{} is off", box_cfg.name),
        "exclusive-only" => format!("{} takes only exclusive jobs", box_cfg.name),
        "drain" => format!("{} is draining (no new jobs)", box_cfg.name),
        other => format!("{} mode {other}", box_cfg.name),
    };
    if !box_cfg.mode_note.is_empty() {
        format!("{text} (owner: {})", box_cfg.mode_note)
    } else {
        text
    }
}

fn annotate_reason(
    reason: Option<&str>,
    boxes: &BTreeMap<String, BoxConfig>,
) -> Option<String> {
    let raw = reason.filter(|s| !s.is_empty())?;
    let parts: Vec<String> = raw
        .split("; ")
        .map(|part| {
            for box_cfg in boxes.values() {
                if box_cfg.mode == "shared" || box_cfg.mode_note.is_empty() {
                    continue;
                }
                if part.starts_with(&format!("{} ", box_cfg.name))
                    || part.starts_with(&format!("{}:", box_cfg.name))
                {
                    return format!("{part} (owner: {})", box_cfg.mode_note);
                }
            }
            part.to_string()
        })
        .collect();
    Some(parts.join("; "))
}

fn in_duration(eta: f64, now: f64) -> String {
    let remaining_s = (eta - now).max(0.0);
    let rounded_s = (remaining_s / 60.0).round_ties_even() * 60.0;
    format_duration(rounded_s)
}

fn wait_expired_message(
    req: &Request,
    entry: Option<&PlanEntry>,
    boxes: &BTreeMap<String, BoxConfig>,
    lock_reason: Option<&str>,
) -> String {
    let wait_until = req.wait_until.expect("wait_until must be Some");
    let cands = config::request_candidates(&req.target, &req.kind, req.slots, boxes);

    if wait_until <= req.submitted {
        let box_name: Option<&str> = entry
            .and_then(|e| e.box_name.as_deref())
            .or_else(|| if cands.len() == 1 { Some(cands[0].as_str()) } else { None });

        if let Some(bname) = box_name {
            if let Some(box_cfg) = boxes.get(bname) {
                if box_cfg.mode == "hold" {
                    return format!(
                        "{} is held by the owner; use --wait DUR to stay in the queue",
                        box_cfg.name
                    );
                }
                if box_cfg.mode == "off" {
                    return format!(
                        "{} is off (owner pause); use --wait DUR to stay in the queue",
                        box_cfg.name
                    );
                }
                if box_cfg.mode == "exclusive-only" && req.kind == "shared" {
                    return format!(
                        "{} takes only exclusive jobs now (mode exclusive-only)",
                        box_cfg.name
                    );
                }
            }
        }

        if let Some(e) = entry {
            if let (Some(ref bname), Some(eta)) = (&e.box_name, e.eta) {
                return format!(
                    "{}: no free slot on {bname} now; position {}, ETA {}; \
                     use --wait DUR to stay in the queue",
                    req.id,
                    e.position,
                    hhmm(eta)
                );
            }
            if let Some(ref reason) = e.reason {
                if !reason.is_empty() {
                    if let Some(eta) = e.eta {
                        return format!(
                            "{}: {reason}; position {}, ETA {}; \
                             use --wait DUR to stay in the queue",
                            req.id,
                            e.position,
                            hhmm(eta)
                        );
                    }
                    return format!("{}: {reason}; use --wait DUR to stay in the queue", req.id);
                }
            }
        }

        let target_name = box_name
            .map(str::to_string)
            .unwrap_or_else(|| req.target.text());
        let pos = entry.map(|e| e.position).unwrap_or(0);
        return format!(
            "{}: no free slot on {target_name} now; position {pos}, ETA unknown; \
             use --wait DUR to stay in the queue",
            req.id
        );
    }

    let dur_text = format_duration(wait_until - req.submitted);
    let detail = if let Some(lr) = lock_reason {
        lr.to_string()
    } else if let Some(reason) = entry.and_then(|e| e.reason.as_deref()).filter(|s| !s.is_empty()) {
        reason.to_string()
    } else if let Some((bname, eta, pos)) = entry.and_then(|e| {
        e.box_name
            .as_deref()
            .zip(e.eta)
            .map(|(b, t)| (b, t, e.position))
    }) {
        match boxes.get(bname) {
            Some(b) if b.mode == "hold" => {
                format!("{} is held by the owner (ETA {})", b.name, hhmm(eta))
            }
            Some(b) if b.mode == "off" => format!("{} is off (ETA {})", b.name, hhmm(eta)),
            _ => format!("position {pos} on {bname}, ETA {}", hhmm(eta)),
        }
    } else {
        "no free slot".to_string()
    };

    format!("{}: the wait time ({dur_text}) ended; {detail}", req.id)
}

type StatusKey = (usize, Option<String>, Option<i64>, Option<String>);

/// Queue waiter that runs scheduler passes until start or refusal.
pub struct Waiter<'a> {
    store: &'a QueueStore,
    conf_dir: PathBuf,
    state_dir: PathBuf,
    pub request: Request,
    clock: &'a Clock,
    pass_s: f64,
    proc_override: Option<PathBuf>,

    last_epoch: Option<i64>,
    pub last_plan: Option<Plan>,
    pub last_entry: Option<PlanEntry>,
    last_boxes: BTreeMap<String, BoxConfig>,
    last_now: f64,
    last_lock_reason: Option<String>,

    last_status_key: Option<StatusKey>,
    last_eta_hhmm: Option<String>,
    next_update_real: Option<Instant>,
}

impl<'a> Waiter<'a> {
    pub fn new(
        store: &'a QueueStore,
        conf_dir: &Path,
        state_dir: &Path,
        request: Request,
        clock: &'a Clock,
        pass_s: f64,
    ) -> Self {
        Self {
            store,
            conf_dir: conf_dir.to_path_buf(),
            state_dir: state_dir.to_path_buf(),
            request,
            clock,
            pass_s,
            proc_override: None,
            last_epoch: None,
            last_plan: None,
            last_entry: None,
            last_boxes: BTreeMap::new(),
            last_now: 0.0,
            last_lock_reason: None,
            last_status_key: None,
            last_eta_hhmm: None,
            next_update_real: None,
        }
    }

    /// Run one locked scheduler pass and start the request if ready.
    pub fn pass_once(&mut self) -> BoxResult<Option<Started>> {
        let mut locked = self
            .store
            .lock_exclusive()
            .map_err(|e| BoxError::refused(format!("cannot lock queue: {e}")))?;

        let now = self.clock.now();
        let rnow = real_now();
        let mut state = locked.load();
        let mut dirty = locked.recovered.is_some();
        let boxes = config::load_boxes(&self.conf_dir);
        let qconf = config::load_queue_config(&self.conf_dir);

        let before_req_ids: Vec<String> = state.requests.iter().map(|r| r.id.clone()).collect();
        let before_tombs = state.tombstones.len();
        let new_tombs = cleanup::cleanup(
            &mut state,
            &boxes,
            &self.state_dir,
            now,
            rnow,
            &qconf,
            self.proc_override.as_deref(),
        );
        let after_req_ids: Vec<String> = state.requests.iter().map(|r| r.id.clone()).collect();
        if !new_tombs.is_empty()
            || state.tombstones.len() != before_tombs
            || after_req_ids != before_req_ids
        {
            dirty = true;
        }

        let req_id = self.request.id.clone();
        if state.find(&req_id).is_none() {
            let was_reset = self
                .last_epoch
                .is_some_and(|ep| state.reset_epoch != ep)
                || (self.last_epoch.is_none() && locked.recovered.as_deref() == Some("reset"));
            if was_reset {
                let mut restored = self.request.clone();
                restored.state = "waiting".to_string();
                restored.box_name = None;
                restored.started = None;
                if state.next_seq <= restored.seq {
                    state.next_seq = restored.seq + 1;
                }
                state.requests.push(restored.clone());
                self.request = restored;
                self.last_epoch = Some(state.reset_epoch);
                dirty = true;
                eprintln!(
                    "box: {} queue state was reset; the request is back in the queue",
                    self.request.id
                );
            } else {
                if dirty {
                    let _ = locked.save(&state);
                }
                if let Some(tomb) = find_tombstone(&state, &req_id) {
                    return Err(BoxError::new(tomb.code, format!("{req_id}: {}", tomb.reason)));
                }
                return Err(BoxError::new(
                    EX_REFUSED,
                    format!("{req_id}: the request was removed from the queue"),
                ));
            }
        } else {
            self.request = state.find(&req_id).unwrap().clone();
            self.last_epoch = Some(state.reset_epoch);
        }

        if let Some(drain_text) = config::drain_refusal(
            &self.request.target,
            &self.request.kind,
            self.request.slots,
            &boxes,
        ) {
            state.requests.retain(|r| r.id != req_id);
            state
                .tombstones
                .push(Tombstone::new(&req_id, &drain_text, now, EX_CANCELLED));
            let _ = locked.save(&state);
            return Err(BoxError::new(EX_CANCELLED, format!("{req_id}: {drain_text}")));
        }

        let hb_base = ((qconf.heartbeat_timeout as f64) / 4.0).clamp(0.5, 15.0);
        let hb_interval = hb_base * (0.6 + 0.04 * ((self.request.seq.rem_euclid(11)) as f64));
        if dirty || (rnow - self.request.heartbeat).abs() >= hb_interval {
            if let Some(req_mut) = state.find_mut(&req_id) {
                req_mut.heartbeat = rnow;
            }
            self.request.heartbeat = rnow;
            dirty = true;
        }

        let running = cleanup::collect_running(&state, &boxes, &self.state_dir, now, &qconf);
        let waiting = state.waiting();
        let plan = schedule::full_plan(now, &boxes, &running, &waiting, &qconf);
        for (rid, box_name) in &plan.freeze {
            if let Some(frozen_req) = state.find_mut(rid) {
                if !frozen_req.frozen || frozen_req.reserved_box.as_deref() != Some(box_name.as_str())
                {
                    frozen_req.frozen = true;
                    frozen_req.reserved_box = Some(box_name.clone());
                    dirty = true;
                }
            }
        }
        if let Some(cur_req) = state.find(&req_id) {
            self.request = cur_req.clone();
        }

        let entry = plan.entries.get(&req_id).cloned();
        let mut lock_reason: Option<String> = None;

        if schedule::starts_now(&plan, &req_id, now) {
            if let Some(ref bname) = entry.as_ref().and_then(|e| e.box_name.clone()) {
                let box_cfg = boxes[bname].clone();
                let bdir = box_dir(&self.state_dir, &box_cfg.name);
                if let Some((slots, locks)) = acquire_locks(&bdir, &box_cfg, &self.request, &qconf)
                {
                    let info = slot_info_entries(&self.request, &box_cfg, now);
                    for &slot_num in &slots {
                        liveness::write_slot_info(&bdir, slot_num, &info)
                            .map_err(|e| BoxError::refused(format!("cannot write slot info: {e}")))?;
                    }
                    if let Some(req_mut) = state.find_mut(&req_id) {
                        req_mut.state = "running".to_string();
                        req_mut.box_name = Some(box_cfg.name.clone());
                        req_mut.started = Some(now);
                        req_mut.slots = slots.len();
                        req_mut.heartbeat = rnow;
                        self.request = req_mut.clone();
                    }
                    locked
                        .save(&state)
                        .map_err(|e| BoxError::refused(format!("cannot save queue: {e}")))?;
                    self.last_plan = Some(plan);
                    self.last_entry = entry;
                    self.last_boxes = boxes;
                    self.last_now = now;
                    self.last_lock_reason = None;
                    return Ok(Some(Started {
                        request: self.request.clone(),
                        box_cfg,
                        slots,
                        locks,
                    }));
                }
                lock_reason = Some("slot busy (foreign process)".to_string());
            }
        }

        if let Some(wait_until) = self.request.wait_until {
            if now >= wait_until {
                state.requests.retain(|r| r.id != req_id);
                let _ = locked.save(&state);
                let msg = wait_expired_message(
                    &self.request,
                    entry.as_ref(),
                    &boxes,
                    lock_reason.as_deref(),
                );
                return Err(BoxError::new(EX_REFUSED, msg));
            }
        }

        if dirty {
            if let Some(req_mut) = state.find_mut(&req_id) {
                req_mut.heartbeat = rnow;
            }
            let _ = locked.save(&state);
        }

        self.last_plan = Some(plan);
        self.last_entry = entry;
        self.last_boxes = boxes;
        self.last_now = now;
        self.last_lock_reason = lock_reason;
        Ok(None)
    }

    fn effective_status(&self, entry: &PlanEntry) -> (Option<f64>, Option<i64>, Option<String>) {
        if let Some(ref lr) = self.last_lock_reason {
            return (None, None, Some(lr.clone()));
        }
        let Some(eta) = entry.eta else {
            return (
                None,
                None,
                annotate_reason(entry.reason.as_deref(), &self.last_boxes),
            );
        };
        let eta_min = (eta / 60.0).floor() as i64;
        let reason = if let Some(ref r) = entry.reason {
            if !r.is_empty() {
                Some(r.clone())
            } else {
                None
            }
        } else if let Some(ref bname) = entry.box_name {
            self.last_boxes.get(bname).and_then(|b| {
                if b.mode != "shared" {
                    Some(box_mode_text(b))
                } else {
                    None
                }
            })
        } else {
            None
        };
        (Some(eta), Some(eta_min), reason)
    }

    fn format_status_line(
        &self,
        entry: &PlanEntry,
        now: f64,
        effective_eta: Option<f64>,
        effective_reason: Option<&str>,
        first: bool,
    ) -> String {
        let req = &self.request;
        let head = if first {
            format!(
                "box: {} queued ({}, est {}, target {}); position {}",
                req.id,
                crate::views::kind_label(&req.kind, req.slots),
                format_duration(req.est_s as f64),
                req.target.text(),
                entry.position
            )
        } else {
            format!("box: {} position {}", req.id, entry.position)
        };

        let Some(eta) = effective_eta else {
            let reason = effective_reason.unwrap_or("unknown");
            return format!("{head}; ETA unknown ({reason}); still queued");
        };

        let mut parts = vec![head];
        if let Some(ref bname) = entry.box_name {
            parts.push(format!("probable box {bname}"));
        }

        let new_hhmm = hhmm(eta);
        let in_text = in_duration(eta, now);
        let mut eta_text = if !first
            && self
                .last_eta_hhmm
                .as_deref()
                .is_some_and(|prev| prev != new_hhmm)
        {
            format!(
                "ETA {} -> {new_hhmm} (in {in_text})",
                self.last_eta_hhmm.as_deref().unwrap_or("")
            )
        } else {
            format!("ETA {new_hhmm} (in {in_text})")
        };
        if let Some(latest) = entry.eta_latest {
            eta_text = format!("{eta_text}, latest {}", hhmm(latest));
        }
        parts.push(eta_text);

        if let Some(reason) = effective_reason {
            if !reason.is_empty() {
                parts.push(reason.to_string());
            }
        }
        parts.join("; ")
    }

    fn maybe_print_status(&mut self) {
        let Some(entry) = self.last_entry.clone() else {
            return;
        };
        let (effective_eta, eta_min, effective_reason) = self.effective_status(&entry);
        let key: StatusKey = (
            entry.position,
            entry.box_name.clone(),
            eta_min,
            effective_reason.clone(),
        );
        let now_mono = Instant::now();

        if self.last_status_key.as_ref() == Some(&key)
            && self.next_update_real.is_some_and(|next| now_mono < next)
        {
            return;
        }

        let first = self.last_status_key.is_none();
        let line = self.format_status_line(
            &entry,
            self.last_now,
            effective_eta,
            effective_reason.as_deref(),
            first,
        );
        eprintln!("{line}");
        self.last_status_key = Some(key);
        self.last_eta_hhmm = effective_eta.map(hhmm);
        let poll_s = schedule::poll_after(effective_eta, self.last_now);
        let real_poll = self.clock.real(poll_s as f64).max(0.0);
        self.next_update_real = Some(now_mono + Duration::from_secs_f64(real_poll));
    }

    /// Wait in the queue until the request starts or returns BoxError.
    pub fn wait(&mut self, sigs: &SignalGuard) -> BoxResult<Started> {
        loop {
            if sigs.is_cancelled() {
                return Err(BoxError::new(
                    EX_CANCELLED,
                    format!("{}: cancelled", self.request.id),
                ));
            }
            if let Some(started) = self.pass_once()? {
                return Ok(started);
            }
            self.maybe_print_status();
            if self.pass_s > 0.0 {
                let end = Instant::now() + Duration::from_secs_f64(self.pass_s);
                loop {
                    if sigs.is_cancelled() {
                        return Err(BoxError::new(
                            EX_CANCELLED,
                            format!("{}: cancelled", self.request.id),
                        ));
                    }
                    let now_mono = Instant::now();
                    if now_mono >= end {
                        break;
                    }
                    let rem = (end - now_mono).as_secs_f64();
                    std::thread::sleep(Duration::from_secs_f64(rem.min(RUN_POLL_S)));
                }
            }
        }
    }

    /// Remove the own request in state 'waiting' from queue.json without a tombstone.
    pub fn withdraw(&self) {
        let Ok(mut locked) = self.store.lock_exclusive() else {
            return;
        };
        let mut state = locked.load();
        let before = state.requests.len();
        state
            .requests
            .retain(|req| !(req.id == self.request.id && req.state == "waiting"));
        if state.requests.len() != before {
            let _ = locked.save(&state);
        }
    }
}

/// Format the start line with box, class, epoch, start time, and hard limit.
pub fn start_line(started: &Started, clock: &Clock, qconf: &QueueConfig) -> String {
    let req = &started.request;
    let box_cfg = &started.box_cfg;
    let start_ts = req.started.unwrap_or_else(|| clock.now());
    let hard_s = if req.hard_s > 0 {
        req.hard_s
    } else {
        qconf.hard_s(req.est_s)
    };
    let hard_ts = start_ts + (hard_s as f64);
    let meta = if !box_cfg.perf_epoch.is_empty() {
        format!("class {}, perf_epoch {}", box_cfg.cls, box_cfg.perf_epoch)
    } else {
        format!("class {}", box_cfg.cls)
    };
    format!(
        "box: {} starts on {} ({meta}) at {}; hard limit {}",
        req.id,
        box_cfg.name,
        hhmmss(start_ts),
        hhmmss(hard_ts)
    )
}

/// Run pushes, cmd through the remote wrapper, and pulls, then return (exit_code, reason).
#[allow(clippy::too_many_arguments)]
pub fn run_job(
    started: &Started,
    cmd: &str,
    clock: &Clock,
    sigs: &SignalGuard,
    push: &[String],
    pull: &[String],
    cwd: Option<&str>,
    quiet: bool,
) -> (i32, String) {
    if sigs.is_cancelled() {
        return (EX_CANCELLED, "cancelled".to_string());
    }

    let req = &started.request;
    let box_cfg = &started.box_cfg;
    let start_ts = req.started.unwrap_or_else(|| clock.now());
    let est_s = req.est_s;
    let hard_s = req.hard_s;
    let est_real_s = clock.real(est_s as f64);
    let hard_real_s = clock.real(hard_s as f64);

    let line = start_line(started, clock, &QueueConfig::default());
    if !quiet {
        println!("{line}");
        let _ = std::io::stdout().flush();
    }
    eprintln!("{line}");

    if !push.is_empty() {
        let push_rc = box_copy::run_transfers(box_cfg, push, "push");
        if push_rc != 0 {
            eprintln!(
                "box: {} push failed (exit {push_rc}); the command does not run",
                req.id
            );
            return (push_rc, "push failed".to_string());
        }
    }

    let (mut rc, reason) = if sigs.is_cancelled() {
        (EX_CANCELLED, "cancelled".to_string())
    } else {
        let (cpus, cpu_quota, threads) =
            remote::slot_resources(box_cfg, Some(&started.slots), false);
        let run_cwd: Option<&str> = match cwd {
            Some(c) => Some(c),
            None if box_cfg.preserve_cwd => Some(req.cwd.as_str()),
            None => None,
        };
        let slots_str: Option<String> = if cpus.is_some()
            || cpu_quota.is_some()
            || threads.is_some()
            || (box_cfg.os != "darwin" && !box_cfg.cgroup_slice.is_empty())
        {
            Some(
                started
                    .slots
                    .iter()
                    .map(usize::to_string)
                    .collect::<Vec<_>>()
                    .join(","),
            )
        } else {
            None
        };
        let env = remote::job_env(
            &box_cfg.name,
            &req.id,
            est_s,
            hard_s,
            slots_str.as_deref(),
            cpus.as_deref(),
            threads,
        );
        let argv = match remote::remote_command(
            box_cfg,
            cmd,
            &env,
            hard_real_s,
            60.0,
            30.0,
            run_cwd,
            cpus.as_deref(),
            cpu_quota.as_deref(),
        ) {
            Ok(a) => a,
            Err(e) => {
                eprintln!("box: {e}");
                return (EX_USAGE, "error".to_string());
            }
        };

        let start_mono = Instant::now();
        let mut child = match Command::new(&argv[0])
            .args(&argv[1..])
            .stdin(Stdio::piped())
            .spawn()
        {
            Ok(c) => c,
            Err(e) => {
                eprintln!("box: cannot run '{}': {e}", argv[0]);
                return (127, "error".to_string());
            }
        };
        let mut child_stdin = child.stdin.take();

        let mut est_warned = false;
        let est_deadline = start_mono + Duration::from_secs_f64(est_real_s.max(0.0));
        let guard_deadline =
            start_mono + Duration::from_secs_f64((hard_real_s + LOCAL_GUARD_DELAY_S).max(0.0));
        let mut stop_kind: Option<&str> = None;
        let mut stop_stage = 0u8;
        let mut next_escalate = start_mono;

        let status = loop {
            match child.try_wait() {
                Ok(Some(st)) => break Some(st),
                Ok(None) => {}
                Err(_) => break None,
            }

            let now_mono = Instant::now();
            if !est_warned && stop_stage == 0 && now_mono >= est_deadline {
                eprintln!(
                    "box: {} passed its estimate (est {}); hard limit {}",
                    req.id,
                    format_duration(est_s as f64),
                    hhmmss(start_ts + (hard_s as f64))
                );
                est_warned = true;
            }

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

            let next_event = if stop_stage == 0 && !est_warned {
                est_deadline.min(guard_deadline)
            } else if stop_stage == 1 || stop_stage == 2 {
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

        let child_rc = match status {
            Some(st) => match st.code() {
                Some(code) => code,
                None => st.signal().map(|s| 128 + s).unwrap_or(1),
            },
            None => 1,
        };

        if stop_kind == Some("cancelled") || sigs.is_cancelled() {
            (EX_CANCELLED, "cancelled".to_string())
        } else if stop_kind == Some("guard")
            || (child_rc == 124 && elapsed_real >= hard_real_s - 1.0)
        {
            eprintln!(
                "box: {} stopped at its hard limit (est {}, hard {})",
                req.id,
                format_duration(est_s as f64),
                format_duration(hard_s as f64)
            );
            (EX_HARDLIMIT, "hard limit".to_string())
        } else {
            (child_rc, "done".to_string())
        }
    };

    if !pull.is_empty() {
        let pull_rc = box_copy::run_transfers(box_cfg, pull, "pull");
        if pull_rc != 0 {
            eprintln!("box: {} pull failed (exit {pull_rc})", req.id);
            if rc == 0 {
                rc = pull_rc;
            }
        }
    }

    (rc, reason)
}

/// Remove the finished request, append history, clear slot info, and release locks.
pub fn finish(
    store: &QueueStore,
    state_dir: &Path,
    mut started: Started,
    rc: i32,
    reason: &str,
    clock: &Clock,
) {
    let req = &started.request;
    let bdir = box_dir(state_dir, &started.box_cfg.name);

    if let Ok(mut locked) = store.lock_exclusive() {
        let mut state = locked.load();
        let now = clock.now();
        let started_ts = req.started.unwrap_or(now);
        let real_s = ((now - started_ts).round_ties_even() as i64).max(0);

        state.requests.retain(|r| r.id != req.id);

        let mut m = Map::new();
        m.insert("id".to_string(), Value::String(req.id.clone()));
        m.insert("seq".to_string(), Value::from(req.seq));
        m.insert("agent".to_string(), Value::String(req.agent.clone()));
        m.insert("project".to_string(), Value::String(req.project.clone()));
        m.insert("label".to_string(), Value::String(req.label.clone()));
        m.insert("kind".to_string(), Value::String(req.kind.clone()));
        m.insert("slots".to_string(), Value::from(started.slots.len() as u64));
        m.insert(
            "box".to_string(),
            Value::String(started.box_cfg.name.clone()),
        );
        m.insert("est_s".to_string(), Value::from(req.est_s));
        m.insert("hard_s".to_string(), Value::from(req.hard_s));
        m.insert("start".to_string(), Value::String(iso(started_ts)));
        m.insert("end".to_string(), Value::String(iso(now)));
        m.insert("real_s".to_string(), Value::from(real_s));
        m.insert("rc".to_string(), Value::from(rc));
        m.insert("reason".to_string(), Value::String(reason.to_string()));
        let _ = History::new(state_dir).append(&m);

        for &slot_num in &started.slots {
            liveness::remove_slot_info(&bdir, slot_num);
        }

        let _ = locked.save(&state);
        started.locks.clear();
    } else {
        started.locks.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_timeout_est_parsing() {
        assert_eq!(timeout_est("timeout 85m bash run.sh"), Some(5100));
        assert_eq!(timeout_est("timeout -k 60 85m bash run.sh"), Some(5100));
        assert_eq!(
            timeout_est("timeout --signal=TERM --preserve-status 10m echo hi"),
            Some(600)
        );
        assert_eq!(timeout_est("timeout -k60 5m true"), Some(300));
        assert_eq!(timeout_est("gtimeout 85m bash run.sh"), Some(5100));
        assert_eq!(timeout_est("gtimeout -k 60 5m true"), Some(300));
        assert_eq!(timeout_est("echo timeout 5m"), None);
    }

    #[test]
    fn test_validate_need() {
        let mut w1 = BoxConfig::default_for("worker-01");
        w1.mode = "shared".to_string();
        w1.os = "linux".to_string();
        w1.arch = "x86_64".to_string();
        w1.mem_gb = Some(32);
        w1.slots = 2;

        let mut mac = BoxConfig::default_for("macos-01");
        mac.mode = "shared".to_string();
        mac.os = "darwin".to_string();
        mac.arch = "arm64".to_string();
        mac.mem_gb = Some(32);
        mac.slots = 2;

        let mut boxes = BTreeMap::new();
        boxes.insert("worker-01".to_string(), w1);
        boxes.insert("macos-01".to_string(), mac);
        let qconf = QueueConfig::default();

        let bad_args = RunArgs {
            need: vec!["mem=64g".to_string()],
            kind: "shared".to_string(),
            est_text: Some("5m".to_string()),
            cmd: "true".to_string(),
            ..RunArgs::default()
        };
        let err = validate(&bad_args, &boxes, &qconf).unwrap_err();
        assert_eq!(err.code, EX_USAGE);
        assert!(err.message.starts_with("no box satisfies --need"));

        let ok_args = RunArgs {
            need: vec!["arch=arm64".to_string()],
            kind: "shared".to_string(),
            est_text: Some("5m".to_string()),
            cmd: "true".to_string(),
            ..RunArgs::default()
        };
        let val = validate(&ok_args, &boxes, &qconf).unwrap();
        assert_eq!(val.target.boxes, None);
        assert_eq!(val.target.cls, None);
        assert!(val.target.tags.is_empty());
        assert_eq!(val.target.need.arch.as_deref(), Some("arm64"));
    }
}
