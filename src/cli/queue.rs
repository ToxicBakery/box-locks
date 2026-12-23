//! CLI parser and entry point for box-queue.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{Map, Value};

use crate::cleanup;
use crate::cli::{split_opt, wants_help};
use crate::clock::{hhmm, real_now, Clock};
use crate::config;
use crate::duration::{format_duration, parse_duration};
use crate::errors::{BoxError, BoxResult, EX_CANCELLED};
use crate::hint;
use crate::history::{self, History};
use crate::identity;
use crate::liveness;
use crate::model::{PlanEntry, QueueState, Request, Tombstone};
use crate::platform;
use crate::schedule;
use crate::store::QueueStore;
use crate::views::{self, Snapshot};

const MIN_EST_S: i64 = 60;
const CEIL_EPS: f64 = 1e-9;
const QUEUE_SUBCOMMANDS: &[&str] = &["cancel", "bump", "move", "retarget", "set"];
const HISTORY_HEADERS: [&str; 7] = ["id", "label", "box", "est", "real", "ratio", "rc"];
const HISTORY_MIN_WIDTHS: [usize; 6] = [4, 5, 4, 4, 4, 5];
const QUEUE_VALUE_OPTIONS: &[&str] = &[
    "--any",
    "--tag",
    "--need",
    "--slots",
    "--est",
    "--label",
    "--reason",
    "--priority",
    "--before",
    "--box",
];
const QUEUE_USAGE: &str = "usage: box-queue [TARGET] [--json] | \
    --what-if [TARGET] [--any LIST] [--tag TAG]... [--need K=V]... [--exclusive | --slots N] --est DUR [--json] | \
    --history [--label L] [--json] | \
    cancel <id> [--reason TEXT] | \
    bump <id> [--priority N] | \
    move <id> --before <id2> | \
    retarget <id> --box NAME|@class | \
    set <id> (--limit-free | --est DUR)";

const QUEUE_HELP: &str = "\
usage:
  box-queue [TARGET] [--json]
  box-queue --what-if [TARGET] [--any LIST] [--tag TAG]... [--need K=V]... [--exclusive | --slots N] --est DUR [--json]
  box-queue --history [--label L] [--json]
  box-queue cancel <id> [--reason TEXT]
  box-queue bump <id> [--priority N]
  box-queue move <id> --before <id2>
  box-queue retarget <id> --box <name>|@class
  box-queue set <id> [--limit-free] [--est DUR]

Show, test, or change the box queue.

Views:
  [TARGET] [--json]   Show active jobs and queued requests in scheduler order.
  --what-if           Calculate the probable box and ETA without a submit.
  --history           Show finished jobs and real/est ratios (filter with --label).

Actions:
  cancel <id>         Cancel own request, or any request with BOX_LEAD_ADMIN=1.
  bump <id>           Set priority (default 10; needs BOX_LEAD_ADMIN=1).
  move <id>           Place <id> before --before <id2> (needs BOX_LEAD_ADMIN=1).
  retarget <id>       Change the target to --box NAME|@class (needs BOX_LEAD_ADMIN=1).
  set <id>            Set --limit-free (owner) or --est DUR (owner, or own queued).

Options:
  --need K=V[,K=V]     Require box facts: os, arch, mem (20g, 512m), threads,
                       gpu (any, amd, nvidia, intel, apple), vram (16g).
                       gpu and vram select a box. They do not reserve the GPU.
                       Use it with a target, or alone to select from all boxes.
  -h, --help          Show this help text and exit.";

#[derive(Debug, Clone, Default)]
pub struct QueueArgs {
    pub action: String,
    pub target: Option<String>,
    pub as_json: bool,
    pub any_list: Option<Vec<String>>,
    pub tags: Vec<String>,
    pub need: Vec<String>,
    pub exclusive: bool,
    pub slots: Option<usize>,
    pub est_text: Option<String>,
    pub label: Option<String>,
    pub req_id: Option<String>,
    pub reason: Option<String>,
    pub priority: i64,
    pub before_id: Option<String>,
    pub box_arg: Option<String>,
    pub limit_free: bool,
}

fn take_opt_value<'a>(
    argv: &'a [String],
    index: usize,
    opt: &str,
    eq_val: Option<&'a str>,
    has_eq: bool,
) -> BoxResult<(&'a str, usize)> {
    if has_eq {
        return Ok((eq_val.unwrap_or(""), index + 1));
    }
    if index + 1 >= argv.len() {
        return Err(BoxError::usage(format!("{opt} needs a value")));
    }
    Ok((argv[index + 1].as_str(), index + 2))
}

fn parse_any_value(val: &str) -> BoxResult<Vec<String>> {
    let parts: Vec<String> = val.split(',').map(|s| s.trim().to_string()).collect();
    if parts.is_empty() || parts.iter().any(String::is_empty) {
        return Err(BoxError::usage(format!("bad --any value '{val}'")));
    }
    Ok(parts)
}

fn parse_queue_subcommand(subcmd: &str, rest: &[String]) -> BoxResult<QueueArgs> {
    let mut req_id: Option<String> = None;
    let mut reason: Option<String> = None;
    let mut priority = 10i64;
    let mut before_id: Option<String> = None;
    let mut box_arg: Option<String> = None;
    let mut limit_free = false;
    let mut est_text: Option<String> = None;

    let mut i = 0usize;
    while i < rest.len() {
        let arg = rest[i].as_str();
        if arg == "-h" || arg == "--help" {
            return Err(BoxError::usage(QUEUE_USAGE));
        }
        if !arg.starts_with('-') {
            if req_id.is_some() {
                return Err(BoxError::usage(format!("unexpected argument '{arg}'")));
            }
            req_id = Some(arg.to_string());
            i += 1;
            continue;
        }

        let (opt, eq_val, has_eq) = split_opt(arg);

        if subcmd == "cancel" && opt == "--reason" {
            let (val, next_i) = take_opt_value(rest, i, opt, eq_val, has_eq)?;
            i = next_i;
            let cleaned = val.trim();
            reason = if cleaned.is_empty() {
                None
            } else {
                Some(cleaned.to_string())
            };
            continue;
        }

        if subcmd == "bump" && opt == "--priority" {
            let (val, next_i) = take_opt_value(rest, i, opt, eq_val, has_eq)?;
            i = next_i;
            if val.is_empty() {
                return Err(BoxError::usage("--priority needs a value"));
            }
            priority = val
                .parse::<i64>()
                .map_err(|_| BoxError::usage(format!("bad --priority value '{val}'")))?;
            continue;
        }

        if subcmd == "move" && opt == "--before" {
            let (val, next_i) = take_opt_value(rest, i, opt, eq_val, has_eq)?;
            i = next_i;
            if val.is_empty() {
                return Err(BoxError::usage("--before needs a value"));
            }
            before_id = Some(val.to_string());
            continue;
        }

        if subcmd == "retarget" && opt == "--box" {
            let (val, next_i) = take_opt_value(rest, i, opt, eq_val, has_eq)?;
            i = next_i;
            if val.is_empty() {
                return Err(BoxError::usage("--box needs a value"));
            }
            box_arg = Some(val.to_string());
            continue;
        }

        if subcmd == "set" && opt == "--limit-free" {
            if has_eq {
                return Err(BoxError::usage(format!("option '{opt}' takes no value")));
            }
            limit_free = true;
            i += 1;
            continue;
        }

        if subcmd == "set" && opt == "--est" {
            let (val, next_i) = take_opt_value(rest, i, opt, eq_val, has_eq)?;
            i = next_i;
            if val.is_empty() {
                return Err(BoxError::usage("--est needs a value"));
            }
            est_text = Some(val.to_string());
            continue;
        }

        return Err(BoxError::usage(format!("unknown option '{arg}'")));
    }

    if req_id.is_none() {
        return Err(BoxError::usage(format!("{subcmd} needs a request id")));
    }
    if subcmd == "move" && before_id.is_none() {
        return Err(BoxError::usage("move needs --before <id>"));
    }
    if subcmd == "retarget" && box_arg.is_none() {
        return Err(BoxError::usage("retarget needs --box NAME|@class"));
    }
    if subcmd == "set" && !limit_free && est_text.is_none() {
        return Err(BoxError::usage("set needs --limit-free or --est DUR"));
    }

    Ok(QueueArgs {
        action: subcmd.to_string(),
        req_id,
        reason,
        priority,
        before_id,
        box_arg,
        limit_free,
        est_text,
        ..QueueArgs::default()
    })
}

pub fn parse_queue_args(argv: &[String]) -> BoxResult<QueueArgs> {
    if let Some(first) = argv.first() {
        if first == "-h" || first == "--help" {
            return Err(BoxError::usage(QUEUE_USAGE));
        }
        if QUEUE_SUBCOMMANDS.contains(&first.as_str()) {
            return parse_queue_subcommand(first, &argv[1..]);
        }
    }

    let mut target: Option<String> = None;
    let mut as_json = false;
    let mut seen_what_if = false;
    let mut seen_history = false;
    let mut exclusive = false;
    let mut slots: Option<usize> = None;
    let mut any_list: Option<Vec<String>> = None;
    let mut tags: Vec<String> = Vec::new();
    let mut need: Vec<String> = Vec::new();
    let mut est_text: Option<String> = None;
    let mut label: Option<String> = None;

    let mut i = 0usize;
    while i < argv.len() {
        let arg = argv[i].as_str();
        if arg == "-h" || arg == "--help" {
            return Err(BoxError::usage(QUEUE_USAGE));
        }
        if !arg.starts_with('-') {
            if target.is_some() {
                return Err(BoxError::usage(format!("unexpected argument '{arg}'")));
            }
            target = Some(arg.to_string());
            i += 1;
            continue;
        }

        let (opt, eq_val, has_eq) = split_opt(arg);

        if matches!(opt, "--json" | "--what-if" | "--history" | "--exclusive") {
            if has_eq {
                return Err(BoxError::usage(format!("option '{opt}' takes no value")));
            }
            match opt {
                "--json" => as_json = true,
                "--what-if" => seen_what_if = true,
                "--history" => seen_history = true,
                "--exclusive" => exclusive = true,
                _ => {}
            }
            i += 1;
            continue;
        }

        if matches!(
            opt,
            "--any" | "--tag" | "--need" | "--slots" | "--est" | "--label"
        ) {
            let (val, next_i) = take_opt_value(argv, i, opt, eq_val, has_eq)?;
            i = next_i;
            if val.is_empty() {
                return Err(BoxError::usage(format!("{opt} needs a value")));
            }
            match opt {
                "--any" => {
                    let parts = parse_any_value(val)?;
                    any_list.get_or_insert_with(Vec::new).extend(parts);
                }
                "--tag" => tags.push(val.to_string()),
                "--need" => need.push(val.to_string()),
                "--slots" => {
                    let parsed: i64 = val
                        .parse()
                        .map_err(|_| BoxError::usage(format!("bad --slots value '{val}'")))?;
                    if parsed < 1 {
                        return Err(BoxError::usage(format!("bad --slots value '{val}'")));
                    }
                    slots = Some(parsed as usize);
                }
                "--est" => est_text = Some(val.to_string()),
                "--label" => label = Some(val.to_string()),
                _ => {}
            }
            continue;
        }

        return Err(BoxError::usage(format!("unknown option '{arg}'")));
    }

    if seen_what_if && seen_history {
        return Err(BoxError::usage(
            "cannot use --what-if and --history together",
        ));
    }

    if seen_history {
        if target.is_some()
            || any_list.is_some()
            || !tags.is_empty()
            || !need.is_empty()
            || exclusive
            || slots.is_some()
            || est_text.is_some()
        {
            return Err(BoxError::usage("option is not valid with --history"));
        }
        return Ok(QueueArgs {
            action: "history".to_string(),
            label,
            as_json,
            ..QueueArgs::default()
        });
    }

    if seen_what_if {
        if label.is_some() {
            return Err(BoxError::usage("cannot use --label with --what-if"));
        }
        if exclusive && slots.is_some() {
            return Err(BoxError::usage(
                "cannot use --exclusive and --slots together",
            ));
        }
        if est_text.is_none() {
            return Err(BoxError::usage("--what-if needs --est DUR"));
        }
        return Ok(QueueArgs {
            action: "what-if".to_string(),
            target,
            as_json,
            any_list,
            tags,
            need,
            exclusive,
            slots,
            est_text,
            ..QueueArgs::default()
        });
    }

    if label.is_some() {
        return Err(BoxError::usage("cannot use --label without --history"));
    }
    if any_list.is_some() {
        return Err(BoxError::usage("cannot use --any without --what-if"));
    }
    if !tags.is_empty() {
        return Err(BoxError::usage("cannot use --tag without --what-if"));
    }
    if !need.is_empty() {
        return Err(BoxError::usage("cannot use --need without --what-if"));
    }
    if exclusive {
        return Err(BoxError::usage("cannot use --exclusive without --what-if"));
    }
    if slots.is_some() {
        return Err(BoxError::usage("cannot use --slots without --what-if"));
    }
    if est_text.is_some() {
        return Err(BoxError::usage("cannot use --est without --what-if"));
    }

    Ok(QueueArgs {
        action: "show".to_string(),
        target,
        as_json,
        ..QueueArgs::default()
    })
}

fn parse_est_seconds(text: &str) -> BoxResult<i64> {
    let parsed = parse_duration(text, 'm', false)
        .map_err(|_| BoxError::usage(format!("bad --est value '{text}'")))?
        .ok_or_else(|| BoxError::usage(format!("bad --est value '{text}'")))?;
    if parsed < MIN_EST_S {
        return Err(BoxError::usage(format!(
            "estimate {} is too short (minimum 1m)",
            format_duration(parsed as f64)
        )));
    }
    Ok(parsed)
}

fn hhmm_ceil(value: f64) -> String {
    let rounded = ((value - CEIL_EPS) / 60.0).ceil() * 60.0;
    hhmm(rounded)
}

fn filter_snapshot(snap: &Snapshot, target_boxes: &[String]) -> Snapshot {
    let target_set: HashSet<&str> = target_boxes.iter().map(String::as_str).collect();
    let filtered_boxes = snap
        .boxes
        .iter()
        .filter(|(k, _)| target_set.contains(k.as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let filtered_running = snap
        .running
        .iter()
        .filter(|j| target_set.contains(j.box_name.as_str()))
        .cloned()
        .collect();
    let filtered_slots = snap
        .slots
        .iter()
        .filter(|(k, _)| target_set.contains(k.as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let filtered_light = snap
        .light
        .iter()
        .filter(|(k, _)| target_set.contains(k.as_str()))
        .map(|(k, &v)| (k.clone(), v))
        .collect();
    let filtered_copies = snap
        .copies
        .iter()
        .filter(|(k, _)| target_set.contains(k.as_str()))
        .map(|(k, &v)| (k.clone(), v))
        .collect();

    let mut filtered_requests = Vec::new();
    for req in &snap.state.requests {
        if req.state == "waiting" {
            let cands = config::request_candidates(&req.target, &req.kind, req.slots, &snap.boxes);
            if cands.iter().any(|b| target_set.contains(b.as_str())) {
                filtered_requests.push(req.clone());
            }
        } else if req.state == "running"
            && req
                .box_name
                .as_deref()
                .is_some_and(|b| target_set.contains(b))
        {
            filtered_requests.push(req.clone());
        }
    }

    let filtered_state = QueueState {
        version: snap.state.version,
        next_seq: snap.state.next_seq,
        reset_epoch: snap.state.reset_epoch,
        requests: filtered_requests,
        tombstones: snap.state.tombstones.clone(),
        extra: snap.state.extra.clone(),
    };

    Snapshot {
        now: snap.now,
        boxes: filtered_boxes,
        qconf: snap.qconf.clone(),
        state: filtered_state,
        running: filtered_running,
        plan: snap.plan.clone(),
        slots: filtered_slots,
        light: filtered_light,
        light_stats: snap
            .light_stats
            .iter()
            .filter(|(k, _)| target_set.contains(k.as_str()))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        copies: filtered_copies,
    }
}

fn format_what_if_text(entry: &PlanEntry, now: f64) -> String {
    if let (Some(ref bname), Some(eta)) = (&entry.box_name, entry.eta) {
        let tilde = if entry.approximate { "~" } else { "" };
        let in_text = views::rel_duration(eta, now);
        let mut eta_part = format!("ETA {tilde}{} (in {in_text})", hhmm(eta));
        if let Some(latest) = entry.eta_latest {
            eta_part = format!("{eta_part}, latest {}", hhmm_ceil(latest));
        }
        return format!(
            "what-if: probable box {bname}; position {}; {eta_part}",
            entry.position
        );
    }

    if let Some(eta) = entry.eta {
        let tilde = if entry.approximate { "~" } else { "" };
        let in_text = views::rel_duration(eta, now);
        let reason_part = entry
            .reason
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(|r| format!(" ({r})"))
            .unwrap_or_default();
        return format!(
            "what-if: no box; position {}; ETA {tilde}{} (in {in_text}){reason_part}",
            entry.position,
            hhmm(eta)
        );
    }

    let reason_part = entry
        .reason
        .as_deref()
        .filter(|s| !s.is_empty())
        .map(|r| format!(" ({r})"))
        .unwrap_or_default();
    format!(
        "what-if: no box; position {}; ETA unknown{reason_part}",
        entry.position
    )
}

fn as_finite_f64(value: Option<&Value>) -> Option<f64> {
    let v = value?;
    if v.is_boolean() {
        return None;
    }
    let f = v.as_f64()?;
    if f.is_finite() {
        Some(f)
    } else {
        None
    }
}

fn format_history_text(
    entries: &[Map<String, Value>],
    label: Option<&str>,
    median_ratio: Option<f64>,
) -> String {
    let mut lines: Vec<String> = Vec::new();
    if entries.is_empty() {
        lines.push("history: (empty)".to_string());
    } else {
        let mut rows: Vec<[String; 7]> = Vec::new();
        for item in entries {
            let req_id = item
                .get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("-")
                .to_string();
            let label_cell = item
                .get("label")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("-")
                .to_string();
            let box_cell = item
                .get("box")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or("-")
                .to_string();

            let est_s = as_finite_f64(item.get("est_s"));
            let real_s = as_finite_f64(item.get("real_s"));
            let est_cell = est_s
                .filter(|&v| v >= 0.0)
                .map(format_duration)
                .unwrap_or_else(|| "-".to_string());
            let real_cell = real_s
                .filter(|&v| v >= 0.0)
                .map(format_duration)
                .unwrap_or_else(|| "-".to_string());
            let ratio_cell = match (est_s, real_s) {
                (Some(e), Some(r)) if e > 0.0 && r >= 0.0 => format!("{:.2}x", r / e),
                _ => "-".to_string(),
            };

            let rc_cell = match item.get("rc") {
                Some(v) if !v.is_boolean() && v.as_i64().is_some() => {
                    v.as_i64().unwrap().to_string()
                }
                _ if item.get("end").and_then(Value::as_str) == Some("lost") => "lost".to_string(),
                _ => "-".to_string(),
            };

            rows.push([
                req_id, label_cell, box_cell, est_cell, real_cell, ratio_cell, rc_cell,
            ]);
        }

        let header_row: [String; 7] = HISTORY_HEADERS.map(str::to_string);
        let mut all_rows = Vec::with_capacity(rows.len() + 1);
        all_rows.push(header_row);
        all_rows.extend(rows);

        let mut widths = [0usize; 6];
        for col in 0..6 {
            let max_cell = all_rows.iter().map(|r| r[col].len()).max().unwrap_or(0);
            widths[col] = HISTORY_MIN_WIDTHS[col].max(max_cell);
        }
        for row in all_rows {
            let mut padded = Vec::with_capacity(7);
            for col in 0..6 {
                let w = widths[col];
                padded.push(format!("{:<w$}", row[col]));
            }
            padded.push(row[6].clone());
            lines.push(padded.join("  "));
        }
    }

    if let Some(lbl) = label {
        if let Some(med) = median_ratio {
            lines.push(format!("median ratio ({lbl}): {med:.2}x"));
        } else {
            lines.push(format!("median ratio ({lbl}): -"));
        }
    }

    let summary = history::pin_summary(entries);
    if summary.with_data > 0 {
        let pct = (((summary.pinned as f64) * 100.0) / (summary.with_data as f64)).round() as u64;
        let pinned_wait = summary
            .median_wait_pinned_s
            .map(format_duration)
            .unwrap_or_else(|| "-".to_string());
        let other_wait = summary
            .median_wait_other_s
            .map(format_duration)
            .unwrap_or_else(|| "-".to_string());
        lines.push(format!(
            "pinned: {} of {} jobs ({pct}%); median wait: pinned {pinned_wait}, other {other_wait}",
            summary.pinned, summary.with_data
        ));
    }

    lines.join("\n")
}

fn require_admin(admin: bool, action: &str) -> BoxResult<()> {
    if !admin {
        return Err(BoxError::usage(format!("{action} needs BOX_LEAD_ADMIN=1")));
    }
    Ok(())
}

/// Run the box-queue command and return its exit code.
pub fn main_queue(argv: &[String], env: &HashMap<String, String>) -> i32 {
    if wants_help(argv, QUEUE_VALUE_OPTIONS) {
        println!("{QUEUE_HELP}");
        return 0;
    }
    match main_queue_inner(argv, env) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("box: {}", err.message);
            err.code
        }
    }
}

fn main_queue_inner(argv: &[String], env: &HashMap<String, String>) -> BoxResult<i32> {
    let args = parse_queue_args(argv)?;
    let cdir = config::conf_dir(env);
    let sdir = config::state_dir(env);

    if args.action == "history" {
        let hist = History::new(&sdir);
        let all_entries = hist.entries();
        let (entries, median_ratio) = if let Some(ref lbl) = args.label {
            let filtered: Vec<Map<String, Value>> = all_entries
                .into_iter()
                .filter(|item| item.get("label").and_then(Value::as_str) == Some(lbl.as_str()))
                .collect();
            let med = hist.ratio(lbl, 5);
            (filtered, med)
        } else {
            (all_entries, None)
        };
        if args.as_json {
            let val = Value::Array(entries.into_iter().map(Value::Object).collect());
            println!(
                "{}",
                serde_json::to_string_pretty(&val).unwrap_or_else(|_| "[]".to_string())
            );
        } else {
            println!(
                "{}",
                format_history_text(&entries, args.label.as_deref(), median_ratio)
            );
        }
        return Ok(0);
    }

    let clock = Clock::from_env(env).map_err(BoxError::usage)?;

    if args.action == "show" {
        if let Some(ref tgt) = args.target {
            let boxes = config::load_boxes(&cdir);
            config::resolve_target(Some(tgt), None, &[], &boxes)?;
        }
        let snap = views::take_snapshot(&cdir, &sdir, &clock)
            .map_err(|e| BoxError::refused(format!("snapshot error: {e}")))?;
        let view_snap = if let Some(ref tgt) = args.target {
            let target = config::resolve_target(Some(tgt), None, &[], &snap.boxes)?;
            let target_boxes = config::candidates(&target, &snap.boxes);
            filter_snapshot(&snap, &target_boxes)
        } else {
            snap
        };
        if args.as_json {
            let val = views::queue_json(&view_snap);
            println!(
                "{}",
                serde_json::to_string_pretty(&val).unwrap_or_else(|_| "{}".to_string())
            );
        } else {
            println!("{}", views::queue_text(&view_snap));
        }
        return Ok(0);
    }

    if args.action == "what-if" {
        let est_text = args.est_text.as_deref().unwrap_or("");
        let est_s = parse_est_seconds(est_text)?;
        let need = config::parse_need(&args.need)?;
        let pid = std::process::id() as i32;
        let me = identity::default_agent(env, pid, None)?;
        let kind = if args.exclusive {
            "exclusive"
        } else {
            "shared"
        };
        let req_slots = if args.exclusive {
            0
        } else {
            args.slots.unwrap_or(1)
        };

        let store = QueueStore::new(&sdir);
        let (now, boxes, qconf, target, state, running) = {
            let mut locked = store
                .lock_shared()
                .map_err(|e| BoxError::refused(format!("cannot lock queue: {e}")))?;
            let now = clock.now();
            let boxes = config::load_boxes(&cdir);
            let qconf = config::load_queue_config(&cdir);
            let target = config::resolve_target_need(
                args.target.as_deref(),
                args.any_list.as_deref(),
                &args.tags,
                &need,
                &boxes,
            )?;
            if let Some(msg) = config::need_refusal(&target, kind, req_slots, &boxes) {
                return Err(BoxError::usage(msg));
            }
            let state = locked.load();
            let running = cleanup::collect_running(&state, &boxes, &sdir, now, &qconf);
            (now, boxes, qconf, target, state, running)
        };

        let hard_s = qconf.hard_s(est_s);
        let agent_round = state
            .requests
            .iter()
            .filter(|req| req.agent == me && (req.state == "waiting" || req.state == "running"))
            .count() as i64;
        let cwd = std::env::current_dir()
            .map(|p| p.to_string_lossy().to_string())
            .unwrap_or_else(|_| ".".to_string());

        let temp_req = Request {
            id: "what-if".to_string(),
            seq: state.next_seq,
            agent: me,
            project: String::new(),
            label: String::new(),
            kind: kind.to_string(),
            slots: req_slots,
            est_s,
            hard_s,
            target: target.clone(),
            prefer: None,
            allow_io: false,
            limit_free: false,
            settle_s: 0,
            pid,
            pid_start: 0,
            cwd,
            cmd: String::new(),
            submitted: now,
            wait_until: None,
            heartbeat: real_now(),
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

        let mut waiting_copy = state.waiting();
        waiting_copy.push(temp_req.clone());
        let plan = schedule::full_plan(now, &boxes, &running, &waiting_copy, &qconf);
        let entry = plan.entries["what-if"].clone();
        let phint = hint::pin_hint(now, &boxes, &running, &waiting_copy, &temp_req, &qconf);
        let snap = Snapshot {
            now,
            boxes,
            qconf,
            state,
            running,
            plan,
            slots: BTreeMap::new(),
            light: BTreeMap::new(),
            light_stats: BTreeMap::new(),
            copies: BTreeMap::new(),
        };
        if args.as_json {
            let mut data =
                views::entry_json(&snap, None, &entry, &target, kind, req_slots, est_s, hard_s);
            if let Value::Object(ref mut obj) = data {
                let hint_val = phint.as_ref().map_or(Value::Null, hint::PinHint::to_json);
                obj.insert("pin_hint".to_string(), hint_val);
            }
            println!(
                "{}",
                serde_json::to_string_pretty(&data).unwrap_or_else(|_| "{}".to_string())
            );
        } else {
            println!("{}", format_what_if_text(&entry, now));
            if let Some(ref h) = phint {
                for line in hint::pin_hint_lines(h, "this job", &snap.boxes, now) {
                    println!("what-if: hint: {line}");
                }
            }
        }
        return Ok(0);
    }

    let pid = std::process::id() as i32;
    let me = identity::default_agent(env, pid, None)?;
    let admin = env.get("BOX_LEAD_ADMIN").map(String::as_str) == Some("1");
    let req_id = args.req_id.as_deref().unwrap_or("");
    let store = QueueStore::new(&sdir);

    if args.action == "cancel" {
        let out_line = {
            let mut locked = store
                .lock_exclusive()
                .map_err(|e| BoxError::refused(format!("cannot lock queue: {e}")))?;
            let mut state = locked.load();
            let req = state
                .find(req_id)
                .ok_or_else(|| BoxError::usage(format!("unknown request '{req_id}'")))?
                .clone();
            if req.agent != me && !admin {
                return Err(BoxError::usage(format!(
                    "{} belongs to agent {}; only the owner can cancel it (BOX_LEAD_ADMIN=1)",
                    req.id, req.agent
                )));
            }
            if req.state == "waiting" {
                let base_reason = if admin {
                    "cancelled by the owner".to_string()
                } else {
                    format!("cancelled by agent {me}")
                };
                let reason = match &args.reason {
                    Some(r) => format!("{base_reason}: {r}"),
                    None => base_reason,
                };
                state.requests.retain(|item| item.id != req.id);
                state
                    .tombstones
                    .push(Tombstone::new(&req.id, &reason, clock.now(), EX_CANCELLED));
                locked
                    .save(&state)
                    .map_err(|e| BoxError::refused(format!("cannot save queue: {e}")))?;
                format!("cancelled {} ({reason})", req.id)
            } else {
                let signalled = liveness::pid_alive(req.pid, Some(req.pid_start), None)
                    && platform::send_signal(req.pid, libc::SIGTERM);
                if signalled {
                    format!("sent SIGTERM to {} (pid {})", req.id, req.pid)
                } else {
                    format!(
                        "no signal sent to {}: pid {} is not alive or was reused",
                        req.id, req.pid
                    )
                }
            }
        };
        println!("{out_line}");
        return Ok(0);
    }

    if args.action == "bump" {
        require_admin(admin, "bump")?;
        let out_line = {
            let mut locked = store
                .lock_exclusive()
                .map_err(|e| BoxError::refused(format!("cannot lock queue: {e}")))?;
            let mut state = locked.load();
            let req = state
                .find_mut(req_id)
                .ok_or_else(|| BoxError::usage(format!("unknown request '{req_id}'")))?;
            if req.state != "waiting" {
                return Err(BoxError::usage(format!(
                    "{} is not in the waiting state ({})",
                    req.id, req.state
                )));
            }
            req.priority = args.priority;
            let line = format!("bumped {}: priority={}", req.id, req.priority);
            locked
                .save(&state)
                .map_err(|e| BoxError::refused(format!("cannot save queue: {e}")))?;
            line
        };
        println!("{out_line}");
        return Ok(0);
    }

    if args.action == "move" {
        require_admin(admin, "move")?;
        let before_id = args.before_id.as_deref().unwrap_or("");
        if req_id == before_id {
            return Err(BoxError::usage(format!(
                "cannot move {req_id} before itself"
            )));
        }
        let out_line = {
            let mut locked = store
                .lock_exclusive()
                .map_err(|e| BoxError::refused(format!("cannot lock queue: {e}")))?;
            let mut state = locked.load();
            let before_req = state
                .find(before_id)
                .ok_or_else(|| BoxError::usage(format!("unknown request '{before_id}'")))?
                .clone();
            let req = state
                .find_mut(req_id)
                .ok_or_else(|| BoxError::usage(format!("unknown request '{req_id}'")))?;
            if req.state != "waiting" {
                return Err(BoxError::usage(format!(
                    "{} is not in the waiting state ({})",
                    req.id, req.state
                )));
            }
            if before_req.state != "waiting" {
                return Err(BoxError::usage(format!(
                    "{} is not in the waiting state ({})",
                    before_req.id, before_req.state
                )));
            }
            req.priority = before_req.priority;
            req.sub = before_req.sub - 1;
            let line = format!(
                "moved {} before {} (priority={}, sub={})",
                req.id, before_req.id, req.priority, req.sub
            );
            locked
                .save(&state)
                .map_err(|e| BoxError::refused(format!("cannot save queue: {e}")))?;
            line
        };
        println!("{out_line}");
        return Ok(0);
    }

    if args.action == "retarget" {
        require_admin(admin, "retarget")?;
        let box_arg = args.box_arg.as_deref().unwrap_or("");
        let out_line = {
            let mut locked = store
                .lock_exclusive()
                .map_err(|e| BoxError::refused(format!("cannot lock queue: {e}")))?;
            let boxes = config::load_boxes(&cdir);
            let mut new_target = config::resolve_target(Some(box_arg), None, &[], &boxes)?;
            let mut state = locked.load();
            let req = state
                .find_mut(req_id)
                .ok_or_else(|| BoxError::usage(format!("unknown request '{req_id}'")))?;
            if req.state != "waiting" {
                return Err(BoxError::usage(format!(
                    "{} is not in the waiting state ({})",
                    req.id, req.state
                )));
            }
            new_target.need = req.target.need.clone();
            if let Some(msg) = config::need_refusal(&new_target, &req.kind, req.slots, &boxes) {
                return Err(BoxError::usage(msg));
            }
            req.target = new_target.clone();
            req.frozen = false;
            req.reserved_box = None;
            let line = format!("retargeted {} to {}", req.id, new_target.text());
            locked
                .save(&state)
                .map_err(|e| BoxError::refused(format!("cannot save queue: {e}")))?;
            line
        };
        println!("{out_line}");
        return Ok(0);
    }

    if args.action == "set" {
        if args.limit_free {
            require_admin(admin, "set --limit-free")?;
        }
        let new_est_s = match &args.est_text {
            Some(t) => Some(parse_est_seconds(t)?),
            None => None,
        };
        let out_line = {
            let mut locked = store
                .lock_exclusive()
                .map_err(|e| BoxError::refused(format!("cannot lock queue: {e}")))?;
            let boxes = config::load_boxes(&cdir);
            let qconf = config::load_queue_config(&cdir);
            let mut state = locked.load();
            let req = state
                .find_mut(req_id)
                .ok_or_else(|| BoxError::usage(format!("unknown request '{req_id}'")))?;
            let mut changes: Vec<String> = Vec::new();
            if args.limit_free {
                if req.state != "waiting" {
                    return Err(BoxError::usage(format!(
                        "{} is not in the waiting state ({})",
                        req.id, req.state
                    )));
                }
                req.limit_free = true;
                changes.push("limit_free=true".to_string());
            }
            if let Some(est_s) = new_est_s {
                if req.state == "waiting" {
                    if req.agent != me && !admin {
                        return Err(BoxError::usage(format!(
                            "{} belongs to agent {}; only the owner can change it (BOX_LEAD_ADMIN=1)",
                            req.id, req.agent
                        )));
                    }
                    let cand_names =
                        config::request_candidates(&req.target, &req.kind, req.slots, &boxes);
                    if cand_names.is_empty() {
                        return Err(BoxError::usage(format!(
                            "no box matches {}",
                            req.target.text()
                        )));
                    }
                    if !cand_names
                        .iter()
                        .any(|name| est_s <= boxes[name].max_est(&req.kind).unwrap_or(0))
                    {
                        let max_limit = cand_names
                            .iter()
                            .map(|name| boxes[name].max_est(&req.kind).unwrap_or(0))
                            .max()
                            .unwrap_or(0);
                        return Err(BoxError::usage(format!(
                            "estimate {} is above max_est_{} ({}) for {}",
                            format_duration(est_s as f64),
                            req.kind,
                            format_duration(max_limit as f64),
                            req.target.text()
                        )));
                    }
                    req.est_s = est_s;
                    req.hard_s = qconf.hard_s(est_s);
                    changes.push(format!(
                        "est={}, hard={}",
                        format_duration(req.est_s as f64),
                        format_duration(req.hard_s as f64)
                    ));
                } else {
                    if !admin {
                        return Err(BoxError::usage(format!(
                            "set --est on active job {} needs BOX_LEAD_ADMIN=1",
                            req.id
                        )));
                    }
                    req.est_s = est_s;
                    changes.push(format!(
                        "est={} (hard limit stays {})",
                        format_duration(req.est_s as f64),
                        format_duration(req.hard_s as f64)
                    ));
                }
            }
            let line = format!("updated {}: {}", req.id, changes.join("; "));
            locked
                .save(&state)
                .map_err(|e| BoxError::refused(format!("cannot save queue: {e}")))?;
            line
        };
        println!("{out_line}");
        return Ok(0);
    }

    Err(BoxError::usage(format!("unknown action '{}'", args.action)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::EX_USAGE;

    fn vec_s(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn test_parse_queue_args_need() {
        let ok = parse_queue_args(&vec_s(&[
            "--what-if",
            "--need",
            "os=linux",
            "--need",
            "mem=20g",
            "--est",
            "30m",
        ]))
        .unwrap();
        assert_eq!(ok.action, "what-if");
        assert_eq!(ok.need, vec!["os=linux".to_string(), "mem=20g".to_string()]);
        assert_eq!(ok.est_text.as_deref(), Some("30m"));

        let err_no_wi = parse_queue_args(&vec_s(&["--need", "os=linux"])).unwrap_err();
        assert_eq!(err_no_wi.code, EX_USAGE);
        assert_eq!(err_no_wi.message, "cannot use --need without --what-if");

        let err_hist =
            parse_queue_args(&vec_s(&["--history", "--need", "os=linux"])).unwrap_err();
        assert_eq!(err_hist.code, EX_USAGE);
        assert_eq!(err_hist.message, "option is not valid with --history");
    }

    #[test]
    fn test_format_history_text_pin_summary() {
        let make_row = |id: &str, pinned: Option<bool>, wait_s: Option<i64>| -> Map<String, Value> {
            let mut m = Map::new();
            m.insert("id".to_string(), Value::String(id.to_string()));
            m.insert("label".to_string(), Value::String("build".to_string()));
            m.insert("box".to_string(), Value::String("worker-01".to_string()));
            m.insert("est_s".to_string(), Value::from(60));
            m.insert("real_s".to_string(), Value::from(60));
            m.insert("rc".to_string(), Value::from(0));
            if let Some(p) = pinned {
                m.insert("pinned".to_string(), Value::Bool(p));
            }
            if let Some(w) = wait_s {
                m.insert("wait_s".to_string(), Value::from(w));
            }
            m
        };

        // New entries with both groups show the summary line.
        let both = vec![
            make_row("q1", Some(true), Some(90)),
            make_row("q2", Some(false), Some(15)),
        ];
        let text_both = format_history_text(&both, None, None);
        assert!(
            text_both.contains("pinned: 1 of 2 jobs (50%); median wait: pinned 1m30s, other 15s"),
            "text:\n{text_both}"
        );

        // A group with no wait time shows '-'.
        let only_pinned = vec![make_row("q1", Some(true), Some(45))];
        let text_one = format_history_text(&only_pinned, Some("build"), Some(1.0));
        assert!(
            text_one.contains("pinned: 1 of 1 jobs (100%); median wait: pinned 45s, other -"),
            "text:\n{text_one}"
        );

        // Old entries without the pinned key omit the summary line.
        let old_only = vec![make_row("q1", None, None)];
        let text_old = format_history_text(&old_only, None, None);
        assert!(!text_old.contains("pinned:"), "text:\n{text_old}");

        // Empty history omits the summary line.
        let text_empty = format_history_text(&[], None, None);
        assert_eq!(text_empty, "history: (empty)");
        assert!(!text_empty.contains("pinned:"));
    }
}
