//! CLI parser and entry point for box-mode.

use std::collections::{BTreeSet, HashMap, HashSet};

use chrono::{DateTime, Days, Local, NaiveTime};

use crate::cleanup::{self, box_dir};
use crate::cli::{split_opt, wants_help};
use crate::clock::{iso, local_naive_to_epoch, parse_iso, Clock};
use crate::config;
use crate::duration::parse_duration;
use crate::errors::{BoxError, BoxResult, EX_CANCELLED};
use crate::liveness;
use crate::model::{Request, Tombstone};
use crate::platform;
use crate::store::QueueStore;
use crate::views;

const VALID_MODES: &[&str] = &["shared", "exclusive-only", "drain", "off", "hold"];
const MODE_FLAG_OPTIONS: &[&str] = &["--cancel-queue", "--stop-running"];
const MODE_VALUE_OPTIONS: &[&str] = &["--until", "--note", "--slots"];
const MODE_USAGE: &str = "usage: box-mode <box|@class> shared|exclusive-only|drain|off|hold|release \
     [--until TIME] [--note TEXT] [--slots N] [--cancel-queue] [--stop-running]";

const MODE_HELP: &str = "\
usage: box-mode <box|@class> shared|exclusive-only|drain|off|hold|release [OPTIONS]

Set the owner mode of one box or all boxes of a class.
Needs BOX_LEAD_ADMIN=1 when an agent calls it through the hook.

Modes:
  shared          Normal jobs share slots; exclusive jobs run alone.
  exclusive-only  Only exclusive jobs may start; shared requests stay queued.
  drain           Running jobs continue; new queue jobs are refused (exit 77);
                  light jobs and copies stay permitted.
  hold            Owner uses the box; no new job starts; queued requests stay.
  off             Box is down or paused; no new job starts; queued requests stay.
  release         Same as shared.

Options:
  --until TIME    Planned end time of the mode (HH:MM, +DUR, or ISO time).
  --note TEXT     Short reason text shown by box-status.
  --slots N       Change the slot count of the target box (N >= 1).
  --cancel-queue  Cancel queued requests pinned to the target box.
  --stop-running  Send SIGTERM to active box-run jobs on the target box.
  -h, --help      Show this help text and exit.

Maintenance:
  1. box-mode BOX drain --note TEXT    Refuse new jobs; let running jobs finish.
  2. box-status BOX                    Wait until it shows \"drained (idle)\".
  3. box-mode BOX off --note TEXT      Stop light jobs and copies too.
  4. Do the maintenance.
  5. box-mode BOX shared               Open the box again.";

#[derive(Debug, Clone)]
pub struct ModeArgs {
    pub target: String,
    pub mode: String,
    pub until_text: Option<String>,
    pub note: Option<String>,
    pub slots: Option<usize>,
    pub cancel_queue: bool,
    pub stop_running: bool,
}

/// Parse HH:MM, +DUR, or ISO text into queue epoch seconds.
pub fn parse_until(text: &str, now: f64) -> BoxResult<f64> {
    let raw = text.trim();
    if raw.is_empty() {
        return Err(BoxError::usage(format!("bad --until value '{text}'")));
    }

    if let Some(rest) = raw.strip_prefix('+') {
        if rest.is_empty() || rest.starts_with(char::is_whitespace) {
            return Err(BoxError::usage(format!("bad --until value '{text}'")));
        }
        let dur_s = parse_duration(rest, 'm', false)
            .map_err(|_| BoxError::usage(format!("bad --until value '{text}'")))?
            .ok_or_else(|| BoxError::usage(format!("bad --until value '{text}'")))?;
        return Ok(now + (dur_s as f64));
    }

    if let Some((h_s, m_s)) = raw.split_once(':') {
        if (h_s.len() == 1 || h_s.len() == 2)
            && m_s.len() == 2
            && h_s.bytes().all(|b| b.is_ascii_digit())
            && m_s.bytes().all(|b| b.is_ascii_digit())
        {
            let hour: u32 = h_s
                .parse()
                .map_err(|_| BoxError::usage(format!("bad --until value '{text}'")))?;
            let minute: u32 = m_s
                .parse()
                .map_err(|_| BoxError::usage(format!("bad --until value '{text}'")))?;
            if hour > 23 || minute > 59 {
                return Err(BoxError::usage(format!("bad --until value '{text}'")));
            }
            let now_dt = DateTime::from_timestamp(now.floor() as i64, 0)
                .unwrap_or_else(|| DateTime::from_timestamp(0, 0).unwrap())
                .with_timezone(&Local);
            let day = now_dt.date_naive();
            let t = NaiveTime::from_hms_opt(hour, minute, 0).expect("valid time");
            let mut cand_ts = local_naive_to_epoch(day.and_time(t))
                .map_err(|_| BoxError::usage(format!("bad --until value '{text}'")))?;
            if cand_ts <= now {
                let next_day = day
                    .checked_add_days(Days::new(1))
                    .ok_or_else(|| BoxError::usage(format!("bad --until value '{text}'")))?;
                cand_ts = local_naive_to_epoch(next_day.and_time(t))
                    .map_err(|_| BoxError::usage(format!("bad --until value '{text}'")))?;
            }
            return Ok(cand_ts);
        }
    }

    let ts = parse_iso(raw).map_err(|_| BoxError::usage(format!("bad --until value '{text}'")))?;
    if !ts.is_finite() {
        return Err(BoxError::usage(format!("bad --until value '{text}'")));
    }
    Ok(ts)
}

pub fn parse_mode_args(argv: &[String]) -> BoxResult<ModeArgs> {
    if argv.len() < 2 {
        return Err(BoxError::usage(MODE_USAGE));
    }

    let target = argv[0].as_str();
    if target == "-h" || target == "--help" {
        return Err(BoxError::usage(MODE_USAGE));
    }
    if target.starts_with('-') {
        return Err(BoxError::usage(format!("unknown option '{target}'")));
    }

    let raw_mode = argv[1].as_str();
    let mode = if raw_mode == "release" {
        "shared"
    } else {
        raw_mode
    };
    if !VALID_MODES.contains(&mode) {
        return Err(BoxError::usage(format!("unknown mode '{raw_mode}'")));
    }

    let mut until_text: Option<String> = None;
    let mut note: Option<String> = None;
    let mut slots: Option<usize> = None;
    let mut cancel_queue = false;
    let mut stop_running = false;

    let mut i = 2usize;
    while i < argv.len() {
        let arg = argv[i].as_str();
        let (opt, eq_val, has_eq) = split_opt(arg);

        if MODE_FLAG_OPTIONS.contains(&opt) {
            if has_eq {
                return Err(BoxError::usage(format!("option '{opt}' takes no value")));
            }
            match opt {
                "--cancel-queue" => cancel_queue = true,
                "--stop-running" => stop_running = true,
                _ => {}
            }
            i += 1;
            continue;
        }

        if MODE_VALUE_OPTIONS.contains(&opt) {
            let val: &str;
            if has_eq {
                val = eq_val.unwrap_or("");
                i += 1;
            } else {
                if i + 1 >= argv.len() {
                    return Err(BoxError::usage(format!("{opt} needs a value")));
                }
                val = argv[i + 1].as_str();
                i += 2;
            }

            match opt {
                "--until" => {
                    if val.is_empty() {
                        return Err(BoxError::usage("--until needs a value"));
                    }
                    until_text = Some(val.to_string());
                }
                "--note" => {
                    if val.contains('\n') || val.contains('\r') {
                        return Err(BoxError::usage("--note must not contain a newline"));
                    }
                    note = Some(val.to_string());
                }
                "--slots" => {
                    if val.is_empty() {
                        return Err(BoxError::usage("--slots needs a value"));
                    }
                    let parsed: i64 = val
                        .parse()
                        .map_err(|_| BoxError::usage(format!("bad --slots value '{val}'")))?;
                    if parsed < 1 {
                        return Err(BoxError::usage(format!("bad --slots value '{val}'")));
                    }
                    slots = Some(parsed as usize);
                }
                _ => {}
            }
            continue;
        }

        return Err(BoxError::usage(format!("unknown option '{arg}'")));
    }

    Ok(ModeArgs {
        target: target.to_string(),
        mode: mode.to_string(),
        until_text,
        note,
        slots,
        cancel_queue,
        stop_running,
    })
}

/// Run the box-mode command and return its exit code.
pub fn main_mode(argv: &[String], env: &HashMap<String, String>) -> i32 {
    if wants_help(argv, MODE_VALUE_OPTIONS) {
        println!("{MODE_HELP}");
        return 0;
    }
    match main_mode_inner(argv, env) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("box: {}", err.message);
            err.code
        }
    }
}

fn main_mode_inner(argv: &[String], env: &HashMap<String, String>) -> BoxResult<i32> {
    let args = parse_mode_args(argv)?;
    let cdir = config::conf_dir(env);
    let sdir = config::state_dir(env);
    let clock = Clock::from_env(env).map_err(BoxError::usage)?;

    let boxes_init = config::load_boxes(&cdir);
    let target_init = config::resolve_target(Some(&args.target), None, &[], &boxes_init)?;
    let _ = config::candidates(&target_init, &boxes_init);

    let until_iso = match &args.until_text {
        Some(text) => Some(iso(parse_until(text, clock.now())?)),
        None => None,
    };
    let note_val = args.note.as_deref().filter(|s| !s.is_empty());

    let mut foreign_lines: Vec<String> = Vec::new();
    let mut drain_lines: Vec<String> = Vec::new();
    let target_boxes: Vec<String>;

    let store = QueueStore::new(&sdir);
    {
        let mut locked = store
            .lock_exclusive()
            .map_err(|e| BoxError::refused(format!("cannot lock queue: {e}")))?;
        let boxes = config::load_boxes(&cdir);
        let target = config::resolve_target(Some(&args.target), None, &[], &boxes)?;
        target_boxes = config::candidates(&target, &boxes);
        let target_set: HashSet<&str> = target_boxes.iter().map(String::as_str).collect();

        let slots_str = args.slots.map(|s| s.to_string());
        for box_name in &target_boxes {
            let mut updates: Vec<(&str, Option<&str>)> = vec![
                ("mode", Some(args.mode.as_str())),
                ("mode_until", until_iso.as_deref()),
                ("mode_note", note_val),
            ];
            if let Some(ref s) = slots_str {
                updates.push(("slots", Some(s.as_str())));
            }
            config::set_box_keys(&cdir, box_name, &updates)
                .map_err(|e| BoxError::refused(format!("cannot update {box_name}.conf: {e}")))?;
        }

        if args.cancel_queue || args.stop_running {
            let mut state = locked.load();
            let now = clock.now();

            if args.cancel_queue {
                let mut kept: Vec<Request> = Vec::new();
                let mut cancelled = false;
                for req in state.requests.drain(..) {
                    let is_pinned_target = req.state == "waiting"
                        && req.target.pinned()
                        && req
                            .target
                            .boxes
                            .as_ref()
                            .and_then(|b| b.first())
                            .is_some_and(|bn| target_set.contains(bn.as_str()));
                    if is_pinned_target {
                        let bname = req.target.boxes.as_ref().unwrap()[0].as_str();
                        let mut reason =
                            format!("cancelled by the owner (box-mode {bname} {})", args.mode);
                        if let Some(note) = note_val {
                            reason = format!("{reason}: {note}");
                        }
                        state
                            .tombstones
                            .push(Tombstone::new(req.id, reason, now, EX_CANCELLED));
                        cancelled = true;
                    } else {
                        kept.push(req);
                    }
                }
                state.requests = kept;
                if cancelled {
                    let _ = locked.save(&state);
                }
            }

            if args.stop_running {
                let mut running_keys: BTreeSet<(String, String)> = BTreeSet::new();
                for req in state.running() {
                    if let Some(ref bn) = req.box_name {
                        running_keys.insert((bn.clone(), req.id.clone()));
                        if target_set.contains(bn.as_str())
                            && liveness::pid_alive(req.pid, Some(req.pid_start), None)
                        {
                            let _ = platform::send_signal(req.pid, libc::SIGTERM);
                        }
                    }
                }

                for box_name in &target_boxes {
                    let cfg = &boxes[box_name];
                    let bdir = box_dir(&sdir, box_name);
                    let mut seen_pids: HashSet<String> = HashSet::new();
                    for num in cleanup::slot_numbers(&bdir, cfg.slots) {
                        if !liveness::slot_busy(&bdir, num) {
                            continue;
                        }
                        let info = liveness::read_slot_info(&bdir, num);
                        let info_id = info.get("id").map(|s| s.trim()).unwrap_or("");
                        if !info_id.is_empty()
                            && running_keys.contains(&(box_name.clone(), info_id.to_string()))
                        {
                            continue;
                        }
                        let pid_key = info.get("pid").map(|s| s.trim()).unwrap_or("");
                        let pid_text = if !pid_key.is_empty() {
                            if !seen_pids.insert(pid_key.to_string()) {
                                continue;
                            }
                            pid_key
                        } else {
                            "unknown"
                        };
                        foreign_lines.push(format!(
                            "box: slot {num} runs a job of an older box-run \
                             (pid {pid_text}); stop it by hand if necessary"
                        ));
                    }
                }
            }
        }

        if args.mode == "drain" {
            let new_boxes = config::load_boxes(&cdir);
            let mut state = locked.load();
            let now = clock.now();
            let mut kept_drain: Vec<Request> = Vec::new();
            let mut drained = false;
            for req in state.requests.drain(..) {
                if req.state == "waiting" {
                    if let Some(text) =
                        config::drain_refusal(&req.target, &req.kind, req.slots, &new_boxes)
                    {
                        drain_lines.push(format!(
                            "box: {} (agent {}) left the queue: {text}",
                            req.id, req.agent
                        ));
                        state
                            .tombstones
                            .push(Tombstone::new(req.id, text, now, EX_CANCELLED));
                        drained = true;
                        continue;
                    }
                }
                kept_drain.push(req);
            }
            state.requests = kept_drain;
            if drained {
                let _ = locked.save(&state);
            }
        }
    }

    for line in foreign_lines {
        eprintln!("{line}");
    }
    for line in drain_lines {
        eprintln!("{line}");
    }

    let snap = views::take_snapshot(&cdir, &sdir, &clock)
        .map_err(|e| BoxError::refused(format!("snapshot error: {e}")))?;
    println!("{}", views::status_text(&snap, Some(&target_boxes)));
    Ok(0)
}
