//! CLI parser and entry point for box-run.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use crate::cleanup;
use crate::cli::{split_opt, wants_help};
use crate::clock::Clock;
use crate::config::{self, BoxConfig, QueueConfig};
use crate::duration::format_duration;
use crate::errors::{BoxError, BoxResult, EX_CANCELLED, EX_USAGE};
use crate::hint;
use crate::history::History;
use crate::identity;
use crate::light;
use crate::liveness;
use crate::model::{Request, RunArgs};
use crate::platform::SignalGuard;
use crate::project;
use crate::runner::{self, Waiter};
use crate::store::QueueStore;

const FLAG_OPTIONS: &[&str] = &["--exclusive", "--light", "--allow-io", "--quiet", "-q"];
const VALUE_OPTIONS: &[&str] = &[
    "--any",
    "--tag",
    "--need",
    "--slots",
    "--est",
    "--wait",
    "--project",
    "--label",
    "--prefer",
    "--settle",
    "--agent",
    "--push",
    "--pull",
    "--cwd",
    "-C",
];
const HINT_RATIO_MIN: f64 = 1.2;
const HINT_ROUND_S: f64 = 300.0;
const CEIL_EPS: f64 = 1e-9;
const HINT_MIN_EST_LOW_S: i64 = 600;
const HINT_LOW_FACTOR: f64 = 1.5;
const HINT_LOW_MIN_S: f64 = 300.0;

const RUN_HELP: &str = "\
usage: box-run [TARGET] [OPTIONS] -- <command ...>

Run a command on a compute box through the queue.

Targets (give one box, @class, --any, --tag, or --need):
  <box>                Run on this box only (box name or host alias).
  @<class>             Run on any box of this class.
  --any BOX1,BOX2,...  Run on any box in the list.
  --tag TAG            Require this box tag (can repeat; can combine with @class).
  --need K=V[,K=V]     Require box facts: os, arch, mem (20g, 512m), threads,
                       gpu (any, amd, nvidia, intel, apple), vram (16g).
                       gpu and vram select a box. They do not reserve the GPU.
                       Use it with a target, or alone to select from all boxes.

Options:
  --est DUR            Run-time estimate on the box (required).
                       DUR uses s, m, h, or 1h30m. A bare number is minutes.
  --wait DUR           Maximum queue wait time (default 0).
                       A bare number is seconds. Use inf for no limit.
  --exclusive          Take all slots on the box.
  --slots N            Take N shared slots on one box (default 1).
  --light              Run a short check on one box (no slot, 60s hard limit).
  --project NAME       Project name for slot status (default: BOX_PROJECT, git, or cwd).
  --label TEXT         Short job name for status and history.
  --allow-io           Let light jobs and copies run during an exclusive job.
  --settle DUR         Require an idle box for DUR before the job starts.
  --prefer BOX         Prefer BOX to break a tie between candidate boxes.
  --push LOCAL:REMOTE  Copy LOCAL to REMOTE after the start, before the command.
  --pull REMOTE:LOCAL  Copy REMOTE to LOCAL after the command (also on failure).
  -C, --cwd DIR        Change to DIR before the command runs on the box.
  -q, --quiet          Write the job start line only to stderr, not stdout.
  --agent NAME         Set the agent name (needs BOX_LEAD_ADMIN=1 if changed).
  -h, --help           Show this help text and exit.

Hard limit:
  The queue stops a job at est + max(est * grace_factor, grace_min).
  With the defaults, this is est + max(25%, 10m).

Advice:
  Run box-run --wait DUR as a background task. Do not poll in a loop.
  Do not use nohup, setsid, disown, or a final '&'.

Exit codes:
  <code>  The exit code of the remote command.
  64      Usage error (bad option, unknown box, or invalid estimate).
  75      Refused for now (wait time ended, box mode, limit, or light busy).
  76      Stopped at the hard limit.
  77      Cancelled by the owner or the agent, or each target box drains.";

/// Parse box-run arguments and validate basic option rules.
pub fn parse_run_args(argv: &[String]) -> BoxResult<RunArgs> {
    let mut positional: Option<String> = None;
    let mut any_list: Option<Vec<String>> = None;
    let mut tags: Vec<String> = Vec::new();
    let mut need: Vec<String> = Vec::new();
    let mut seen_exclusive = false;
    let mut seen_light = false;
    let mut slots: Option<usize> = None;
    let mut est_text: Option<String> = None;
    let mut wait_text: Option<String> = None;
    let mut project: Option<String> = None;
    let mut label = String::new();
    let mut prefer: Option<String> = None;
    let mut allow_io = false;
    let mut settle_text: Option<String> = None;
    let mut agent: Option<String> = None;
    let mut push: Vec<String> = Vec::new();
    let mut pull: Vec<String> = Vec::new();
    let mut cwd: Option<String> = None;
    let mut quiet = false;

    let mut i = 0usize;
    if let Some(first) = argv.first() {
        if !first.starts_with('-') {
            positional = Some(first.clone());
            i = 1;
        }
    }

    let mut seen_sep = false;
    let mut cmd_words: &[String] = &[];

    while i < argv.len() {
        let arg = argv[i].as_str();
        if arg == "--" {
            seen_sep = true;
            cmd_words = &argv[i + 1..];
            break;
        }

        let (opt, eq_val, has_eq) = split_opt(arg);

        if FLAG_OPTIONS.contains(&opt) {
            if has_eq {
                return Err(BoxError::usage(format!("option '{opt}' takes no value")));
            }
            match opt {
                "--exclusive" => seen_exclusive = true,
                "--light" => seen_light = true,
                "--allow-io" => allow_io = true,
                "--quiet" | "-q" => quiet = true,
                _ => {}
            }
            i += 1;
            continue;
        }

        if VALUE_OPTIONS.contains(&opt) {
            let val: &str;
            if has_eq {
                val = eq_val.unwrap_or("");
                i += 1;
            } else {
                if i + 1 >= argv.len() || argv[i + 1] == "--" {
                    return Err(BoxError::usage(format!("{opt} needs a value")));
                }
                val = argv[i + 1].as_str();
                i += 2;
            }

            if opt != "--label" && val.is_empty() {
                return Err(BoxError::usage(format!("{opt} needs a value")));
            }

            match opt {
                "--any" => {
                    let parts: Vec<String> = val.split(',').map(|s| s.trim().to_string()).collect();
                    if parts.is_empty() || parts.iter().any(String::is_empty) {
                        return Err(BoxError::usage(format!("bad --any value '{val}'")));
                    }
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
                "--wait" => wait_text = Some(val.to_string()),
                "--project" => project = Some(val.to_string()),
                "--label" => label = val.to_string(),
                "--prefer" => prefer = Some(val.to_string()),
                "--settle" => settle_text = Some(val.to_string()),
                "--agent" => agent = Some(val.to_string()),
                "--push" => push.push(val.to_string()),
                "--pull" => pull.push(val.to_string()),
                "--cwd" | "-C" => cwd = Some(val.to_string()),
                _ => {}
            }
            continue;
        }

        return Err(BoxError::usage(format!(
            "unknown option '{arg}' (put the command after --)"
        )));
    }

    if !seen_sep {
        return Err(BoxError::usage("no -- before the command"));
    }

    let cmd = cmd_words.join(" ");
    if cmd_words.is_empty() || cmd.trim().is_empty() {
        return Err(BoxError::usage("no command after --"));
    }

    if seen_exclusive && seen_light {
        return Err(BoxError::usage(
            "cannot use --exclusive and --light together",
        ));
    }

    if seen_exclusive && slots.is_some() {
        return Err(BoxError::usage(
            "cannot use --exclusive and --slots together",
        ));
    }

    if seen_light {
        if slots.is_some() {
            return Err(BoxError::usage("cannot use --slots with --light"));
        }
        if est_text.is_some() {
            return Err(BoxError::usage("cannot use --est with --light"));
        }
        if any_list.is_some() {
            return Err(BoxError::usage("cannot use --any with --light"));
        }
        if !tags.is_empty() {
            return Err(BoxError::usage("cannot use --tag with --light"));
        }
        if !need.is_empty() {
            return Err(BoxError::usage("cannot use --need with --light"));
        }
        if positional.as_deref().is_some_and(|p| p.starts_with('@')) {
            return Err(BoxError::usage("cannot use a class target with --light"));
        }
        if positional.is_none() {
            return Err(BoxError::usage("--light needs a box name"));
        }
    }

    let kind = if seen_exclusive {
        "exclusive"
    } else if seen_light {
        "light"
    } else {
        "shared"
    }
    .to_string();

    Ok(RunArgs {
        positional,
        any_list,
        tags,
        need,
        kind,
        slots,
        est_text,
        wait_text,
        project,
        label,
        prefer,
        allow_io,
        settle_text,
        agent,
        push,
        pull,
        cmd,
        cwd,
        quiet,
    })
}

fn median(values: &mut [f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
    let mid = values.len() / 2;
    if values.len().is_multiple_of(2) {
        Some((values[mid - 1] + values[mid]) / 2.0)
    } else {
        Some(values[mid])
    }
}

/// Return a hint line when history shows that the estimate for label is too small or too large.
pub fn estimate_hint(
    label: &str,
    est_s: i64,
    state_dir: &Path,
    qconf: &QueueConfig,
) -> Option<String> {
    if label.is_empty() {
        return None;
    }
    let hist = History::new(state_dir);
    if let Some(ratio) = hist.ratio(label, 5) {
        if ratio > HINT_RATIO_MIN {
            let suggested_s =
                (((est_s as f64) * ratio - CEIL_EPS) / HINT_ROUND_S).ceil() * HINT_ROUND_S;
            return Some(format!(
                "box: hint: jobs with label '{label}' ran {ratio:.1}x their estimate; \
                 consider --est {}",
                format_duration(suggested_s)
            ));
        }
    }
    if qconf.est_hint_low <= 0.0 || est_s <= HINT_MIN_EST_LOW_S {
        return None;
    }
    let recent = hist.recent_ok(label, 5);
    if recent.len() < 3 {
        return None;
    }
    let mut ratios: Vec<f64> = recent.iter().map(|(e, r)| r / e).collect();
    let med_ratio = median(&mut ratios)?;
    if med_ratio >= qconf.est_hint_low {
        return None;
    }
    let mut reals: Vec<f64> = recent.iter().map(|(_, r)| *r).collect();
    let med_real_s = median(&mut reals)?;
    let proposed_s = (((med_real_s * HINT_LOW_FACTOR - CEIL_EPS) / HINT_ROUND_S).ceil()
        * HINT_ROUND_S)
        .max(HINT_LOW_MIN_S);
    if proposed_s >= est_s as f64 {
        return None;
    }
    Some(format!(
        "box: hint: jobs with label '{label}' ran {med_ratio:.2}x their estimate (median {}); \
         consider --est {}",
        format_duration(med_real_s),
        format_duration(proposed_s)
    ))
}

/// Return the end line for a job that ran much below its estimate, or None.
pub fn estimate_end_note(
    req_id: &str,
    est_s: i64,
    real_s: i64,
    rc: i32,
    reason: &str,
    qconf: &QueueConfig,
) -> Option<String> {
    if rc != 0 || reason != "done" || qconf.est_hint_low <= 0.0 || est_s <= HINT_MIN_EST_LOW_S {
        return None;
    }
    let ratio = (real_s as f64) / (est_s as f64);
    if ratio >= qconf.est_hint_low {
        return None;
    }
    Some(format!(
        "box: {req_id} ran {} of its {} estimate ({ratio:.2}x); \
         give a smaller --est for this work",
        format_duration(real_s as f64),
        format_duration(est_s as f64)
    ))
}

fn submit_pin_hint(
    store: &QueueStore,
    boxes: &BTreeMap<String, BoxConfig>,
    qconf: &QueueConfig,
    req: &Request,
    clock: &Clock,
    state_dir: &Path,
) -> Vec<String> {
    if !qconf.pin_hint || req.kind != "shared" || !req.target.pinned() {
        return Vec::new();
    }
    let (now, waiting, running) = {
        let Ok(mut locked) = store.lock_shared() else {
            return Vec::new();
        };
        let now = clock.now();
        let state = locked.load();
        let running = cleanup::collect_running(&state, boxes, state_dir, now, qconf);
        (now, state.waiting(), running)
    };
    let Some(h) = hint::pin_hint(now, boxes, &running, &waiting, req, qconf) else {
        return Vec::new();
    };
    hint::pin_hint_lines(&h, &req.id, boxes, now)
}

/// Run the box-run command and return its exit code.
pub fn main_run(argv: &[String], env: &HashMap<String, String>) -> i32 {
    if wants_help(argv, VALUE_OPTIONS) {
        println!("{RUN_HELP}");
        return 0;
    }
    match run_inner(argv, env) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("box: {}", err.message);
            err.code
        }
    }
}

fn run_inner(argv: &[String], env: &HashMap<String, String>) -> BoxResult<i32> {
    let args = parse_run_args(argv)?;
    if args.kind == "light" {
        return Ok(light::main_light(&args, env));
    }

    let cdir = config::conf_dir(env);
    let sdir = config::state_dir(env);
    let boxes = config::load_boxes(&cdir);
    let qconf = config::load_queue_config(&cdir);
    let clock = Clock::from_env(env).map_err(BoxError::usage)?;

    let pass_s = match env.get("BOX_PASS_S").filter(|s| !s.is_empty()) {
        Some(raw) => raw
            .parse::<f64>()
            .map_err(|_| BoxError::new(EX_USAGE, format!("bad BOX_PASS_S: '{raw}'")))?,
        None => 5.0,
    };

    let pid = std::process::id() as i32;
    let agent = identity::resolve_agent(args.agent.as_deref(), env, pid, None)?;
    let validated = runner::validate(&args, &boxes, &qconf)?;
    for warning in &validated.warnings {
        eprintln!("box: {warning}");
    }
    if let Some(hint) = estimate_hint(&args.label, validated.est_s, &sdir, &qconf) {
        eprintln!("{hint}");
    }

    let sigs = SignalGuard::install()
        .map_err(|e| BoxError::new(1, format!("signal setup failed: {e}")))?;
    if sigs.is_cancelled() {
        return Ok(sigs.exit_code());
    }

    let pid_start = liveness::pid_start(pid, None).unwrap_or(0);
    let caller_cwd = std::env::current_dir().ok();
    let cwd = match &args.cwd {
        Some(c) => c.clone(),
        None => caller_cwd
            .as_ref()
            .map(|p| p.to_string_lossy().to_string())
            .unwrap_or_else(|| ".".to_string()),
    };
    let project_name = project::resolve_project(
        args.project.as_deref(),
        env,
        caller_cwd.as_deref(),
        args.cwd.as_deref().map(Path::new),
    )?;
    let store = QueueStore::new(&sdir);
    let req = runner::submit(
        &store,
        &boxes,
        &qconf,
        &validated,
        &args,
        &agent,
        &project_name,
        &clock,
        pid,
        pid_start,
        &cwd,
        &sdir,
    )?;

    for line in submit_pin_hint(&store, &boxes, &qconf, &req, &clock, &sdir) {
        eprintln!("box: hint: {line}");
    }

    let mut waiter = Waiter::new(&store, &cdir, &sdir, req, &clock, pass_s);
    let started = match waiter.wait(&sigs) {
        Ok(st) => st,
        Err(err) => {
            if sigs.is_cancelled() {
                waiter.withdraw();
                return Ok(sigs.exit_code());
            }
            return Err(err);
        }
    };

    let (mut rc, reason) = runner::run_job(
        &started,
        &args.cmd,
        &clock,
        &sigs,
        &args.push,
        &args.pull,
        args.cwd.as_deref(),
        args.quiet,
    );
    if reason == "cancelled" && sigs.first_signal() == Some(libc::SIGINT) {
        rc = 130;
    } else if reason == "cancelled" {
        rc = EX_CANCELLED;
    }
    let req_id = started.request.id.clone();
    let req_est_s = started.request.est_s;
    if let Some(real_s) = runner::finish(&store, &sdir, started, rc, &reason, &clock) {
        if let Some(note) = estimate_end_note(&req_id, req_est_s, real_s, rc, &reason, &qconf) {
            eprintln!("{note}");
        }
    }
    Ok(rc)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering as AtomOrd};

    use serde_json::{Map, Value};

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_state_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "boxq-test-run-{tag}-{}-{}",
            std::process::id(),
            TEST_SEQ.fetch_add(1, AtomOrd::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn append_hist(hist: &History, label: &str, est_s: i64, real_s: i64, rc: i32) {
        let mut m = Map::new();
        m.insert("label".to_string(), Value::String(label.to_string()));
        m.insert("est_s".to_string(), Value::from(est_s));
        m.insert("real_s".to_string(), Value::from(real_s));
        m.insert("rc".to_string(), Value::from(rc));
        hist.append(&m).unwrap();
    }

    fn vec_s(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn test_parse_run_args_need() {
        let args = parse_run_args(&vec_s(&[
            "--need", "a=b", "--need", "c=d", "--est", "5m", "--", "true",
        ]))
        .unwrap();
        assert_eq!(args.need, vec!["a=b".to_string(), "c=d".to_string()]);
        assert_eq!(args.positional, None);

        let err = parse_run_args(&vec_s(&[
            "worker-01",
            "--light",
            "--need",
            "os=linux",
            "--",
            "true",
        ]))
        .unwrap_err();
        assert_eq!(err.code, EX_USAGE);
        assert_eq!(err.message, "cannot use --need with --light");
    }

    #[test]
    fn test_estimate_hint_low() {
        let dir = temp_state_dir("hint-low");
        let hist = History::new(&dir);
        for real_s in [740, 750, 760, 770, 780] {
            append_hist(&hist, "build", 3600, real_s, 0);
        }
        let qconf = QueueConfig::default();
        let line = estimate_hint("build", 3600, &dir, &qconf).unwrap();
        assert!(line.contains("0.21x"), "line={line}");
        assert!(line.contains("median 12m40s"), "line={line}");
        assert!(line.contains("consider --est 20m"), "line={line}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_estimate_hint_low_suppressed() {
        let dir = temp_state_dir("hint-low-off");
        let hist = History::new(&dir);
        for real_s in [740, 750, 760, 770, 780] {
            append_hist(&hist, "fast", 3600, real_s, 0);
        }
        // Only two successful jobs.
        append_hist(&hist, "two", 3600, 300, 0);
        append_hist(&hist, "two", 3600, 300, 0);
        // Median ratio 0.6 is above est_hint_low.
        for _ in 0..3 {
            append_hist(&hist, "mid", 3600, 2160, 0);
        }
        // Proposed estimate rounds up to 900s, which is not below 900s.
        for _ in 0..3 {
            append_hist(&hist, "near", 900, 420, 0);
        }

        let qconf = QueueConfig::default();
        assert_eq!(estimate_hint("fast", 600, &dir, &qconf), None);
        assert_eq!(estimate_hint("two", 3600, &dir, &qconf), None);
        assert_eq!(estimate_hint("mid", 3600, &dir, &qconf), None);
        assert_eq!(estimate_hint("near", 900, &dir, &qconf), None);
        assert_eq!(estimate_hint("", 3600, &dir, &qconf), None);

        let off_qconf = QueueConfig {
            est_hint_low: 0.0,
            ..QueueConfig::default()
        };
        assert_eq!(estimate_hint("fast", 3600, &dir, &off_qconf), None);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_estimate_hint_high() {
        let dir = temp_state_dir("hint-high");
        let hist = History::new(&dir);
        for real_s in [1400, 1500, 1600] {
            append_hist(&hist, "slow", 1000, real_s, 0);
        }
        let qconf = QueueConfig::default();
        let line = estimate_hint("slow", 1000, &dir, &qconf).unwrap();
        assert!(line.contains("1.5x"), "line={line}");
        assert!(line.contains("consider --est 25m"), "line={line}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_estimate_end_note() {
        let qconf = QueueConfig::default();
        assert_eq!(
            estimate_end_note("q41", 3600, 250, 0, "done", &qconf),
            Some(
                "box: q41 ran 4m10s of its 1h estimate (0.07x); \
                 give a smaller --est for this work"
                    .to_string()
            )
        );
        assert_eq!(estimate_end_note("q41", 3600, 250, 1, "done", &qconf), None);
        assert_eq!(
            estimate_end_note("q41", 3600, 250, 0, "hard limit", &qconf),
            None
        );
        assert_eq!(estimate_end_note("q41", 600, 100, 0, "done", &qconf), None);
        assert_eq!(
            estimate_end_note("q41", 3600, 2000, 0, "done", &qconf),
            None
        );

        let off_qconf = QueueConfig {
            est_hint_low: 0.0,
            ..QueueConfig::default()
        };
        assert_eq!(
            estimate_end_note("q41", 3600, 250, 0, "done", &off_qconf),
            None
        );
    }
}
