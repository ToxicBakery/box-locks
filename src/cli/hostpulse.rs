//! CLI parser and entry point for boxq hostpulse.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

use crate::cli::{split_opt, wants_help};
use crate::clock::Clock;
use crate::config::{self, BoxConfig, QueueConfig};
use crate::duration::parse_duration;
use crate::errors::{BoxError, BoxResult, EX_REFUSED};
use crate::hostpulse::{
    build_box_payload, canonical_payload_key, encode_compact, is_local_box, push_targets,
    PushTarget, DATA_FILE_NAME,
};
use crate::platform::SignalGuard;
use crate::views;

const DEFAULT_INTERVAL_S: f64 = 2.0;
const DEFAULT_REFRESH_S: f64 = 30.0;
const DEFAULT_TIMEOUT_S: f64 = 5.0;

const HOSTPULSE_HELP: &str = "\
usage:
  boxq hostpulse dump [BOX] [--all] [--pretty]
  boxq hostpulse push [TARGET ...] [OPTIONS]
  boxq hostpulse watch [TARGET ...] [OPTIONS]

Publish per-box state as drop-in box-locks.json files for hostpulse-agent.

Subcommands:
  dump    Print one box payload (or all boxes with --all) as JSON.
  push    Write box-locks.json atomically to each configured host data folder.
  watch   Poll local queue state and push box-locks.json on change or refresh.

Push and watch options:
  --data-dir DIR    Override hostpulse_data_dir for all selected boxes.
  --local-dir DIR   Override the data folder for the local box.
  --remote-dir DIR  Override the data folder for remote SSH boxes.
  --timeout DUR     Per-host SSH push timeout (default: 5s).
  --dry-run         Show planned push actions and change nothing (push only).
  --interval DUR    Poll interval in watch mode (default: 2s).
  --refresh DUR     Re-push interval for unchanged state (default: 30s).
  --once            Run one watch pass and exit (watch only).
  -q, --quiet       Print errors only.
  -h, --help        Show this help text and exit.";

#[derive(Debug, Clone)]
struct DumpArgs {
    box_name: Option<String>,
    all: bool,
    pretty: bool,
}

#[derive(Debug, Clone)]
struct PushArgs {
    targets: Vec<String>,
    data_dir: Option<String>,
    local_dir: Option<String>,
    remote_dir: Option<String>,
    timeout: Duration,
    dry_run: bool,
    quiet: bool,
}

#[derive(Debug, Clone)]
struct WatchArgs {
    targets: Vec<String>,
    data_dir: Option<String>,
    local_dir: Option<String>,
    remote_dir: Option<String>,
    interval: Duration,
    refresh: Duration,
    timeout: Duration,
    once: bool,
    quiet: bool,
}

#[derive(Debug, Clone)]
struct BoxWatchState {
    last_key: Option<String>,
    last_push: Option<Instant>,
    backoff: Duration,
    next_retry: Option<Instant>,
    failing: bool,
}

impl Default for BoxWatchState {
    fn default() -> Self {
        Self {
            last_key: None,
            last_push: None,
            backoff: Duration::from_secs(5),
            next_retry: None,
            failing: false,
        }
    }
}

fn parse_pos_dur(opt: &str, raw: &str, min_ms: u64) -> BoxResult<Duration> {
    let sec = parse_duration(raw, 's', false)
        .map_err(|_| BoxError::usage(format!("bad {opt} value '{raw}'")))?
        .ok_or_else(|| BoxError::usage(format!("{opt} must be finite")))?;
    let ms = (sec as u64).saturating_mul(1000);
    if ms < min_ms {
        return Err(BoxError::usage(format!(
            "{opt} must be at least {}ms",
            min_ms
        )));
    }
    Ok(Duration::from_millis(ms))
}

fn parse_dir_opt(opt: &str, raw: &str) -> BoxResult<String> {
    if !config::valid_abs_dir(raw) {
        return Err(BoxError::usage(format!(
            "{opt} must be an absolute folder path"
        )));
    }
    Ok(raw.to_string())
}

fn parse_dump_args(argv: &[String]) -> BoxResult<DumpArgs> {
    let mut box_name = None;
    let mut all = false;
    let mut pretty = false;

    for arg in argv {
        if !arg.starts_with('-') {
            if box_name.is_some() {
                return Err(BoxError::usage(format!("unexpected argument '{arg}'")));
            }
            box_name = Some(arg.clone());
            continue;
        }
        let (opt, _, has_eq) = split_opt(arg);
        match opt {
            "--all" => {
                if has_eq {
                    return Err(BoxError::usage("option '--all' takes no value"));
                }
                all = true;
            }
            "--pretty" => {
                if has_eq {
                    return Err(BoxError::usage("option '--pretty' takes no value"));
                }
                pretty = true;
            }
            _ => return Err(BoxError::usage(format!("unknown option '{arg}'"))),
        }
    }
    if all && box_name.is_some() {
        return Err(BoxError::usage("cannot use --all with a box name"));
    }
    Ok(DumpArgs {
        box_name,
        all,
        pretty,
    })
}

fn take_opt_val<'a>(
    argv: &'a [String],
    idx: &mut usize,
    opt: &str,
    eq_val: Option<&'a str>,
    has_eq: bool,
) -> BoxResult<&'a str> {
    let val = if has_eq {
        *idx += 1;
        eq_val.unwrap_or("")
    } else {
        if *idx + 1 >= argv.len() {
            return Err(BoxError::usage(format!("{opt} needs a value")));
        }
        let v = argv[*idx + 1].as_str();
        *idx += 2;
        v
    };
    if val.is_empty() {
        return Err(BoxError::usage(format!("{opt} needs a value")));
    }
    Ok(val)
}

fn parse_push_args(argv: &[String]) -> BoxResult<PushArgs> {
    let mut targets = Vec::new();
    let mut data_dir = None;
    let mut local_dir = None;
    let mut remote_dir = None;
    let mut timeout = Duration::from_secs_f64(DEFAULT_TIMEOUT_S);
    let mut dry_run = false;
    let mut quiet = false;

    let mut i = 0usize;
    while i < argv.len() {
        let arg = argv[i].as_str();
        if !arg.starts_with('-') {
            targets.push(arg.to_string());
            i += 1;
            continue;
        }
        let (opt, eq_val, has_eq) = split_opt(arg);
        match opt {
            "--data-dir" => {
                let v = take_opt_val(argv, &mut i, opt, eq_val, has_eq)?;
                data_dir = Some(parse_dir_opt(opt, v)?);
            }
            "--local-dir" => {
                let v = take_opt_val(argv, &mut i, opt, eq_val, has_eq)?;
                local_dir = Some(parse_dir_opt(opt, v)?);
            }
            "--remote-dir" => {
                let v = take_opt_val(argv, &mut i, opt, eq_val, has_eq)?;
                remote_dir = Some(parse_dir_opt(opt, v)?);
            }
            "--timeout" => {
                let v = take_opt_val(argv, &mut i, opt, eq_val, has_eq)?;
                timeout = parse_pos_dur(opt, v, 1000)?;
            }
            "--dry-run" => {
                if has_eq {
                    return Err(BoxError::usage("option '--dry-run' takes no value"));
                }
                dry_run = true;
                i += 1;
            }
            "-q" | "--quiet" => {
                if has_eq {
                    return Err(BoxError::usage(format!("option '{opt}' takes no value")));
                }
                quiet = true;
                i += 1;
            }
            _ => return Err(BoxError::usage(format!("unknown option '{arg}'"))),
        }
    }

    Ok(PushArgs {
        targets,
        data_dir,
        local_dir,
        remote_dir,
        timeout,
        dry_run,
        quiet,
    })
}

fn parse_watch_args(argv: &[String]) -> BoxResult<WatchArgs> {
    let mut targets = Vec::new();
    let mut data_dir = None;
    let mut local_dir = None;
    let mut remote_dir = None;
    let mut interval = Duration::from_secs_f64(DEFAULT_INTERVAL_S);
    let mut refresh = Duration::from_secs_f64(DEFAULT_REFRESH_S);
    let mut timeout = Duration::from_secs_f64(DEFAULT_TIMEOUT_S);
    let mut once = false;
    let mut quiet = false;

    let mut i = 0usize;
    while i < argv.len() {
        let arg = argv[i].as_str();
        if !arg.starts_with('-') {
            targets.push(arg.to_string());
            i += 1;
            continue;
        }
        let (opt, eq_val, has_eq) = split_opt(arg);
        match opt {
            "--data-dir" => {
                let v = take_opt_val(argv, &mut i, opt, eq_val, has_eq)?;
                data_dir = Some(parse_dir_opt(opt, v)?);
            }
            "--local-dir" => {
                let v = take_opt_val(argv, &mut i, opt, eq_val, has_eq)?;
                local_dir = Some(parse_dir_opt(opt, v)?);
            }
            "--remote-dir" => {
                let v = take_opt_val(argv, &mut i, opt, eq_val, has_eq)?;
                remote_dir = Some(parse_dir_opt(opt, v)?);
            }
            "--interval" => {
                let v = take_opt_val(argv, &mut i, opt, eq_val, has_eq)?;
                interval = parse_pos_dur(opt, v, 1000)?;
            }
            "--refresh" => {
                let v = take_opt_val(argv, &mut i, opt, eq_val, has_eq)?;
                refresh = parse_pos_dur(opt, v, 1000)?;
            }
            "--timeout" => {
                let v = take_opt_val(argv, &mut i, opt, eq_val, has_eq)?;
                timeout = parse_pos_dur(opt, v, 1000)?;
            }
            "--once" => {
                if has_eq {
                    return Err(BoxError::usage("option '--once' takes no value"));
                }
                once = true;
                i += 1;
            }
            "-q" | "--quiet" => {
                if has_eq {
                    return Err(BoxError::usage(format!("option '{opt}' takes no value")));
                }
                quiet = true;
                i += 1;
            }
            _ => return Err(BoxError::usage(format!("unknown option '{arg}'"))),
        }
    }

    Ok(WatchArgs {
        targets,
        data_dir,
        local_dir,
        remote_dir,
        interval,
        refresh,
        timeout,
        once,
        quiet,
    })
}

fn select_boxes(
    targets: &[String],
    boxes: &BTreeMap<String, BoxConfig>,
) -> BoxResult<Vec<String>> {
    if targets.is_empty() {
        return Ok(boxes.keys().cloned().collect());
    }
    let mut selected = Vec::new();
    for spec in targets {
        let target = config::resolve_target(Some(spec), None, &[], boxes)?;
        for box_name in config::candidates(&target, boxes) {
            if !selected.iter().any(|x| x == &box_name) {
                selected.push(box_name);
            }
        }
    }
    Ok(selected)
}

fn resolve_data_dir(
    cfg: &BoxConfig,
    qconf: &QueueConfig,
    local: bool,
    data_dir: Option<&str>,
    local_dir: Option<&str>,
    remote_dir: Option<&str>,
) -> Option<String> {
    if local {
        if let Some(d) = local_dir {
            return Some(d.to_string());
        }
    } else if let Some(d) = remote_dir {
        return Some(d.to_string());
    }
    if let Some(d) = data_dir {
        return Some(d.to_string());
    }
    cfg.effective_hostpulse_data_dir(qconf)
        .map(str::to_string)
}

fn build_push_targets(
    selected: &[String],
    boxes: &BTreeMap<String, BoxConfig>,
    qconf: &QueueConfig,
    data_dir: Option<&str>,
    local_dir: Option<&str>,
    remote_dir: Option<&str>,
) -> Vec<PushTarget> {
    let mut out = Vec::new();
    for name in selected {
        let Some(cfg) = boxes.get(name) else {
            continue;
        };
        let local = is_local_box(cfg, qconf);
        let Some(dir) = resolve_data_dir(cfg, qconf, local, data_dir, local_dir, remote_dir)
        else {
            continue;
        };
        out.push(PushTarget {
            box_name: cfg.name.clone(),
            data_dir: dir,
            local,
            ssh_host: cfg.ssh.clone(),
        });
    }
    out
}

fn print_json(val: &Value, pretty: bool) -> BoxResult<()> {
    let text = if pretty {
        serde_json::to_string_pretty(val).map_err(|e| BoxError::refused(e.to_string()))?
    } else {
        encode_compact(val).map_err(BoxError::refused)?
    };
    println!("{text}");
    Ok(())
}

fn run_dump(
    argv: &[String],
    cdir: &Path,
    sdir: &Path,
    clock: &Clock,
    env: &HashMap<String, String>,
) -> BoxResult<i32> {
    let args = parse_dump_args(argv)?;
    let snap = views::take_readonly_snapshot(cdir, sdir, clock)
        .map_err(|e| BoxError::refused(format!("snapshot error: {e}")))?;

    if let Some(ref spec) = args.box_name {
        let box_name = config::resolve_box(spec, &snap.boxes)?;
        let payload = build_box_payload(&snap, &box_name)
            .ok_or_else(|| BoxError::usage(format!("unknown box '{box_name}'")))?;
        print_json(&payload, args.pretty)?;
        return Ok(0);
    }

    if !args.all {
        if let Some(hp_host) = env
            .get("HOSTPULSE_HOST")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            if let Ok(box_name) = config::resolve_box(hp_host, &snap.boxes) {
                if let Some(payload) = build_box_payload(&snap, &box_name) {
                    print_json(&payload, args.pretty)?;
                }
            }
            return Ok(0);
        }
    }

    let mut all_map = Map::new();
    for box_name in snap.boxes.keys() {
        if let Some(payload) = build_box_payload(&snap, box_name) {
            all_map.insert(box_name.clone(), payload);
        }
    }
    print_json(&Value::Object(all_map), args.pretty)?;
    Ok(0)
}

fn run_push(
    argv: &[String],
    cdir: &Path,
    sdir: &Path,
    clock: &Clock,
) -> BoxResult<i32> {
    let args = parse_push_args(argv)?;
    let snap = views::take_readonly_snapshot(cdir, sdir, clock)
        .map_err(|e| BoxError::refused(format!("snapshot error: {e}")))?;
    let selected = select_boxes(&args.targets, &snap.boxes)?;
    let targets = build_push_targets(
        &selected,
        &snap.boxes,
        &snap.qconf,
        args.data_dir.as_deref(),
        args.local_dir.as_deref(),
        args.remote_dir.as_deref(),
    );

    if targets.is_empty() {
        return Err(BoxError::usage(
            "no target box has hostpulse_data_dir configured; set hostpulse_data_dir or pass --data-dir DIR",
        ));
    }

    let mut items: Vec<(PushTarget, String)> = Vec::with_capacity(targets.len());
    for target in targets {
        let Some(payload) = build_box_payload(&snap, &target.box_name) else {
            continue;
        };
        let encoded = encode_compact(&payload).map_err(BoxError::refused)?;
        items.push((target, encoded));
    }

    if args.dry_run {
        for (target, encoded) in &items {
            let mode = if target.local {
                "local".to_string()
            } else {
                format!("ssh {}", target.ssh_host)
            };
            println!(
                "would push {} ({mode}) -> {}/{DATA_FILE_NAME} ({} bytes)",
                target.box_name,
                target.data_dir,
                encoded.len()
            );
        }
        return Ok(0);
    }

    let outcomes = push_targets(&items, args.timeout);
    let mut failed = 0usize;
    for outcome in outcomes {
        if let Some(err) = outcome.error {
            failed += 1;
            eprintln!("box-hostpulse: {}: {err}", outcome.box_name);
        } else if !args.quiet {
            let mode = if outcome.local { "local" } else { "ssh" };
            println!(
                "{}: pushed {}/{DATA_FILE_NAME} ({mode}, {} bytes)",
                outcome.box_name, outcome.data_dir, outcome.bytes
            );
        }
    }

    if failed > 0 {
        Ok(EX_REFUSED)
    } else {
        Ok(0)
    }
}

fn sleep_until_or_signal(deadline: Instant, signals: &SignalGuard) {
    while !signals.is_cancelled() {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let step = (deadline - now).min(Duration::from_millis(50));
        thread::sleep(step);
    }
}

fn run_watch(
    argv: &[String],
    cdir: &Path,
    sdir: &Path,
    clock: &Clock,
) -> BoxResult<i32> {
    let args = parse_watch_args(argv)?;
    let signals = SignalGuard::install()
        .map_err(|e| BoxError::refused(format!("cannot install signal handler: {e}")))?;
    let mut states: HashMap<String, BoxWatchState> = HashMap::new();
    let mut warned_empty = false;

    loop {
        let tick_start = Instant::now();
        match views::take_readonly_snapshot(cdir, sdir, clock) {
            Ok(snap) => {
                let selected = match select_boxes(&args.targets, &snap.boxes) {
                    Ok(list) => list,
                    Err(err) => {
                        if args.once {
                            return Err(err);
                        }
                        eprintln!("box-hostpulse: {}", err.message);
                        sleep_until_or_signal(tick_start + args.interval, &signals);
                        if signals.is_cancelled() {
                            return Ok(0);
                        }
                        continue;
                    }
                };
                let targets = build_push_targets(
                    &selected,
                    &snap.boxes,
                    &snap.qconf,
                    args.data_dir.as_deref(),
                    args.local_dir.as_deref(),
                    args.remote_dir.as_deref(),
                );

                if targets.is_empty() {
                    if args.once {
                        return Err(BoxError::usage(
                            "no target box has hostpulse_data_dir configured; set hostpulse_data_dir or pass --data-dir DIR",
                        ));
                    }
                    if !warned_empty {
                        eprintln!(
                            "box-hostpulse: no target box has hostpulse_data_dir configured"
                        );
                        warned_empty = true;
                    }
                } else {
                    warned_empty = false;
                    let now_inst = Instant::now();
                    let mut to_push: Vec<(PushTarget, String)> = Vec::new();
                    let mut keys: HashMap<String, String> = HashMap::new();

                    for target in targets {
                        let Some(payload) = build_box_payload(&snap, &target.box_name) else {
                            continue;
                        };
                        let key = canonical_payload_key(&payload);
                        let st = states.entry(target.box_name.clone()).or_default();

                        let in_backoff = st.next_retry.is_some_and(|t| now_inst < t);
                        if in_backoff {
                            continue;
                        }
                        let changed = st.last_key.as_deref() != Some(key.as_str());
                        let due_refresh = st
                            .last_push
                            .is_none_or(|t| now_inst.duration_since(t) >= args.refresh);

                        if changed || due_refresh {
                            if let Ok(encoded) = encode_compact(&payload) {
                                keys.insert(target.box_name.clone(), key);
                                to_push.push((target, encoded));
                            }
                        }
                    }

                    if !to_push.is_empty() {
                        let outcomes = push_targets(&to_push, args.timeout);
                        let done_inst = Instant::now();
                        let mut any_failed = false;

                        for outcome in outcomes {
                            let st = states.entry(outcome.box_name.clone()).or_default();
                            if let Some(err) = outcome.error {
                                any_failed = true;
                                if !st.failing {
                                    eprintln!("box-hostpulse: {}: {err}", outcome.box_name);
                                    st.failing = true;
                                    st.backoff = Duration::from_secs(5).min(args.refresh);
                                } else {
                                    st.backoff = (st.backoff * 2).min(args.refresh);
                                }
                                st.next_retry = Some(done_inst + st.backoff);
                            } else {
                                if st.failing {
                                    eprintln!("box-hostpulse: {}: recovered", outcome.box_name);
                                } else if !args.quiet && st.last_push.is_none() {
                                    let mode = if outcome.local { "local" } else { "ssh" };
                                    println!(
                                        "{}: pushed {}/{DATA_FILE_NAME} ({mode}, {} bytes)",
                                        outcome.box_name, outcome.data_dir, outcome.bytes
                                    );
                                }
                                st.failing = false;
                                st.next_retry = None;
                                st.backoff = Duration::from_secs(5).min(args.refresh);
                                st.last_push = Some(done_inst);
                                if let Some(key) = keys.remove(&outcome.box_name) {
                                    st.last_key = Some(key);
                                }
                            }
                        }

                        if args.once {
                            return Ok(if any_failed { EX_REFUSED } else { 0 });
                        }
                    } else if args.once {
                        return Ok(0);
                    }
                }
            }
            Err(err) => {
                if args.once {
                    return Err(BoxError::refused(format!("snapshot error: {err}")));
                }
                eprintln!("box-hostpulse: snapshot error: {err}");
            }
        }

        if args.once || signals.is_cancelled() {
            return Ok(0);
        }
        sleep_until_or_signal(tick_start + args.interval, &signals);
        if signals.is_cancelled() {
            return Ok(0);
        }
    }
}

/// Run the boxq hostpulse subcommand and return its exit code.
pub fn main_hostpulse(argv: &[String], env: &HashMap<String, String>) -> i32 {
    if argv.is_empty()
        || wants_help(
            argv,
            &[
                "--data-dir",
                "--local-dir",
                "--remote-dir",
                "--timeout",
                "--interval",
                "--refresh",
            ],
        )
    {
        println!("{HOSTPULSE_HELP}");
        return 0;
    }

    let cdir = config::conf_dir(env);
    let sdir = config::state_dir(env);
    let clock = match Clock::from_env(env) {
        Ok(c) => c,
        Err(msg) => {
            eprintln!("box-hostpulse: {msg}");
            return crate::errors::EX_USAGE;
        }
    };

    let sub = argv[0].as_str();
    let rest = &argv[1..];
    let result = match sub {
        "dump" => run_dump(rest, &cdir, &sdir, &clock, env),
        "push" => run_push(rest, &cdir, &sdir, &clock),
        "watch" => run_watch(rest, &cdir, &sdir, &clock),
        _ => Err(BoxError::usage(format!(
            "unknown subcommand '{sub}' (use dump, push, or watch)"
        ))),
    };

    match result {
        Ok(code) => code,
        Err(err) => {
            eprintln!("box-hostpulse: {}", err.message);
            err.code
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_dump_push_and_watch_args() {
        let d = parse_dump_args(&["workstation".to_string(), "--pretty".to_string()]).unwrap();
        assert_eq!(d.box_name.as_deref(), Some("workstation"));
        assert!(d.pretty);
        assert!(parse_dump_args(&["workstation".to_string(), "--all".to_string()]).is_err());

        let p = parse_push_args(&[
            "workstation".to_string(),
            "--data-dir".to_string(),
            "/run/hostpulse/data".to_string(),
            "--timeout=3s".to_string(),
            "--dry-run".to_string(),
        ])
        .unwrap();
        assert_eq!(p.targets, vec!["workstation"]);
        assert_eq!(p.data_dir.as_deref(), Some("/run/hostpulse/data"));
        assert_eq!(p.timeout, Duration::from_secs(3));
        assert!(p.dry_run);

        let w = parse_watch_args(&[
            "--interval".to_string(),
            "3s".to_string(),
            "--refresh".to_string(),
            "1m".to_string(),
            "--once".to_string(),
        ])
        .unwrap();
        assert_eq!(w.interval, Duration::from_secs(3));
        assert_eq!(w.refresh, Duration::from_secs(60));
        assert!(w.once);

        assert!(parse_push_args(&["--data-dir".to_string(), "relative/path".to_string()]).is_err());
    }
}
