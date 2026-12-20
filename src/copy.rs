//! Argument checks, lock control, and command execution for box-cp.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::ErrorKind;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use regex::Regex;

use crate::cleanup::box_dir;
use crate::clock::{hhmm, Clock};
use crate::config::{self, BoxConfig};
use crate::duration::format_duration;
use crate::errors::{BoxError, BoxResult, EX_HARDLIMIT, EX_REFUSED};
use crate::light;
use crate::liveness::take_lock;
use crate::platform::{signal_process_group, FileLock, SignalGuard};
use crate::views::{self, Snapshot};

const RSYNC_VALUE_OPTS: &[&str] = &[
    "-e",
    "--rsh",
    "--exclude",
    "--include",
    "--filter",
    "-f",
    "--exclude-from",
    "--include-from",
    "--files-from",
    "--rsync-path",
    "--chmod",
    "--log-file",
    "-T",
    "--temp-dir",
    "--partial-dir",
    "--backup-dir",
    "--compare-dest",
    "--link-dest",
    "--copy-dest",
    "--port",
    "-B",
    "--block-size",
];

const SCP_VALUE_OPTS: &[&str] = &["-P", "-i", "-o", "-F", "-c", "-l", "-S", "-J", "-D", "-X"];

const STOP_KILL_DELAY_S: f64 = 10.0;
const RUN_POLL_S: f64 = 0.05;

fn remote_path_re() -> Regex {
    Regex::new(r"^(?:[^@/:\s]+@)?([^/:\s]+):").expect("static regex")
}

/// Validate rsync or scp arguments and return the indexes of remote paths.
pub fn check_copy_args(
    box_cfg: &BoxConfig,
    argv: &[String],
    _boxes: &BTreeMap<String, BoxConfig>,
) -> BoxResult<Vec<usize>> {
    if argv.is_empty() || (argv[0] != "rsync" && argv[0] != "scp") {
        return Err(BoxError::usage("box-cp runs only rsync or scp"));
    }

    let value_opts = if argv[0] == "rsync" {
        RSYNC_VALUE_OPTS
    } else {
        SCP_VALUE_OPTS
    };

    let mut allowed_hosts: HashSet<&str> = box_cfg.hosts.iter().map(String::as_str).collect();
    allowed_hosts.insert(box_cfg.name.as_str());
    if !box_cfg.ssh.is_empty() {
        allowed_hosts.insert(box_cfg.ssh.as_str());
    }

    let re = remote_path_re();
    let mut remote_idx: Vec<usize> = Vec::new();
    let mut end_of_opts = false;
    let mut i = 1usize;

    while i < argv.len() {
        let word = argv[i].as_str();
        if !end_of_opts {
            if word == "--" {
                end_of_opts = true;
                i += 1;
                continue;
            }
            if value_opts.contains(&word) {
                i += 2;
                continue;
            }
            if word.starts_with('-') {
                i += 1;
                continue;
            }
        }
        if let Some(caps) = re.captures(word) {
            let host = caps.get(1).map(|m| m.as_str()).unwrap_or("");
            if !allowed_hosts.contains(host) {
                return Err(BoxError::usage(format!(
                    "remote path '{word}' is not on {}",
                    box_cfg.name
                )));
            }
            remote_idx.push(i);
        }
        i += 1;
    }

    if remote_idx.is_empty() {
        return Err(BoxError::usage(format!(
            "no remote path names {}; give <host>:<path>",
            box_cfg.name
        )));
    }
    Ok(remote_idx)
}

/// Convert remote host:path arguments to local paths for transport=local.
pub fn local_argv(argv: &[String], remote_idx: &[usize]) -> Vec<String> {
    let re = remote_path_re();
    let mut out = argv.to_vec();
    for &idx in remote_idx {
        if let Some(word) = out.get(idx).cloned() {
            if let Some(m) = re.find(&word) {
                out[idx] = word[m.end()..].to_string();
            }
        }
    }
    out
}

/// Split a LOCAL:REMOTE or REMOTE:LOCAL spec on the first colon.
pub fn split_spec(spec: &str, option: &str) -> BoxResult<(String, String)> {
    let opt = if option.starts_with("--") {
        option.to_string()
    } else {
        format!("--{option}")
    };
    let form = if opt == "--pull" {
        "REMOTE:LOCAL"
    } else {
        "LOCAL:REMOTE"
    };
    let Some((first, second)) = spec.split_once(':') else {
        return Err(BoxError::usage(format!("{opt} needs {form}")));
    };
    if first.is_empty() || second.is_empty() {
        return Err(BoxError::usage(format!("{opt} needs {form}")));
    }
    Ok((first.to_string(), second.to_string()))
}

fn command_exists_in_path(prog: &str) -> bool {
    let Ok(path_var) = std::env::var("PATH") else {
        return false;
    };
    for dir in std::env::split_paths(&path_var) {
        let cand = dir.join(prog);
        if let Ok(meta) = std::fs::metadata(&cand) {
            if meta.is_file() && (meta.permissions().mode() & 0o111) != 0 {
                return true;
            }
        }
    }
    false
}

/// Build the command argv for one push or pull transfer on box_cfg.
pub fn transfer_argv(
    box_cfg: &BoxConfig,
    src: &str,
    dst: &str,
    direction: &str,
) -> Result<Vec<String>, String> {
    if direction != "push" && direction != "pull" {
        return Err(format!("unknown transfer direction: '{direction}'"));
    }

    if box_cfg.transport == "local" {
        if command_exists_in_path("rsync") {
            return Ok(vec![
                "rsync".to_string(),
                "-a".to_string(),
                src.to_string(),
                dst.to_string(),
            ]);
        }
        return Ok(vec![
            "cp".to_string(),
            "-a".to_string(),
            src.to_string(),
            dst.to_string(),
        ]);
    }

    if box_cfg.transport != "ssh" {
        return Err(format!("unknown transport: '{}'", box_cfg.transport));
    }

    let (src_arg, dst_arg) = if direction == "push" {
        (src.to_string(), format!("{}:{dst}", box_cfg.ssh))
    } else {
        (format!("{}:{src}", box_cfg.ssh), dst.to_string())
    };

    if box_cfg.copy_tool == "rsync" {
        return Ok(vec![
            "rsync".to_string(),
            "-a".to_string(),
            src_arg,
            dst_arg,
        ]);
    }
    if box_cfg.copy_tool == "scp" {
        return Ok(vec![
            "scp".to_string(),
            "-r".to_string(),
            "-q".to_string(),
            src_arg,
            dst_arg,
        ]);
    }
    Err(format!("unknown copy_tool: '{}'", box_cfg.copy_tool))
}

/// Run push or pull transfers in order and return the first non-zero exit code.
pub fn run_transfers(box_cfg: &BoxConfig, specs: &[String], direction: &str) -> i32 {
    let option = if direction == "push" {
        "--push"
    } else {
        "--pull"
    };
    for spec in specs {
        let Ok((src, dst)) = split_spec(spec, option) else {
            return crate::errors::EX_USAGE;
        };
        if direction == "push" {
            eprintln!("box: push {src} -> {}:{dst}", box_cfg.name);
        } else {
            eprintln!("box: pull {}:{src} -> {dst}", box_cfg.name);
        }
        let Ok(argv) = transfer_argv(box_cfg, &src, &dst, direction) else {
            return crate::errors::EX_USAGE;
        };
        let status = match Command::new(&argv[0])
            .args(&argv[1..])
            .stdin(Stdio::null())
            .status()
        {
            Ok(st) => st,
            Err(err) => {
                if err.kind() == ErrorKind::NotFound {
                    eprintln!("box: {}: command not found", argv[0]);
                } else {
                    eprintln!("box: cannot run '{}': {err}", argv[0]);
                }
                return 127;
            }
        };
        let rc = match status.code() {
            Some(c) => c,
            None => status.signal().map(|s| 128 + s).unwrap_or(1),
        };
        if rc != 0 {
            return rc;
        }
    }
    0
}

fn near_exclusive_reservation(snap: &Snapshot, box_name: &str) -> Option<(String, f64)> {
    let waiting = snap.state.waiting();
    let waiting_by_id: HashMap<&str, &crate::model::Request> =
        waiting.iter().map(|r| (r.id.as_str(), r)).collect();
    let limit_s = snap.qconf.copy_timeout as f64;
    let mut chosen: Option<(f64, String)> = None;

    for req_id in &snap.plan.order {
        let Some(&req) = waiting_by_id.get(req_id.as_str()) else {
            continue;
        };
        let Some(entry) = snap.plan.entries.get(req_id) else {
            continue;
        };
        if req.kind != "exclusive" || req.allow_io {
            continue;
        }
        if entry.box_name.as_deref() != Some(box_name) {
            continue;
        }
        let Some(eta) = entry.eta else {
            continue;
        };
        if eta - snap.now <= limit_s {
            let better = chosen.as_ref().is_none_or(|(cur_eta, _)| eta < *cur_eta);
            if better {
                chosen = Some((eta, req.id.clone()));
            }
        }
    }
    chosen.map(|(eta, id)| (id, eta))
}

fn take_copy_lock(bdir: &Path, copy_max: usize, box_name: &str) -> BoxResult<FileLock> {
    for idx in 1..=copy_max {
        if let Some(lock) = take_lock(&bdir.join(format!("copy.lock.{idx}"))) {
            return Ok(lock);
        }
    }
    Err(BoxError::new(
        EX_REFUSED,
        format!("{copy_max} copies already run to {box_name}; try again later"),
    ))
}

fn run_copy_process(
    run_argv: &[String],
    timeout_s: i64,
    clock: &Clock,
    sigs: &SignalGuard,
) -> BoxResult<i32> {
    if sigs.is_cancelled() {
        return Ok(sigs.exit_code());
    }

    let timeout_real_s = clock.real(timeout_s as f64);
    let start_mono = Instant::now();
    let deadline = start_mono + Duration::from_secs_f64(timeout_real_s);

    let mut cmd = Command::new(&run_argv[0]);
    cmd.args(&run_argv[1..]);
    unsafe {
        cmd.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let mut child = cmd.spawn().map_err(|err| {
        if err.kind() == ErrorKind::NotFound {
            BoxError::new(127, format!("{}: command not found", run_argv[0]))
        } else {
            BoxError::new(127, format!("cannot run '{}': {err}", run_argv[0]))
        }
    })?;
    let cpid = child.id() as i32;

    let mut stop_kind: Option<&str> = None;
    let mut stop_stage = 0u8;
    let mut kill_at = start_mono;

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
                signal_process_group(cpid, libc::SIGTERM);
                stop_stage = 1;
                kill_at = now_mono + Duration::from_secs_f64(STOP_KILL_DELAY_S);
            } else if now_mono >= deadline {
                stop_kind = Some("timeout");
                signal_process_group(cpid, libc::SIGTERM);
                stop_stage = 1;
                kill_at = now_mono + Duration::from_secs_f64(STOP_KILL_DELAY_S);
            }
        } else if stop_stage == 1 {
            if sigs.is_cancelled() {
                stop_kind = Some("cancelled");
            }
            if now_mono >= kill_at {
                signal_process_group(cpid, libc::SIGKILL);
                stop_stage = 2;
            }
        } else if sigs.is_cancelled() {
            stop_kind = Some("cancelled");
        }

        let next_event = if stop_stage == 0 {
            deadline
        } else if stop_stage == 1 {
            kill_at
        } else {
            now_mono + Duration::from_secs_f64(RUN_POLL_S)
        };

        let wait_s = if next_event > now_mono {
            (next_event - now_mono).as_secs_f64().clamp(0.005, RUN_POLL_S)
        } else {
            0.005
        };
        std::thread::sleep(Duration::from_secs_f64(wait_s));
    };

    if stop_kind == Some("cancelled") || sigs.is_cancelled() {
        return Ok(sigs.exit_code());
    }

    if stop_kind == Some("timeout") {
        let limit_text = format_duration(timeout_s as f64);
        eprintln!("box: the copy stopped at the {limit_text} limit");
        return Ok(EX_HARDLIMIT);
    }

    let child_rc = match status.code() {
        Some(c) => c,
        None => status.signal().map(|s| 128 + s).unwrap_or(1),
    };
    Ok(child_rc)
}

/// Validate and run a box-cp command and return its exit code.
pub fn main_cp(argv: &[String], env: &HashMap<String, String>) -> i32 {
    match main_cp_inner(argv, env) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("box: {}", err.message);
            err.code
        }
    }
}

fn main_cp_inner(argv: &[String], env: &HashMap<String, String>) -> BoxResult<i32> {
    if argv.len() < 3 {
        return Err(BoxError::usage("usage: box-cp <box> -- rsync|scp <args>"));
    }
    if argv[1] != "--" {
        return Err(BoxError::usage("put the copy command after --"));
    }

    let box_spec = &argv[0];
    let copy_argv = &argv[2..];

    let cdir = config::conf_dir(env);
    let sdir = config::state_dir(env);
    let boxes = config::load_boxes(&cdir);
    let clock = Clock::from_env(env).map_err(BoxError::usage)?;

    let box_name = config::resolve_box(box_spec, &boxes)?;
    let box_cfg = &boxes[&box_name];
    let remote_idx = check_copy_args(box_cfg, copy_argv, &boxes)?;

    if box_cfg.mode == "off" {
        return Err(BoxError::refused(format!(
            "{} is off (owner pause)",
            box_cfg.name
        )));
    }
    if box_cfg.mode == "hold" {
        return Err(BoxError::refused(format!(
            "{} is held by the owner",
            box_cfg.name
        )));
    }

    if light::exclusive_blocks_io(&sdir, box_cfg).is_some() {
        return Err(BoxError::refused(format!(
            "an exclusive job runs on {}; copy after it ends",
            box_cfg.name
        )));
    }

    let snap = views::take_snapshot(&cdir, &sdir, &clock)
        .map_err(|e| BoxError::refused(format!("snapshot error: {e}")))?;
    if let Some((req_id, eta)) = near_exclusive_reservation(&snap, &box_cfg.name) {
        let limit_text = format_duration(snap.qconf.copy_timeout as f64);
        return Err(BoxError::refused(format!(
            "an exclusive job ({req_id}) starts on {} at about {}, \
             within the {limit_text} copy limit; put the copy into the job \
             (--push/--pull) or copy after it",
            box_cfg.name,
            hhmm(eta)
        )));
    }

    let run_argv = if box_cfg.transport == "local" {
        local_argv(copy_argv, &remote_idx)
    } else {
        copy_argv.to_vec()
    };

    let sigs = SignalGuard::install()
        .map_err(|e| BoxError::new(1, format!("signal setup failed: {e}")))?;
    if sigs.is_cancelled() {
        return Ok(sigs.exit_code());
    }

    let bdir = box_dir(&sdir, &box_cfg.name);
    let _lock = take_copy_lock(&bdir, snap.qconf.copy_max, &box_cfg.name)?;
    run_copy_process(&run_argv, snap.qconf.copy_timeout, &clock, &sigs)
}
