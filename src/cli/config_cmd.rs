//! CLI parser and entry point for box-config.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use regex::Regex;
use serde_json::Value;

use crate::cli::{split_opt, wants_help};
use crate::clock::iso;
use crate::config::{self, BoxConfig, QueueConfig};
use crate::duration::format_duration;
use crate::errors::{BoxError, BoxResult};

const CONFIG_USAGE: &str = "usage: box-config check [--no-ssh] | show";
const SSH_CHECK_TIMEOUT_S: f64 = 20.0;

const CONFIG_HELP: &str = "\
usage:
  box-config check [--no-ssh]
  box-config show

Check or show box and queue config files from BOX_CONF_DIR.

Subcommands:
  check [--no-ssh]  Check all <box>.conf files for duplicate host names,
                    an ssh value not in hosts, and agy ssh key access.
                    Also run ssh BatchMode checks unless --no-ssh is set.
  show              Print the loaded box configs and queue.conf values.

Options:
  -h, --help        Show this help text and exit.";

#[derive(Debug, Clone)]
pub struct ConfigArgs {
    pub action: String,
    pub no_ssh: bool,
}

pub fn parse_config_args(argv: &[String]) -> BoxResult<ConfigArgs> {
    if argv.is_empty() || argv[0] == "-h" || argv[0] == "--help" {
        return Err(BoxError::usage(CONFIG_USAGE));
    }

    let action = argv[0].as_str();
    let rest = &argv[1..];

    if action == "show" {
        if let Some(arg) = rest.first() {
            if arg == "-h" || arg == "--help" {
                return Err(BoxError::usage(CONFIG_USAGE));
            }
            if arg.starts_with('-') {
                return Err(BoxError::usage(format!("unknown option '{arg}'")));
            }
            return Err(BoxError::usage(format!("unexpected argument '{arg}'")));
        }
        return Ok(ConfigArgs {
            action: "show".to_string(),
            no_ssh: false,
        });
    }

    if action == "check" {
        let mut no_ssh = false;
        for arg in rest {
            if arg == "-h" || arg == "--help" {
                return Err(BoxError::usage(CONFIG_USAGE));
            }
            if !arg.starts_with('-') {
                return Err(BoxError::usage(format!("unexpected argument '{arg}'")));
            }
            let (opt, _, has_eq) = split_opt(arg);
            if opt == "--no-ssh" {
                if has_eq {
                    return Err(BoxError::usage("option '--no-ssh' takes no value"));
                }
                no_ssh = true;
                continue;
            }
            return Err(BoxError::usage(format!("unknown option '{arg}'")));
        }
        return Ok(ConfigArgs {
            action: "check".to_string(),
            no_ssh,
        });
    }

    if action.starts_with('-') {
        return Err(BoxError::usage(format!("unknown option '{action}'")));
    }
    Err(BoxError::usage(format!(
        "unknown subcommand '{action}' ({CONFIG_USAGE})"
    )))
}

fn agy_ssh_hosts(home: &Path) -> HashMap<String, bool> {
    let folder = home.join(".agy-docker").join("ssh");
    let path = folder.join("config");
    let Ok(raw) = fs::read_to_string(&path) else {
        return HashMap::new();
    };
    let host_re = Regex::new(r"(?i)^host(?:\s*=\s*|\s+)(.*)$").expect("static regex");
    let mut blocks: Vec<(Vec<String>, Vec<String>)> = Vec::new();

    for raw_line in raw.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(caps) = host_re.captures(line) {
            let mut words = Vec::new();
            let tail = caps.get(1).map(|m| m.as_str()).unwrap_or("");
            for word in tail.split_whitespace() {
                if word.starts_with('#') {
                    break;
                }
                let cleaned = word.trim_matches(|c| c == '"' || c == '\'');
                if !cleaned.is_empty() && !cleaned.starts_with('!') {
                    words.push(cleaned.to_string());
                }
            }
            blocks.push((words, Vec::new()));
            continue;
        }
        let mut parts = line.splitn(2, char::is_whitespace);
        if let (Some(k), Some(rest)) = (parts.next(), parts.next()) {
            if k.eq_ignore_ascii_case("identityfile") {
                if let Some(last) = blocks.last_mut() {
                    let val = rest.trim().trim_matches(|c| c == '"' || c == '\'');
                    last.1.push(val.to_string());
                }
            }
        }
    }

    let key_present = |files: &[String]| -> bool {
        let defaults = [
            "~/.ssh/id_rsa".to_string(),
            "~/.ssh/id_ecdsa".to_string(),
            "~/.ssh/id_ed25519".to_string(),
        ];
        let list: &[String] = if files.is_empty() { &defaults } else { files };
        for item in list {
            let stripped = item.strip_prefix("~/.ssh/").unwrap_or(item);
            if let Some(fname) = Path::new(stripped).file_name() {
                if folder.join(fname).exists() {
                    return true;
                }
            }
        }
        false
    };

    let mut result: HashMap<String, bool> = HashMap::new();
    for (words, files) in blocks {
        let usable = key_present(&files);
        for word in words {
            let entry = result.entry(word).or_insert(false);
            *entry = *entry || usable;
        }
    }
    result
}

fn matcher_covers_run_command(matcher: Option<&Value>) -> bool {
    let Some(s) = matcher.and_then(Value::as_str) else {
        return false;
    };
    if matches!(s, "" | "*" | "run_command") {
        return true;
    }
    Regex::new(s).is_ok_and(|re| re.is_match("run_command"))
}

fn agy_box_guard_enabled(home: &Path) -> bool {
    let hooks_path = home.join(".gemini").join("config").join("hooks.json");
    let Ok(raw) = fs::read_to_string(&hooks_path) else {
        return false;
    };
    let Ok(Value::Object(data)) = serde_json::from_str::<Value>(&raw) else {
        return false;
    };
    for hook_cfg in data.values() {
        let Some(cfg_obj) = hook_cfg.as_object() else {
            continue;
        };
        if cfg_obj.get("enabled") == Some(&Value::Bool(false)) {
            continue;
        }
        let Some(Value::Array(pre_groups)) = cfg_obj.get("PreToolUse") else {
            continue;
        };
        for group in pre_groups {
            let Some(gobj) = group.as_object() else {
                continue;
            };
            let matcher = gobj.get("matcher");
            let covers = match matcher {
                None => true,
                Some(m) => matcher_covers_run_command(Some(m)),
            };
            if !covers {
                continue;
            }
            let Some(Value::Array(handlers)) = gobj.get("hooks") else {
                continue;
            };
            for handler in handlers {
                if let Some(cmd) = handler
                    .as_object()
                    .and_then(|h| h.get("command"))
                    .and_then(Value::as_str)
                {
                    if cmd.contains("box-guard") {
                        return true;
                    }
                }
            }
        }
    }
    false
}

fn format_config_show(boxes: &BTreeMap<String, BoxConfig>, qconf: &QueueConfig) -> String {
    let mut lines: Vec<String> = Vec::new();
    if boxes.is_empty() {
        lines.push("boxes: (none)".to_string());
    } else {
        for cfg in boxes.values() {
            if !lines.is_empty() {
                lines.push(String::new());
            }
            let mode_until_text = cfg.mode_until.map(iso).unwrap_or_default();
            let threads_text = cfg.threads.map(|t| t.to_string()).unwrap_or_default();
            let mem_gb_text = cfg.mem_gb.map(|m| m.to_string()).unwrap_or_default();
            let slot_threads_text = cfg.slot_threads.map(|t| t.to_string()).unwrap_or_default();
            let slot_mem_gb_text = cfg.slot_mem_gb.map(|m| m.to_string()).unwrap_or_default();
            let gpus_text = cfg.gpus_text().unwrap_or_default();
            lines.extend([
                format!("box {}:", cfg.name),
                format!("  name={}", cfg.name),
                format!("  ssh={}", cfg.ssh),
                format!("  hosts={}", cfg.hosts.join(" ")),
                format!("  class={}", cfg.cls),
                format!("  tags={}", cfg.tags.join(" ")),
                format!("  slots={}", cfg.slots),
                format!("  mode={}", cfg.mode),
                format!("  mode_until={mode_until_text}"),
                format!("  mode_note={}", cfg.mode_note),
                format!("  os={}", cfg.os),
                format!("  arch={}", cfg.arch),
                format!("  threads={threads_text}"),
                format!("  mem_gb={mem_gb_text}"),
                format!("  slot_threads={slot_threads_text}"),
                format!("  slot_mem_gb={slot_mem_gb_text}"),
                format!("  gpus={gpus_text}"),
                format!("  perf_epoch={}", cfg.perf_epoch),
                format!("  light_max={}", cfg.light_max),
                format!(
                    "  max_est_shared={}",
                    format_duration(cfg.max_est_shared as f64)
                ),
                format!(
                    "  max_est_exclusive={}",
                    format_duration(cfg.max_est_exclusive as f64)
                ),
                format!("  transport={}", cfg.transport),
                format!("  copy_tool={}", cfg.copy_tool),
            ]);
            if cfg.light_rate_disabled {
                lines.push("  light_rate=0".to_string());
            } else if let (Some(c), Some(w)) = (cfg.light_rate_count, cfg.light_rate_window) {
                lines.push(format!("  light_rate={c}/{}", format_duration(w as f64)));
            }
            if let Some(v) = cfg.max_slots_per_agent {
                lines.push(format!("  max_slots_per_agent={v}"));
            }
            if let Some(v) = cfg.max_queued_per_agent {
                lines.push(format!("  max_queued_per_agent={v}"));
            }
            if let Some(v) = cfg.max_exclusive_per_agent {
                lines.push(format!("  max_exclusive_per_agent={v}"));
            }
            if cfg.preserve_cwd {
                lines.push("  preserve_cwd=true".to_string());
            }
            if !cfg.cgroup_slice.is_empty() {
                lines.push(format!("  cgroup_slice={}", cfg.cgroup_slice));
            }
            if !cfg.slot_cpus.is_empty() {
                lines.push(format!("  slot_cpus={}", cfg.slot_cpus.join(";")));
            }
            if !cfg.slot_cpu_quota.is_empty() {
                lines.push(format!("  slot_cpu_quota={}", cfg.slot_cpu_quota));
            }
            if !cfg.light_cpus.is_empty() {
                lines.push(format!("  light_cpus={}", cfg.light_cpus));
            }
            if !cfg.light_cpu_quota.is_empty() {
                lines.push(format!("  light_cpu_quota={}", cfg.light_cpu_quota));
            }
            if cfg.hostpulse_disabled {
                lines.push("  hostpulse_data_dir=off".to_string());
            } else if !cfg.hostpulse_data_dir.is_empty() {
                lines.push(format!("  hostpulse_data_dir={}", cfg.hostpulse_data_dir));
            }
        }
    }

    lines.push(String::new());
    lines.extend([
        "queue:".to_string(),
        format!("  grace_factor={}", qconf.grace_factor),
        format!("  grace_min={}", format_duration(qconf.grace_min as f64)),
        format!(
            "  freeze_window={}",
            format_duration(qconf.freeze_window as f64)
        ),
        format!("  overrun_step={}", qconf.overrun_step),
        format!(
            "  overrun_min={}",
            format_duration(qconf.overrun_min as f64)
        ),
        format!(
            "  stop_margin={}",
            format_duration(qconf.stop_margin as f64)
        ),
        format!("  require_est={}", qconf.require_est),
        format!("  local_guard={}", qconf.local_guard),
        format!(
            "  default_est_shared={}",
            format_duration(qconf.default_est_shared as f64)
        ),
        format!(
            "  default_est_exclusive={}",
            format_duration(qconf.default_est_exclusive as f64)
        ),
        format!("  max_slots_per_agent={}", qconf.max_slots_per_agent),
        format!("  max_queued_per_agent={}", qconf.max_queued_per_agent),
        format!(
            "  max_exclusive_per_agent={}",
            qconf.max_exclusive_per_agent
        ),
        format!(
            "  heartbeat_timeout={}",
            format_duration(qconf.heartbeat_timeout as f64)
        ),
        format!(
            "  light_timeout={}",
            format_duration(qconf.light_timeout as f64)
        ),
        format!(
            "  light_rate={}/{}",
            qconf.light_rate_count,
            format_duration(qconf.light_rate_window as f64)
        ),
        format!(
            "  copy_timeout={}",
            format_duration(qconf.copy_timeout as f64)
        ),
        format!("  copy_max={}", qconf.copy_max),
        format!(
            "  tombstone_keep={}",
            format_duration(qconf.tombstone_keep as f64)
        ),
    ]);
    if !qconf.hostpulse_data_dir.is_empty() {
        lines.push(format!("  hostpulse_data_dir={}", qconf.hostpulse_data_dir));
    }
    lines.join("\n")
}

fn run_ssh_check(ssh_host: &str) -> Result<i32, String> {
    let mut child = match Command::new("ssh")
        .args([
            "-o",
            "BatchMode=yes",
            "-o",
            "ConnectTimeout=10",
            ssh_host,
            "true",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
    {
        Ok(c) => c,
        Err(e) if e.kind() == ErrorKind::NotFound => return Err("ssh not found".to_string()),
        Err(e) => return Err(format!("{e}")),
    };

    let deadline = Instant::now() + Duration::from_secs_f64(SSH_CHECK_TIMEOUT_S);
    loop {
        match child.try_wait() {
            Ok(Some(st)) => return Ok(st.code().unwrap_or(1)),
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err("timed out (20s)".to_string());
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(e) => return Err(format!("{e}")),
        }
    }
}

/// Run the box-config command and return its exit code.
pub fn main_config(argv: &[String], env: &HashMap<String, String>) -> i32 {
    if wants_help(argv, &[]) {
        println!("{CONFIG_HELP}");
        return 0;
    }
    match main_config_inner(argv, env) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("box: {}", err.message);
            err.code
        }
    }
}

fn main_config_inner(argv: &[String], env: &HashMap<String, String>) -> BoxResult<i32> {
    let args = parse_config_args(argv)?;
    let cdir = config::conf_dir(env);
    let boxes = config::load_boxes(&cdir);

    if args.action == "show" {
        let qconf = config::load_queue_config(&cdir);
        println!("{}", format_config_show(&boxes, &qconf));
        return Ok(0);
    }

    let mut problems = config::check_boxes(&boxes);
    let home = config::home_dir(env);
    let agy_hosts = agy_ssh_hosts(&home);
    let agy_guarded = agy_box_guard_enabled(&home);

    for (box_name, cfg) in &boxes {
        let mut checked_names: Vec<&str> = Vec::new();
        for host in cfg.hosts.iter().map(String::as_str) {
            if !host.is_empty() && !checked_names.contains(&host) {
                checked_names.push(host);
            }
        }
        if !cfg.ssh.is_empty() && !checked_names.contains(&cfg.ssh.as_str()) {
            checked_names.push(cfg.ssh.as_str());
        }
        for host in checked_names {
            let Some(&usable) = agy_hosts.get(host) else {
                continue;
            };
            if usable {
                if !agy_guarded {
                    problems.push(format!(
                        "box {box_name}: the agy container ssh config names '{host}' \
                         and has its key, but ~/.gemini/config/hooks.json has no enabled \
                         box-guard PreToolUse hook"
                    ));
                }
            } else {
                println!(
                    "box-config: note: the agy container ssh config names '{host}', \
                     but its key is not there; agy cannot connect"
                );
            }
        }
    }

    if !args.no_ssh {
        for (box_name, cfg) in &boxes {
            if cfg.transport != "ssh" {
                continue;
            }
            match run_ssh_check(&cfg.ssh) {
                Ok(0) => {}
                Ok(rc) => problems.push(format!("box {box_name}: ssh check failed (exit {rc})")),
                Err(msg) if msg == "timed out (20s)" => {
                    problems.push(format!("box {box_name}: ssh check timed out (20s)"))
                }
                Err(msg) => {
                    problems.push(format!("box {box_name}: ssh check failed ({msg})"));
                }
            }
        }
    }

    if !problems.is_empty() {
        for problem in problems {
            println!("{problem}");
        }
        return Ok(1);
    }

    println!("box-config: {} boxes, no problems", boxes.len());
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "boxq-test-config-cmd-{name}-{}-{}",
            std::process::id(),
            TEST_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn test_format_config_show_includes_facts_keys() {
        let mut boxes = BTreeMap::new();

        let mut worker = BoxConfig::default_for("worker-01");
        worker.os = "linux".to_string();
        worker.arch = "x86_64".to_string();
        worker.threads = Some(16);
        worker.mem_gb = Some(64);
        worker.slot_threads = Some(8);
        worker.slot_mem_gb = Some(32);
        worker.gpus = Some(config::parse_gpus("nvidia:24g").unwrap());
        boxes.insert("worker-01".to_string(), worker);

        let mut worker2 = BoxConfig::default_for("worker-02");
        worker2.gpus = Some(Vec::new());
        boxes.insert("worker-02".to_string(), worker2);

        let workstation = BoxConfig::default_for("workstation");
        boxes.insert("workstation".to_string(), workstation);

        let out = format_config_show(&boxes, &QueueConfig::default());
        assert!(out.contains(
            "box worker-01:\n\
             \x20 name=worker-01\n\
             \x20 ssh=worker-01\n\
             \x20 hosts=worker-01\n\
             \x20 class=worker-01\n\
             \x20 tags=\n\
             \x20 slots=2\n\
             \x20 mode=off\n\
             \x20 mode_until=\n\
             \x20 mode_note=\n\
             \x20 os=linux\n\
             \x20 arch=x86_64\n\
             \x20 threads=16\n\
             \x20 mem_gb=64\n\
             \x20 slot_threads=8\n\
             \x20 slot_mem_gb=32\n\
             \x20 gpus=nvidia:24g\n\
             \x20 perf_epoch="
        ));
        assert!(out.contains(
            "box worker-02:\n\
             \x20 name=worker-02\n\
             \x20 ssh=worker-02\n\
             \x20 hosts=worker-02\n\
             \x20 class=worker-02\n\
             \x20 tags=\n\
             \x20 slots=2\n\
             \x20 mode=off\n\
             \x20 mode_until=\n\
             \x20 mode_note=\n\
             \x20 os=linux\n\
             \x20 arch=\n\
             \x20 threads=\n\
             \x20 mem_gb=\n\
             \x20 slot_threads=\n\
             \x20 slot_mem_gb=\n\
             \x20 gpus=none\n\
             \x20 perf_epoch="
        ));
        assert!(out.contains(
            "box workstation:\n\
             \x20 name=workstation\n\
             \x20 ssh=workstation\n\
             \x20 hosts=workstation\n\
             \x20 class=workstation\n\
             \x20 tags=\n\
             \x20 slots=2\n\
             \x20 mode=off\n\
             \x20 mode_until=\n\
             \x20 mode_note=\n\
             \x20 os=linux\n\
             \x20 arch=\n\
             \x20 threads=\n\
             \x20 mem_gb=\n\
             \x20 slot_threads=\n\
             \x20 slot_mem_gb=\n\
             \x20 gpus=\n\
             \x20 perf_epoch="
        ));
    }

    #[test]
    fn test_main_config_check_reports_bad_facts_values() {
        let root = temp_dir("check-bad");
        let conf = root.join("conf");
        let home = root.join("home");
        fs::create_dir_all(&conf).unwrap();
        fs::create_dir_all(&home).unwrap();

        let mut env = HashMap::new();
        env.insert(
            "BOX_CONF_DIR".to_string(),
            conf.to_string_lossy().to_string(),
        );
        env.insert("BOX_HOME".to_string(), home.to_string_lossy().to_string());

        fs::write(
            conf.join("worker-01.conf"),
            "ssh=worker-01\n\
             hosts=worker-01\n\
             mode=shared\n\
             slots=2\n\
             arch=amd64\n\
             threads=16\n\
             mem_gb=64\n\
             slot_threads=8\n\
             slot_mem_gb=32\n",
        )
        .unwrap();
        let rc_ok = main_config(&["check".to_string(), "--no-ssh".to_string()], &env);
        assert_eq!(rc_ok, 0);

        fs::write(
            conf.join("worker-02.conf"),
            "ssh=worker-02\n\
             hosts=worker-02\n\
             mode=shared\n\
             slots=2\n\
             arch=riscv\n\
             mem_gb=0\n\
             slot_threads=bad\n\
             slot_mem_gb=-1\n",
        )
        .unwrap();
        let boxes = config::load_boxes(&conf);
        let issues = config::check_boxes(&boxes);
        assert!(issues.contains(&"worker-02: unknown arch 'riscv'".to_string()));
        assert!(issues.contains(&"worker-02: bad mem_gb value '0'".to_string()));
        assert!(issues.contains(&"worker-02: bad slot_threads value 'bad'".to_string()));
        assert!(issues.contains(&"worker-02: bad slot_mem_gb value '-1'".to_string()));

        let rc_bad = main_config(&["check".to_string(), "--no-ssh".to_string()], &env);
        assert_eq!(rc_bad, 1);

        let _ = fs::remove_dir_all(&root);
    }
}
