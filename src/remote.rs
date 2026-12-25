//! Build remote wrapper commands for local and ssh boxes.

use std::collections::BTreeSet;

use regex::Regex;

use crate::config::BoxConfig;
use crate::errors::{BoxError, BoxResult};

/// Refuse commands that try to detach a remote job from the session.
pub fn check_detached(cmd: &str) -> BoxResult<()> {
    let re = Regex::new(r"\b(nohup|setsid|disown)\b").expect("static regex");
    if re.is_match(cmd) {
        return Err(BoxError::usage(
            "detached remote jobs are not permitted (nohup, setsid, disown); \
             keep the job in the session",
        ));
    }
    let stripped = cmd.trim_end();
    if stripped.ends_with('&') && !stripped.ends_with("&&") {
        return Err(BoxError::usage(
            "a trailing '&' detaches the remote job; keep the job in the session",
        ));
    }
    Ok(())
}

/// Embedded POSIX/Bash 3.2+ and Bash 5 remote wrapper script.
pub const WRAPPER_TEXT: &str = include_str!("remote_wrap.sh");

/// Quote text for POSIX sh (exact parity with Python shlex.quote).
pub fn shlex_quote(s: &str) -> String {
    if s.is_empty() {
        return "''".to_string();
    }
    let is_safe = s.bytes().all(|b| {
        b.is_ascii_alphanumeric()
            || matches!(b, b'_' | b'@' | b'%' | b'+' | b'=' | b':' | b',' | b'.' | b'/' | b'-')
    });
    if is_safe {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        if ch == '\'' {
            out.push_str("'\"'\"'");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

/// Format a non-negative duration in seconds with up to 3 decimals.
pub fn format_seconds(value: f64) -> Result<String, String> {
    if !value.is_finite() || value < 0.0 {
        return Err(format!("bad seconds value: {value}"));
    }
    if value == 0.0 {
        return Ok("0".to_string());
    }
    let raw = format!("{value:.3}");
    let trimmed = raw.trim_end_matches('0').trim_end_matches('.');
    if trimmed == "0" {
        return Ok("0.001".to_string());
    }
    Ok(trimmed.to_string())
}

/// Expand a Linux CPU list (for example '0-3,24-27') into sorted unique IDs.
pub fn parse_cpu_list(spec: &str) -> Result<Vec<u32>, String> {
    let mut cpus: BTreeSet<u32> = BTreeSet::new();
    for part in spec.split(',') {
        let item = part.trim();
        if item.is_empty() {
            continue;
        }
        if let Some((lo_s, hi_s)) = item.split_once('-') {
            let lo: u32 = lo_s
                .parse()
                .map_err(|_| format!("bad cpu range: '{item}'"))?;
            let hi: u32 = hi_s
                .parse()
                .map_err(|_| format!("bad cpu range: '{item}'"))?;
            if lo > hi {
                return Err(format!("bad cpu range: '{item}'"));
            }
            for cpu in lo..=hi {
                cpus.insert(cpu);
            }
        } else {
            let cpu: u32 = item
                .parse()
                .map_err(|_| format!("bad cpu id: '{item}'"))?;
            cpus.insert(cpu);
        }
    }
    Ok(cpus.into_iter().collect())
}

/// Format CPU IDs as a compact sorted Linux CPU range string.
pub fn format_cpu_list(cpus: &[u32]) -> String {
    let ordered: Vec<u32> = cpus
        .iter()
        .copied()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if ordered.is_empty() {
        return String::new();
    }
    let mut ranges: Vec<String> = Vec::new();
    let mut start = ordered[0];
    let mut prev = ordered[0];
    for &cpu in &ordered[1..] {
        if cpu == prev + 1 {
            prev = cpu;
            continue;
        }
        if start != prev {
            ranges.push(format!("{start}-{prev}"));
        } else {
            ranges.push(start.to_string());
        }
        start = cpu;
        prev = cpu;
    }
    if start != prev {
        ranges.push(format!("{start}-{prev}"));
    } else {
        ranges.push(start.to_string());
    }
    ranges.join(",")
}

fn parse_quota_pct(quota: &str) -> Option<u64> {
    let num = quota.strip_suffix('%')?;
    if num.is_empty() || num.starts_with('0') || !num.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    num.parse().ok()
}

/// Scale a percentage CPUQuota by count, or keep 'infinity'.
pub fn scale_cpu_quota(quota: &str, count: usize) -> String {
    if quota.is_empty() || quota == "infinity" || count <= 1 {
        return quota.to_string();
    }
    if let Some(pct) = parse_quota_pct(quota) {
        return format!("{}%", pct * (count as u64));
    }
    quota.to_string()
}

fn threads_from_box(box_cfg: &BoxConfig, slots: Option<&[usize]>, light: bool) -> Option<usize> {
    if light {
        box_cfg.thread_share(1)
    } else {
        let held = slots.map_or(1, |s| s.len().max(1));
        box_cfg.thread_share(held)
    }
}

/// Return (cpus_spec, cpu_quota, thread_count) for a job on box_cfg.
pub fn slot_resources(
    box_cfg: &BoxConfig,
    slots: Option<&[usize]>,
    light: bool,
) -> (Option<String>, Option<String>, Option<usize>) {
    if box_cfg.os == "darwin" {
        return (None, None, threads_from_box(box_cfg, slots, light));
    }

    if light {
        let mut cpus_spec: Option<String> = None;
        if !box_cfg.light_cpus.is_empty() {
            if let Ok(list) = parse_cpu_list(&box_cfg.light_cpus) {
                cpus_spec = Some(format_cpu_list(&list));
            }
        } else if !box_cfg.slot_cpus.is_empty() {
            let mut all_cpus = Vec::new();
            for entry in box_cfg.slot_cpus.iter().take(box_cfg.slots) {
                if let Ok(list) = parse_cpu_list(entry) {
                    all_cpus.extend(list);
                }
            }
            if !all_cpus.is_empty() {
                cpus_spec = Some(format_cpu_list(&all_cpus));
            }
        }
        let quota = if !box_cfg.light_cpu_quota.is_empty() {
            Some(box_cfg.light_cpu_quota.clone())
        } else if !box_cfg.slot_cpu_quota.is_empty() {
            Some(box_cfg.slot_cpu_quota.clone())
        } else {
            None
        };
        let mut threads: Option<usize> = quota
            .as_deref()
            .and_then(parse_quota_pct)
            .map(|pct| (pct as usize / 100).max(1));
        if threads.is_none() {
            if let Some(ref spec) = cpus_spec {
                if let Ok(list) = parse_cpu_list(spec) {
                    threads = Some(list.len());
                }
            }
        }
        if threads.is_none() {
            threads = threads_from_box(box_cfg, None, true);
        }
        return (cpus_spec, quota, threads);
    }

    let slot_list = slots.unwrap_or(&[]);
    let mut cpus_spec: Option<String> = None;
    if !box_cfg.slot_cpus.is_empty() && !slot_list.is_empty() {
        let mut merged = Vec::new();
        for &slot_num in slot_list {
            if slot_num >= 1 {
                let idx = slot_num - 1;
                if let Some(entry) = box_cfg.slot_cpus.get(idx) {
                    if let Ok(list) = parse_cpu_list(entry) {
                        merged.extend(list);
                    }
                }
            }
        }
        if !merged.is_empty() {
            cpus_spec = Some(format_cpu_list(&merged));
        }
    }

    let quota = if !box_cfg.slot_cpu_quota.is_empty() {
        Some(scale_cpu_quota(
            &box_cfg.slot_cpu_quota,
            slot_list.len().max(1),
        ))
    } else {
        None
    };

    let mut threads: Option<usize> = cpus_spec
        .as_deref()
        .and_then(|s| parse_cpu_list(s).ok())
        .map(|v| v.len());
    if threads.is_none() {
        if let Some(ref q) = quota {
            if let Some(pct) = parse_quota_pct(q) {
                threads = Some((pct as usize / 100).max(1));
            }
        }
    }
    if threads.is_none() {
        threads = threads_from_box(box_cfg, Some(slot_list), false);
    }

    (cpus_spec, quota, threads)
}

fn valid_env_key(key: &str) -> bool {
    let mut chars = key.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Return the export prefix for env pairs, or empty text for an empty slice.
pub fn env_prefix(env: &[(String, String)]) -> Result<String, String> {
    if env.is_empty() {
        return Ok(String::new());
    }
    let mut parts = Vec::with_capacity(env.len());
    for (key, val) in env {
        if !valid_env_key(key) {
            return Err(format!("bad environment key: '{key}'"));
        }
        parts.push(format!("{key}={}", shlex_quote(val)));
    }
    Ok(format!("export {}; ", parts.join(" ")))
}

/// Return the standard environment pairs for a remote job.
pub fn job_env(
    box_name: &str,
    request_id: &str,
    est_s: i64,
    hard_s: i64,
    slots: Option<&str>,
    cpus: Option<&str>,
    threads: Option<usize>,
) -> Vec<(String, String)> {
    let mut env = vec![
        ("BOX_NAME".to_string(), box_name.to_string()),
        ("BOX_REQUEST_ID".to_string(), request_id.to_string()),
        ("BOX_EST_S".to_string(), est_s.to_string()),
        ("BOX_HARD_S".to_string(), hard_s.to_string()),
    ];
    if let Some(s) = slots {
        env.push(("BOX_SLOTS".to_string(), s.to_string()));
    }
    if let Some(c) = cpus {
        if !c.is_empty() {
            env.push(("BOX_CPUS".to_string(), c.to_string()));
        }
    }
    if let Some(t) = threads {
        env.push(("BOX_THREADS".to_string(), t.to_string()));
    }
    env
}

/// Adds the Rust tools to the end of `PATH`, because a job does not load the shell profile.
///
/// The folder is at the end, so it does not change the program that an existing job runs.
/// `~/.local/bin` is not in the list: it holds the box tools, and a job that waits for a second
/// job can block its own slot.
const JOB_PATH_PREFIX: &str = "export PATH=\"$PATH:$HOME/.cargo/bin\"; ";

fn cgroup_shell_prefix(
    slice_name: &str,
    cpus: Option<&str>,
    cpu_quota: Option<&str>,
) -> String {
    let mut parts = vec![
        "export XDG_RUNTIME_DIR=\"${XDG_RUNTIME_DIR:-/run/user/$(id -u)}\"".to_string(),
        format!(
            "_box_cg=(--user --scope --quiet --slice={})",
            shlex_quote(slice_name)
        ),
        // Recent systemd versions replace each `${NAME}` of the arguments before the job shell
        // reads them. Older versions do not know this option, and they do not replace the text.
        "if systemd-run --help 2>/dev/null | grep -q -e --expand-environment; then \
         _box_cg+=(--expand-environment=no); fi"
            .to_string(),
    ];
    if let Some(quota) = cpu_quota.filter(|q| !q.is_empty()) {
        parts.push(format!(
            "_box_cg+=(-p {})",
            shlex_quote(&format!("CPUQuota={quota}"))
        ));
    }
    if let Some(c) = cpus.filter(|s| !s.is_empty()) {
        parts.push(format!(
            "if grep -qw cpuset \"/sys/fs/cgroup/user.slice/user-$(id -u).slice/\
             user@$(id -u).service/cgroup.controllers\" 2>/dev/null; then \
             _box_cg+=(-p {}); fi",
            shlex_quote(&format!("AllowedCPUs={c}"))
        ));
    }
    let mut exec_cmd = "exec systemd-run \"${_box_cg[@]}\" -- ".to_string();
    if let Some(c) = cpus.filter(|s| !s.is_empty()) {
        exec_cmd.push_str(&format!("taskset -c {} ", shlex_quote(c)));
    }
    format!("{}; {exec_cmd}", parts.join("; "))
}

/// Build the command argv to run cmd on box_cfg through the wrapper.
#[allow(clippy::too_many_arguments)]
pub fn remote_command(
    box_cfg: &BoxConfig,
    cmd: &str,
    env: &[(String, String)],
    hard_real_s: f64,
    kill_delay_s: f64,
    eof_delay_s: f64,
    cwd: Option<&str>,
    cpus: Option<&str>,
    cpu_quota: Option<&str>,
) -> Result<Vec<String>, String> {
    let h_text = format_seconds(hard_real_s)?;
    let k_text = format_seconds(kill_delay_s)?;
    let e_text = format_seconds(eof_delay_s)?;
    let cwd_prefix = match cwd {
        Some(dir) if !dir.is_empty() => format!("cd -- {} || exit 64; ", shlex_quote(dir)),
        _ => String::new(),
    };
    let cmd2 = format!("{JOB_PATH_PREFIX}{}{cwd_prefix}{cmd}", env_prefix(env)?);

    let use_linux_limits = box_cfg.os != "darwin";

    if box_cfg.transport == "local" {
        let base_argv = vec![
            "bash".to_string(),
            "-c".to_string(),
            WRAPPER_TEXT.to_string(),
            "boxwrap".to_string(),
            h_text,
            k_text,
            e_text,
            cmd2,
        ];
        if use_linux_limits && !box_cfg.cgroup_slice.is_empty() {
            let prefix = cgroup_shell_prefix(&box_cfg.cgroup_slice, cpus, cpu_quota);
            let inner = base_argv
                .iter()
                .map(|tok| shlex_quote(tok))
                .collect::<Vec<_>>()
                .join(" ");
            return Ok(vec![
                "bash".to_string(),
                "-c".to_string(),
                format!("{prefix}{inner}"),
            ]);
        }
        if use_linux_limits {
            if let Some(c) = cpus.filter(|s| !s.is_empty()) {
                let mut out = vec!["taskset".to_string(), "-c".to_string(), c.to_string()];
                out.extend(base_argv);
                return Ok(out);
            }
        }
        return Ok(base_argv);
    }

    if box_cfg.transport == "ssh" {
        let inner = format!(
            "bash -c {} boxwrap {h_text} {k_text} {e_text} {}",
            shlex_quote(WRAPPER_TEXT),
            shlex_quote(&cmd2)
        );
        let remote = if use_linux_limits && !box_cfg.cgroup_slice.is_empty() {
            format!(
                "{}{inner}",
                cgroup_shell_prefix(&box_cfg.cgroup_slice, cpus, cpu_quota)
            )
        } else if use_linux_limits {
            if let Some(c) = cpus.filter(|s| !s.is_empty()) {
                format!("taskset -c {} {inner}", shlex_quote(c))
            } else {
                inner
            }
        } else {
            inner
        };
        return Ok(vec![
            "ssh".to_string(),
            "-o".to_string(),
            "BatchMode=yes".to_string(),
            "-o".to_string(),
            "ServerAliveInterval=30".to_string(),
            "-o".to_string(),
            "ServerAliveCountMax=6".to_string(),
            box_cfg.ssh.clone(),
            remote,
        ]);
    }

    Err(format!("unknown transport: '{}'", box_cfg.transport))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shlex_quote() {
        assert_eq!(shlex_quote(""), "''");
        assert_eq!(shlex_quote("hello"), "hello");
        assert_eq!(shlex_quote("a b"), "'a b'");
        assert_eq!(shlex_quote("a'b"), "'a'\"'\"'b'");
    }

    #[test]
    fn test_cpu_list_and_resources() {
        let mut box_cfg = BoxConfig::default_for("workstation");
        box_cfg.slots = 4;
        box_cfg.mode = "shared".to_string();
        box_cfg.cgroup_slice = "box-local.slice".to_string();
        box_cfg.slot_cpus = vec![
            "0-3,24-27".to_string(),
            "4-7,28-31".to_string(),
            "8-11,32-35".to_string(),
            "12-15,36-39".to_string(),
        ];
        box_cfg.slot_cpu_quota = "800%".to_string();
        box_cfg.light_cpu_quota = "800%".to_string();

        let (cpus_s, quota_s, threads_s) = slot_resources(&box_cfg, Some(&[2]), false);
        assert_eq!(cpus_s.as_deref(), Some("4-7,28-31"));
        assert_eq!(quota_s.as_deref(), Some("800%"));
        assert_eq!(threads_s, Some(8));

        let (cpus_x, quota_x, threads_x) = slot_resources(&box_cfg, Some(&[1, 2, 3, 4]), false);
        assert_eq!(cpus_x.as_deref(), Some("0-15,24-39"));
        assert_eq!(quota_x.as_deref(), Some("3200%"));
        assert_eq!(threads_x, Some(32));

        let (cpus_l, quota_l, threads_l) = slot_resources(&box_cfg, None, true);
        assert_eq!(cpus_l.as_deref(), Some("0-15,24-39"));
        assert_eq!(quota_l.as_deref(), Some("800%"));
        assert_eq!(threads_l, Some(8));

        let env = job_env(
            "workstation",
            "q1",
            60,
            660,
            Some("2"),
            cpus_s.as_deref(),
            threads_s,
        );
        let argv = remote_command(
            &box_cfg,
            "pwd",
            &env,
            660.0,
            60.0,
            30.0,
            Some("/home/alice/work dir"),
            cpus_s.as_deref(),
            quota_s.as_deref(),
        )
        .unwrap();
        assert_eq!(argv[0], "ssh");
        let remote_cmd = argv.last().unwrap();
        assert!(remote_cmd.contains("--slice=box-local.slice"));
        assert!(remote_cmd.contains("CPUQuota=800%"));
        assert!(remote_cmd.contains("taskset -c 4-7,28-31"));
        assert!(remote_cmd.contains("cd --"));
        assert!(remote_cmd.contains("/home/alice/work dir"));
        assert!(remote_cmd.contains("BOX_THREADS=8"));
    }

    #[test]
    fn test_darwin_slot_resources_and_no_linux_wrappers() {
        let mut box_cfg = BoxConfig::default_for("macos-host");
        box_cfg.os = "darwin".to_string();
        box_cfg.transport = "local".to_string();
        box_cfg.slots = 2;
        box_cfg.threads = Some(10);
        box_cfg.preserve_cwd = true;
        // Even if Linux-only fields are populated, darwin must ignore them.
        box_cfg.cgroup_slice = "box-local.slice".to_string();
        box_cfg.slot_cpus = vec!["0-3".to_string(), "4-7".to_string()];
        box_cfg.slot_cpu_quota = "400%".to_string();

        let (cpus_s, quota_s, threads_s) = slot_resources(&box_cfg, Some(&[1]), false);
        assert_eq!(cpus_s, None);
        assert_eq!(quota_s, None);
        assert_eq!(threads_s, Some(5));

        let (cpus_x, quota_x, threads_x) = slot_resources(&box_cfg, Some(&[1, 2]), false);
        assert_eq!(cpus_x, None);
        assert_eq!(quota_x, None);
        assert_eq!(threads_x, Some(10));

        let (cpus_l, quota_l, threads_l) = slot_resources(&box_cfg, None, true);
        assert_eq!(cpus_l, None);
        assert_eq!(quota_l, None);
        assert_eq!(threads_l, Some(5));

        let env = job_env(
            "macos-host",
            "q1",
            60,
            660,
            Some("1"),
            cpus_s.as_deref(),
            threads_s,
        );
        let argv = remote_command(
            &box_cfg,
            "pwd",
            &env,
            660.0,
            60.0,
            30.0,
            Some("/Users/alice/work dir"),
            Some("0-3"),
            Some("400%"),
        )
        .unwrap();
        assert_eq!(argv[0], "bash");
        let joined = argv.join(" ");
        assert!(!joined.contains("systemd-run"));
        assert!(!joined.contains("taskset"));
        assert!(joined.contains("BOX_SLOTS=1"));
        assert!(joined.contains("BOX_THREADS=5"));
        assert!(joined.contains("/Users/alice/work dir"));

        box_cfg.transport = "ssh".to_string();
        let ssh_argv = remote_command(
            &box_cfg,
            "pwd",
            &env,
            660.0,
            60.0,
            30.0,
            None,
            Some("0-3"),
            Some("400%"),
        )
        .unwrap();
        assert_eq!(ssh_argv[0], "ssh");
        let remote_cmd = ssh_argv.last().unwrap();
        assert!(!remote_cmd.contains("systemd-run"));
        assert!(!remote_cmd.contains("taskset"));
    }

    /// Run a job through a stub `systemd-run` and return its output. The stub replaces each
    /// `${...}` with empty text, as systemd does, unless it gets `--expand-environment=no`.
    #[cfg(target_os = "linux")]
    fn run_with_stub(name: &str, help_text: &str, cmd: &str) -> String {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("boxq-stub-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let stub = dir.join("systemd-run");
        let text = format!(
            r#"#!/usr/bin/env bash
if [ "$1" = --help ]; then echo '{help_text}'; exit 0; fi
expand=yes
while [ "$1" != -- ]; do
    if [ "$1" = --expand-environment=no ]; then expand=no; fi
    shift
done
shift
args=("$@")
if [ "$expand" = yes ] && [ -n '{help_text}' ]; then
    last=$((${{#args[@]}} - 1))
    args[last]=$(printf '%s' "${{args[last]}}" | sed 's/[$][{{][^}}]*[}}]//g')
fi
exec "${{args[@]}}"
"#
        );
        std::fs::write(&stub, text).unwrap();
        std::fs::set_permissions(&stub, std::fs::Permissions::from_mode(0o755)).unwrap();

        let mut box_cfg = BoxConfig::default_for("b1");
        box_cfg.transport = "local".to_string();
        box_cfg.cgroup_slice = "box-local.slice".to_string();
        let argv = remote_command(&box_cfg, cmd, &[], 20.0, 1.0, 1.0, None, None, None).unwrap();
        let path = format!("{}:{}", dir.display(), std::env::var("PATH").unwrap());
        let mut child = std::process::Command::new(&argv[0])
            .args(&argv[1..])
            .env("PATH", path)
            .env("HOME", "/home/alice")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        // The wrapper stops the job at the end of its input, so keep the input open.
        let stdin = child.stdin.take();
        let out = child.wait_with_output().unwrap();
        drop(stdin);
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(
            out.status.success(),
            "{}: {}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_job_shell_gets_braced_variables() {
        let cmd = r#"x=1; n=abcdef; echo "[${x}] [${#n}] [${y:-none}] [$x]""#;
        let expected = "[1] [6] [none] [1]\n";
        assert_eq!(
            run_with_stub("new", "--expand-environment=BOOL", cmd),
            expected
        );
        // An older systemd-run does not know the option, so the job must not use it.
        assert_eq!(run_with_stub("old", "", cmd), expected);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_job_path_ends_with_cargo_bin() {
        let out = run_with_stub("path", "--expand-environment=BOOL", r#"echo "$PATH""#);
        assert!(out.trim_end().ends_with(":/home/alice/.cargo/bin"), "{out}");
    }
}
