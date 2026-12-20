//! Native installer and restore subcommand (boxq install).

use std::collections::{HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{symlink, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use chrono::Local;
use serde_json::Value;

use crate::cli::config_cmd;
use crate::config::strip_inline_comment;
use crate::liveness;

const COMMANDS: &[&str] = &[
    "box-run",
    "box-cp",
    "box-status",
    "box-mode",
    "box-queue",
    "box-config",
];
const NEW_ONLY_COMMANDS: &[&str] = &[
    "boxq",
    "box-queue",
    "box-config",
    "box-guard",
    "box-guard-agy",
];

const INSTALL_HELP: &str = "\
Usage:
  boxq install [--dry-run] [--repo DIR] [--home DIR] [--bin PATH]
  boxq install --restore DIR [--dry-run] [--home DIR]

Options:
  --dry-run      Show each check and each planned action, and change nothing.
  --repo DIR     Repository folder for config files (default: current folder).
  --home DIR     Target home folder (default: $HOME).
  --bin PATH     Source boxq binary path (default: current executable).
  --restore DIR  Restore files from backup folder DIR and remove new links.
  -h, --help     Show this help text.";

#[derive(Debug, Default)]
struct InstallArgs {
    dry_run: bool,
    repo_dir: Option<PathBuf>,
    home_dir: Option<PathBuf>,
    bin_path: Option<PathBuf>,
    restore_dir: Option<PathBuf>,
    help: bool,
}

fn parse_install_args(argv: &[String]) -> Result<InstallArgs, String> {
    let mut out = InstallArgs::default();
    let mut i = 0usize;
    while i < argv.len() {
        let arg = argv[i].as_str();
        match arg {
            "-h" | "--help" => {
                out.help = true;
                return Ok(out);
            }
            "--dry-run" => {
                out.dry_run = true;
                i += 1;
            }
            "--repo" => {
                let val = argv
                    .get(i + 1)
                    .ok_or_else(|| "option --repo requires a folder".to_string())?;
                out.repo_dir = Some(PathBuf::from(val));
                i += 2;
            }
            "--home" => {
                let val = argv
                    .get(i + 1)
                    .ok_or_else(|| "option --home requires a folder".to_string())?;
                out.home_dir = Some(PathBuf::from(val));
                i += 2;
            }
            "--bin" => {
                let val = argv
                    .get(i + 1)
                    .ok_or_else(|| "option --bin requires a path".to_string())?;
                out.bin_path = Some(PathBuf::from(val));
                i += 2;
            }
            "--restore" => {
                let val = argv
                    .get(i + 1)
                    .ok_or_else(|| "option --restore requires a backup folder".to_string())?;
                out.restore_dir = Some(PathBuf::from(val));
                i += 2;
            }
            _ if arg.starts_with("--repo=") => {
                out.repo_dir = Some(PathBuf::from(&arg["--repo=".len()..]));
                i += 1;
            }
            _ if arg.starts_with("--home=") => {
                out.home_dir = Some(PathBuf::from(&arg["--home=".len()..]));
                i += 1;
            }
            _ if arg.starts_with("--bin=") => {
                out.bin_path = Some(PathBuf::from(&arg["--bin=".len()..]));
                i += 1;
            }
            _ if arg.starts_with("--restore=") => {
                out.restore_dir = Some(PathBuf::from(&arg["--restore=".len()..]));
                i += 1;
            }
            _ => return Err(format!("unknown argument: {arg}")),
        }
    }
    Ok(out)
}

fn path_exists_or_symlink(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok()
}

fn copy_preserving_symlink(src: &Path, dst: &Path) -> Result<(), String> {
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| format!("cannot create {}: {e}", parent.display()))?;
    }
    if path_exists_or_symlink(dst) {
        fs::remove_file(dst).map_err(|e| format!("cannot remove {}: {e}", dst.display()))?;
    }
    let meta = fs::symlink_metadata(src)
        .map_err(|e| format!("cannot stat {}: {e}", src.display()))?;
    if meta.file_type().is_symlink() {
        let target = fs::read_link(src)
            .map_err(|e| format!("cannot read link {}: {e}", src.display()))?;
        symlink(&target, dst).map_err(|e| format!("cannot symlink {}: {e}", dst.display()))?;
        return Ok(());
    }
    let mode = meta.permissions().mode() & 0o7777;
    fs::copy(src, dst)
        .map_err(|e| format!("cannot copy {} -> {}: {e}", src.display(), dst.display()))?;
    fs::set_permissions(dst, fs::Permissions::from_mode(mode))
        .map_err(|e| format!("cannot chmod {}: {e}", dst.display()))?;
    Ok(())
}

fn write_hook_wrapper(hook_path: &Path, dst_bin: &Path, agy: bool) -> Result<(), String> {
    if let Some(parent) = hook_path.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| format!("cannot create {}: {e}", parent.display()))?;
    }
    if path_exists_or_symlink(hook_path) {
        fs::remove_file(hook_path)
            .map_err(|e| format!("cannot remove {}: {e}", hook_path.display()))?;
    }
    let quoted_bin = crate::remote::shlex_quote(&dst_bin.to_string_lossy());
    let cmd_line = if agy {
        format!("exec {quoted_bin} guard --agy\n")
    } else {
        format!("exec {quoted_bin} guard\n")
    };
    let body = format!("#!/usr/bin/env bash\n{cmd_line}");
    fs::write(hook_path, body)
        .map_err(|e| format!("cannot write {}: {e}", hook_path.display()))?;
    fs::set_permissions(hook_path, fs::Permissions::from_mode(0o755))
        .map_err(|e| format!("cannot chmod {}: {e}", hook_path.display()))?;
    Ok(())
}

fn make_symlink_force(target: &Path, link_path: &Path) -> Result<(), String> {
    if let Some(parent) = link_path.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| format!("cannot create {}: {e}", parent.display()))?;
    }
    if path_exists_or_symlink(link_path) {
        fs::remove_file(link_path)
            .map_err(|e| format!("cannot remove {}: {e}", link_path.display()))?;
    }
    symlink(target, link_path)
        .map_err(|e| format!("cannot symlink {}: {e}", link_path.display()))
}

fn conf_has_key(conf_file: &Path, target_key: &str) -> bool {
    let Ok(raw) = fs::read_to_string(conf_file) else {
        return false;
    };
    for raw_line in raw.lines() {
        let line = raw_line.trim_end_matches('\r');
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let cleaned = strip_inline_comment(line);
        if let Some((lhs, _)) = cleaned.split_once('=') {
            if lhs.trim() == target_key {
                return true;
            }
        }
    }
    false
}

fn run_restore(restore_dir: &Path, home_dir: &Path, dry_run: bool) -> Result<(), String> {
    if !restore_dir.is_dir() {
        return Err(format!(
            "backup folder does not exist: {}",
            restore_dir.display()
        ));
    }
    let restore_abs = fs::canonicalize(restore_dir).unwrap_or_else(|_| restore_dir.to_path_buf());
    let manifest = restore_abs.join("MANIFEST");
    if !manifest.is_file() {
        return Err(format!("MANIFEST does not exist: {}", manifest.display()));
    }
    let raw = fs::read_to_string(&manifest)
        .map_err(|e| format!("cannot read {}: {e}", manifest.display()))?;

    let mut restored_paths: HashSet<PathBuf> = HashSet::new();
    let mut restored_rels: HashSet<String> = HashSet::new();

    for raw_line in raw.lines() {
        let line = raw_line.trim_end_matches('\r');
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((rel_path, orig_path_s)) = line.split_once('\t') else {
            return Err(format!("bad MANIFEST line: {line}"));
        };
        let src = restore_abs.join(rel_path);
        if !path_exists_or_symlink(&src) {
            return Err(format!("backup file is absent: {}", src.display()));
        }
        let orig_path = PathBuf::from(orig_path_s);
        restored_paths.insert(orig_path.clone());
        restored_rels.insert(rel_path.to_string());

        if dry_run {
            println!(
                "would restore {} from {}",
                orig_path.display(),
                src.display()
            );
        } else {
            copy_preserving_symlink(&src, &orig_path)?;
            println!("restored {} from {}", orig_path.display(), src.display());
        }
    }

    let bin_dir = home_dir.join(".local").join("bin");
    for cmd in NEW_ONLY_COMMANDS {
        let link_path = bin_dir.join(cmd);
        let rel_bin = format!(".local/bin/{cmd}");
        if !restored_paths.contains(&link_path) && !restored_rels.contains(&rel_bin) {
            if let Ok(meta) = fs::symlink_metadata(&link_path) {
                if meta.file_type().is_symlink() || *cmd == "boxq" {
                    if dry_run {
                        println!("would remove {}", link_path.display());
                    } else {
                        let _ = fs::remove_file(&link_path);
                        println!("removed {}", link_path.display());
                    }
                }
            }
        }
    }

    Ok(())
}

/// Run the boxq install or --restore command and return its exit code.
pub fn main_install(argv: &[String], env: &HashMap<String, String>) -> i32 {
    match main_install_inner(argv, env) {
        Ok(code) => code,
        Err(msg) => {
            eprintln!("install: {msg}");
            1
        }
    }
}

fn main_install_inner(argv: &[String], env: &HashMap<String, String>) -> Result<i32, String> {
    let args = parse_install_args(argv)?;
    if args.help {
        println!("{INSTALL_HELP}");
        return Ok(0);
    }

    let home_raw = args
        .home_dir
        .or_else(|| {
            env.get("HOME")
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
        })
        .ok_or_else(|| "HOME is not set; give --home DIR".to_string())?;
    if !home_raw.is_dir() {
        return Err(format!(
            "home folder does not exist: {}",
            home_raw.display()
        ));
    }
    let home_dir = fs::canonicalize(&home_raw).unwrap_or(home_raw);

    if let Some(ref rdir) = args.restore_dir {
        run_restore(rdir, &home_dir, args.dry_run)?;
        return Ok(0);
    }

    let repo_raw = match args.repo_dir {
        Some(p) => p,
        None => std::env::current_dir().map_err(|e| format!("cannot get cwd: {e}"))?,
    };
    if !repo_raw.is_dir() {
        return Err(format!(
            "repository folder does not exist: {}",
            repo_raw.display()
        ));
    }
    let repo_dir = fs::canonicalize(&repo_raw).unwrap_or(repo_raw);

    let bin_src = match args.bin_path {
        Some(p) => p,
        None => std::env::current_exe().map_err(|e| format!("cannot locate boxq binary: {e}"))?,
    };
    if !bin_src.is_file() {
        return Err(format!("boxq binary is absent: {}", bin_src.display()));
    }

    let src_qconf = repo_dir.join("config").join("queue.conf");
    if !src_qconf.is_file() {
        return Err(format!(
            "repository queue.conf is absent: {}",
            src_qconf.display()
        ));
    }

    let bin_dir = home_dir.join(".local").join("bin");
    let lib_file = home_dir.join(".local").join("lib").join("box-lock.sh");
    let hook_dir = home_dir.join(".claude").join("hooks");
    let hook_file = hook_dir.join("box-guard.sh");
    let agy_hook_dir = home_dir.join(".gemini").join("config").join("hooks");
    let agy_hook_file = agy_hook_dir.join("box-guard-agy.sh");
    let conf_dir = home_dir.join(".config").join("box-locks");
    let state_dir = home_dir.join(".local").join("state").join("box-locks");
    let backup_base = home_dir.join(".local").join("share").join("box-locks");

    let mut check_failed = false;

    // Check 1: legacy waiter in pending-exclusive with a live pid.
    let mut legacy_waiters: Vec<String> = Vec::new();
    if let Ok(entries) = fs::read_dir(&state_dir) {
        let mut dirs: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        dirs.sort();
        for bdir in dirs {
            let pend_file = bdir.join("pending-exclusive");
            if !pend_file.is_file() {
                continue;
            }
            if let Ok(raw) = fs::read_to_string(&pend_file) {
                let first = raw.lines().next().unwrap_or("").trim();
                if let Ok(pid) = first.parse::<i32>() {
                    if liveness::pid_alive(pid, None, None) {
                        let bname = bdir
                            .file_name()
                            .map(|s| s.to_string_lossy().to_string())
                            .unwrap_or_default();
                        legacy_waiters.push(format!(
                            "{bname} (pid {pid}, {})",
                            pend_file.display()
                        ));
                    }
                }
            }
        }
    }
    if legacy_waiters.is_empty() {
        println!("check 1 (legacy waiters): ok");
    } else {
        println!(
            "check 1 (legacy waiters): FAIL - active pending-exclusive: {}",
            legacy_waiters.join(", ")
        );
        check_failed = true;
    }

    // Check 2: busy slot lock of any box.
    let mut busy_slots: Vec<String> = Vec::new();
    if let Ok(entries) = fs::read_dir(&state_dir) {
        let mut dirs: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        dirs.sort();
        for bdir in dirs {
            if let Ok(children) = fs::read_dir(&bdir) {
                let mut locks: Vec<PathBuf> = children
                    .flatten()
                    .map(|e| e.path())
                    .filter(|p| {
                        p.file_name()
                            .and_then(|s| s.to_str())
                            .is_some_and(|n| n.starts_with("slot") && n.ends_with(".lock"))
                    })
                    .collect();
                locks.sort();
                for lock_file in locks {
                    if liveness::lock_busy(&lock_file) {
                        busy_slots.push(lock_file.display().to_string());
                    }
                }
            }
        }
    }
    if busy_slots.is_empty() {
        println!("check 2 (slot locks): ok");
    } else {
        println!(
            "check 2 (slot locks): FAIL - busy lock: {}",
            busy_slots.join(", ")
        );
        check_failed = true;
    }

    // Check 3: request in state "waiting" or "running" in queue.json.
    let queue_json = state_dir.join("queue.json");
    if queue_json.is_file() {
        match fs::read_to_string(&queue_json)
            .map_err(|e| format!("cannot read {}: {e}", queue_json.display()))
            .and_then(|raw| {
                serde_json::from_str::<Value>(&raw)
                    .map_err(|e| format!("cannot read {}: {e}", queue_json.display()))
            }) {
            Ok(data) => {
                if let Some(reqs) = data.get("requests").and_then(Value::as_array) {
                    let mut active: Vec<String> = Vec::new();
                    for req in reqs {
                        if let Some(obj) = req.as_object() {
                            if let Some(st) = obj.get("state").and_then(Value::as_str) {
                                if st == "waiting" || st == "running" {
                                    let rid =
                                        obj.get("id").and_then(Value::as_str).unwrap_or("?");
                                    active.push(format!("{rid} ({st})"));
                                }
                            }
                        }
                    }
                    if active.is_empty() {
                        println!("check 3 (queue.json): ok");
                    } else {
                        println!(
                            "check 3 (queue.json): FAIL - active requests in {}: {}",
                            queue_json.display(),
                            active.join(", ")
                        );
                        check_failed = true;
                    }
                } else {
                    println!(
                        "check 3 (queue.json): FAIL - bad requests field in {}",
                        queue_json.display()
                    );
                    check_failed = true;
                }
            }
            Err(err) => {
                println!("check 3 (queue.json): FAIL - {err}");
                check_failed = true;
            }
        }
    } else {
        println!("check 3 (queue.json): ok (no queue.json)");
    }

    // Check 4: box-config check --no-ssh.
    let mut check_env = env.clone();
    check_env.insert("BOX_HOME".to_string(), home_dir.display().to_string());
    check_env.insert("BOX_CONF_DIR".to_string(), conf_dir.display().to_string());
    check_env.insert("BOX_STATE_DIR".to_string(), state_dir.display().to_string());
    let check4_rc = config_cmd::main_config(
        &["check".to_string(), "--no-ssh".to_string()],
        &check_env,
    );
    if check4_rc == 0 {
        println!("check 4 (box-config check --no-ssh): ok");
    } else {
        println!("check 4 (box-config check --no-ssh): FAIL (exit {check4_rc})");
        check_failed = true;
    }

    if check_failed && !args.dry_run {
        return Err("refused because one or more checks failed".to_string());
    }
    if check_failed && args.dry_run {
        println!("install: dry-run continues after failed checks");
    }

    // Select a unique backup folder path.
    let stamp = Local::now().format("%Y%m%d-%H%M%S").to_string();
    let mut backup_dir = backup_base.join(format!("backup-{stamp}"));
    if backup_dir.exists() {
        let mut suffix = 1u32;
        while backup_base.join(format!("backup-{stamp}-{suffix}")).exists() {
            suffix += 1;
        }
        backup_dir = backup_base.join(format!("backup-{stamp}-{suffix}"));
    }

    // Collect current files for the backup.
    let mut backup_rels: Vec<String> = Vec::new();
    for cmd in COMMANDS {
        let rel = format!(".local/bin/{cmd}");
        if path_exists_or_symlink(&home_dir.join(&rel)) {
            backup_rels.push(rel);
        }
    }
    if path_exists_or_symlink(&bin_dir.join("boxq")) {
        backup_rels.push(".local/bin/boxq".to_string());
    }
    if path_exists_or_symlink(&lib_file) {
        backup_rels.push(".local/lib/box-lock.sh".to_string());
    }
    if path_exists_or_symlink(&hook_file) {
        backup_rels.push(".claude/hooks/box-guard.sh".to_string());
    }
    if path_exists_or_symlink(&agy_hook_file) {
        backup_rels.push(".gemini/config/hooks/box-guard-agy.sh".to_string());
    }
    if let Ok(entries) = fs::read_dir(&conf_dir) {
        let mut confs: Vec<String> = entries
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().to_string();
                if name.ends_with(".conf") {
                    Some(name)
                } else {
                    None
                }
            })
            .collect();
        confs.sort();
        for base in confs {
            backup_rels.push(format!(".config/box-locks/{base}"));
        }
    }

    let manifest_path = backup_dir.join("MANIFEST");
    if args.dry_run {
        println!("would create backup folder: {}", backup_dir.display());
        for rel in &backup_rels {
            println!(
                "would back up {} -> {}",
                home_dir.join(rel).display(),
                backup_dir.join(rel).display()
            );
        }
        println!("would write manifest: {}", manifest_path.display());
    } else {
        fs::create_dir_all(&backup_dir)
            .map_err(|e| format!("cannot create {}: {e}", backup_dir.display()))?;
        println!("backup folder: {}", backup_dir.display());
        let mut manifest_buf =
            String::from("# Backup manifest: <backup_relpath>\t<original_path>\n");
        for rel in &backup_rels {
            let src = home_dir.join(rel);
            let dst = backup_dir.join(rel);
            copy_preserving_symlink(&src, &dst)?;
            manifest_buf.push_str(&format!("{rel}\t{}\n", src.display()));
            println!("backed up {} -> {}", src.display(), dst.display());
        }
        fs::write(&manifest_path, manifest_buf)
            .map_err(|e| format!("cannot write {}: {e}", manifest_path.display()))?;
        println!("wrote manifest: {}", manifest_path.display());
    }

    // Install native boxq binary and symlinks.
    let dst_bin = bin_dir.join("boxq");
    if args.dry_run {
        println!(
            "would install binary {} -> {}",
            bin_src.display(),
            dst_bin.display()
        );
    } else {
        fs::create_dir_all(&bin_dir)
            .map_err(|e| format!("cannot create {}: {e}", bin_dir.display()))?;
        let tmp_bin = bin_dir.join(format!(".boxq.{}.tmp", std::process::id()));
        fs::copy(&bin_src, &tmp_bin)
            .map_err(|e| format!("cannot copy {}: {e}", bin_src.display()))?;
        fs::set_permissions(&tmp_bin, fs::Permissions::from_mode(0o755))
            .map_err(|e| format!("cannot chmod {}: {e}", tmp_bin.display()))?;
        fs::rename(&tmp_bin, &dst_bin)
            .map_err(|e| format!("cannot install {}: {e}", dst_bin.display()))?;
        println!(
            "installed binary {} -> {}",
            bin_src.display(),
            dst_bin.display()
        );
    }

    for cmd in COMMANDS
        .iter()
        .copied()
        .chain(["box-guard", "box-guard-agy"])
    {
        let link_path = bin_dir.join(cmd);
        if args.dry_run {
            println!("would link {} -> {}", link_path.display(), dst_bin.display());
        } else {
            make_symlink_force(&dst_bin, &link_path)?;
            println!("linked {} -> {}", link_path.display(), dst_bin.display());
        }
    }

    if args.dry_run {
        println!(
            "would write hook wrapper {} -> {} guard",
            hook_file.display(),
            dst_bin.display()
        );
    } else {
        write_hook_wrapper(&hook_file, &dst_bin, false)?;
        println!(
            "wrote hook wrapper {} -> {} guard",
            hook_file.display(),
            dst_bin.display()
        );
    }

    if agy_hook_dir.is_dir() || path_exists_or_symlink(&agy_hook_file) {
        if args.dry_run {
            println!(
                "would write hook wrapper {} -> {} guard --agy",
                agy_hook_file.display(),
                dst_bin.display()
            );
        } else {
            write_hook_wrapper(&agy_hook_file, &dst_bin, true)?;
            println!(
                "wrote hook wrapper {} -> {} guard --agy",
                agy_hook_file.display(),
                dst_bin.display()
            );
        }
    }

    // Remove legacy library after backup copy.
    if path_exists_or_symlink(&lib_file) {
        if args.dry_run {
            println!("would remove {} (moved to backup)", lib_file.display());
        } else {
            fs::remove_file(&lib_file)
                .map_err(|e| format!("cannot remove {}: {e}", lib_file.display()))?;
            println!("removed {} (moved to backup)", lib_file.display());
        }
    }

    // Add absent config keys from config/install-keys/<box>.keys to <box>.conf.
    let keys_dir = repo_dir.join("config").join("install-keys");
    if let Ok(entries) = fs::read_dir(&keys_dir) {
        let mut key_files: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.is_file()
                    && p.file_name()
                        .and_then(|s| s.to_str())
                        .is_some_and(|n| n.ends_with(".keys"))
            })
            .collect();
        key_files.sort();

        for kf in key_files {
            let box_name = kf
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or_default();
            let conf_file = conf_dir.join(format!("{box_name}.conf"));
            if !conf_file.is_file() {
                continue;
            }
            let Ok(raw_keys) = fs::read_to_string(&kf) else {
                continue;
            };
            let mut to_add: Vec<String> = Vec::new();
            for raw_line in raw_keys.lines() {
                let line = raw_line.trim_end_matches('\r');
                let trimmed = line.trim();
                if trimmed.is_empty() || trimmed.starts_with('#') {
                    continue;
                }
                let Some((k_raw, v_raw)) = line.split_once('=') else {
                    continue;
                };
                let key = k_raw.trim();
                let val = v_raw.trim();
                if key.is_empty() || matches!(key, "mode" | "slots" | "ssh") {
                    continue;
                }
                if conf_has_key(&conf_file, key) {
                    continue;
                }
                to_add.push(format!("{key}={val}"));
            }

            if !to_add.is_empty() {
                if args.dry_run {
                    for entry in &to_add {
                        println!("would add key to {}: {entry}", conf_file.display());
                    }
                } else {
                    let meta = fs::metadata(&conf_file)
                        .map_err(|e| format!("cannot stat {}: {e}", conf_file.display()))?;
                    let mode = meta.permissions().mode() & 0o7777;
                    let mut existing = fs::read_to_string(&conf_file)
                        .map_err(|e| format!("cannot read {}: {e}", conf_file.display()))?;
                    if !existing.is_empty() && !existing.ends_with('\n') {
                        existing.push('\n');
                    }
                    for entry in &to_add {
                        existing.push_str(entry);
                        existing.push('\n');
                        println!("added key to {}: {entry}", conf_file.display());
                    }
                    let tmp_conf = conf_dir.join(format!(
                        ".{box_name}.conf.{}.tmp",
                        std::process::id()
                    ));
                    let mut f = OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .mode(mode)
                        .open(&tmp_conf)
                        .map_err(|e| format!("cannot create {}: {e}", tmp_conf.display()))?;
                    f.write_all(existing.as_bytes())
                        .map_err(|e| format!("cannot write {}: {e}", tmp_conf.display()))?;
                    f.sync_all()
                        .map_err(|e| format!("cannot sync {}: {e}", tmp_conf.display()))?;
                    drop(f);
                    fs::set_permissions(&tmp_conf, fs::Permissions::from_mode(mode))
                        .map_err(|e| format!("cannot chmod {}: {e}", tmp_conf.display()))?;
                    fs::rename(&tmp_conf, &conf_file)
                        .map_err(|e| format!("cannot rename to {}: {e}", conf_file.display()))?;
                }
            }
        }
    }

    // Copy queue.conf when target does not exist.
    let dst_qconf = conf_dir.join("queue.conf");
    if !path_exists_or_symlink(&dst_qconf) {
        if args.dry_run {
            println!(
                "would copy {} -> {}",
                src_qconf.display(),
                dst_qconf.display()
            );
        } else {
            fs::create_dir_all(&conf_dir)
                .map_err(|e| format!("cannot create {}: {e}", conf_dir.display()))?;
            fs::copy(&src_qconf, &dst_qconf)
                .map_err(|e| format!("cannot copy queue.conf: {e}"))?;
            println!("copied {} -> {}", src_qconf.display(), dst_qconf.display());
        }
    } else if args.dry_run {
        println!("would keep current {}", dst_qconf.display());
    } else {
        println!("kept current {}", dst_qconf.display());
    }

    if check_failed {
        return Err("dry-run found failed checks; a real run would refuse".to_string());
    }
    Ok(0)
}
