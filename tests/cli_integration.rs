//! End-to-end integration tests for the multicall boxq binary (Linux and macOS).

use std::fs;
use std::io::Write;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;

static SEQ: AtomicU64 = AtomicU64::new(0);

fn bin_path() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_boxq"))
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

struct TestDir {
    path: PathBuf,
}

impl TestDir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "boxq-int-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Self { path: p }
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn run_bin(
    exe: &Path,
    args: &[&str],
    envs: &[(&str, &str)],
    stdin_data: Option<&str>,
) -> Output {
    let mut cmd = Command::new(exe);
    cmd.args(args);
    cmd.env_remove("BOX_AGENT")
        .env_remove("BOX_PROJECT")
        .env_remove("BOX_CONF_DIR")
        .env_remove("BOX_STATE_DIR")
        .env_remove("BOX_HOME")
        .env_remove("BOX_CLOCK_SCALE")
        .env_remove("BOX_CLOCK_EPOCH")
        .env_remove("BOX_PASS_S")
        .env_remove("BOX_LEAD_ADMIN")
        .env_remove("CLAUDE_CODE_SESSION_ID")
        .env_remove("AGY_CONVERSATION_ID");
    for &(k, v) in envs {
        cmd.env(k, v);
    }
    if stdin_data.is_some() {
        cmd.stdin(Stdio::piped());
    } else {
        cmd.stdin(Stdio::null());
    }
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());

    let mut child = cmd.spawn().expect("spawn boxq");
    if let Some(data) = stdin_data {
        if let Some(mut stdin) = child.stdin.take() {
            let _ = stdin.write_all(data.as_bytes());
        }
    }
    child.wait_with_output().expect("wait boxq")
}

#[test]
fn test_multicall_symlinks_help_and_dispatch() {
    let tmp = TestDir::new("multicall");
    let links = tmp.path.join("links");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&links).unwrap();
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();

    fs::write(
        conf.join("local1.conf"),
        "ssh=local1\nhosts=local1\nclass=local\nslots=2\nmode=shared\ntransport=local\n",
    )
    .unwrap();

    let bin = bin_path();
    for name in [
        "box-run",
        "box-cp",
        "box-status",
        "box-mode",
        "box-queue",
        "box-config",
        "box-guard.sh",
        "box-guard-agy.sh",
    ] {
        symlink(&bin, links.join(name)).unwrap();
    }

    for (name, needle) in [
        ("box-run", "usage: box-run"),
        ("box-cp", "usage: box-cp"),
        ("box-status", "usage: box-status"),
        ("box-mode", "usage: box-mode"),
        ("box-queue", "box-queue [TARGET] [--json]"),
        ("box-config", "box-config check [--no-ssh]"),
    ] {
        for flag in ["--help", "-h"] {
            let out = run_bin(&links.join(name), &[flag], &[], None);
            assert_eq!(out.status.code(), Some(0), "{name} {flag}");
            assert!(String::from_utf8_lossy(&out.stdout).contains(needle));
            assert!(out.stderr.is_empty());
        }
    }

    let cdir = conf.to_string_lossy().to_string();
    let sdir = state.to_string_lossy().to_string();
    let envs = [("BOX_CONF_DIR", cdir.as_str()), ("BOX_STATE_DIR", sdir.as_str())];

    let status_out = run_bin(&links.join("box-status"), &[], &envs, None);
    assert_eq!(status_out.status.code(), Some(0));
    let st_text = String::from_utf8_lossy(&status_out.stdout);
    assert!(st_text.contains("local1: mode=shared slots=2 class=local"));

    // --help after -- goes to the command, not box-run help.
    let run_out = run_bin(
        &links.join("box-run"),
        &["local1", "--est", "1m", "--", "printf", "%s", "--help"],
        &envs,
        None,
    );
    assert_eq!(run_out.status.code(), Some(0));
    let run_stdout = String::from_utf8_lossy(&run_out.stdout);
    assert!(run_stdout.lines().any(|l| l == "--help"));
    assert!(!run_stdout.contains("usage: box-run"));

    // Guard symlinks dispatch to Claude Code mode (exit 2) and Agy JSON mode (exit 0 + deny).
    let claude_payload = r#"{"tool_input":{"command":"ssh local1 ls"}}"#;
    let g_out = run_bin(&links.join("box-guard.sh"), &[], &envs, Some(claude_payload));
    assert_eq!(g_out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&g_out.stderr).contains("Blocked by box-guard"));

    let agy_payload = r#"{"toolCall":{"args":{"CommandLine":"ssh local1 ls"}}}"#;
    let ga_out = run_bin(
        &links.join("box-guard-agy.sh"),
        &[],
        &envs,
        Some(agy_payload),
    );
    assert_eq!(ga_out.status.code(), Some(0));
    let ga_json: Value = serde_json::from_slice(&ga_out.stdout).unwrap();
    assert_eq!(ga_json["decision"], "deny");

    let agy_ok = r#"{"toolCall":{"args":{"CommandLine":"box-status"}}}"#;
    let ga_allow = run_bin(&links.join("box-guard-agy.sh"), &[], &envs, Some(agy_ok));
    assert_eq!(ga_allow.status.code(), Some(0));
    assert_eq!(String::from_utf8_lossy(&ga_allow.stdout).trim(), "{}");
}

#[test]
fn test_boxq_install_dry_run_install_and_restore() {
    let tmp = TestDir::new("install");
    let home = tmp.path.join("home");
    let fake_repo = tmp.path.join("repo");
    let bin_dir = home.join(".local/bin");
    let lib_dir = home.join(".local/lib");
    let hook_dir = home.join(".claude/hooks");
    let agy_hook_dir = home.join(".gemini/config/hooks");
    let conf_dir = home.join(".config/box-locks");
    let state_dir = home.join(".local/state/box-locks");

    for d in [
        &bin_dir,
        &lib_dir,
        &hook_dir,
        &agy_hook_dir,
        &conf_dir,
        &state_dir.join("worker-01"),
        &state_dir.join("macos-01"),
        &fake_repo.join("config/install-keys"),
    ] {
        fs::create_dir_all(d).unwrap();
    }

    fs::copy(
        repo_root().join("config/queue.conf"),
        fake_repo.join("config/queue.conf"),
    )
    .unwrap();
    fs::write(
        fake_repo.join("config/install-keys/worker-01.keys"),
        "hosts=worker-01 worker 192.0.2.11\nclass=worker\ntags=gpu\n",
    )
    .unwrap();
    fs::write(
        fake_repo.join("config/install-keys/macos-01.keys"),
        "hosts=macos-01 macos-box 192.0.2.20\nclass=macos\nos=darwin\ncopy_tool=rsync\n",
    )
    .unwrap();

    for cmd in ["box-run", "box-cp", "box-status", "box-mode"] {
        fs::write(bin_dir.join(cmd), format!("#!/bin/sh\necho legacy-{cmd}\n")).unwrap();
    }
    fs::write(lib_dir.join("box-lock.sh"), "# legacy lib\n").unwrap();
    fs::write(hook_dir.join("box-guard.sh"), "#!/bin/sh\nexit 0\n").unwrap();
    fs::write(agy_hook_dir.join("box-guard-agy.sh"), "#!/bin/sh\necho {}\n").unwrap();
    fs::write(
        conf_dir.join("worker-01.conf"),
        "ssh=worker-01\nslots=2\nmode=off\n",
    )
    .unwrap();
    fs::write(
        conf_dir.join("macos-01.conf"),
        "ssh=192.0.2.20\nslots=2\nmode=shared\n",
    )
    .unwrap();

    let bin = bin_path();
    let home_s = home.to_string_lossy().to_string();
    let repo_s = fake_repo.to_string_lossy().to_string();
    let bin_s = bin.to_string_lossy().to_string();

    // 1. Dry-run must leave home untouched and return 0.
    let dry = run_bin(
        &bin,
        &[
            "install",
            "--dry-run",
            "--repo",
            &repo_s,
            "--home",
            &home_s,
            "--bin",
            &bin_s,
        ],
        &[("HOME", &home_s)],
        None,
    );
    assert_eq!(
        dry.status.code(),
        Some(0),
        "stdout={}\nstderr={}",
        String::from_utf8_lossy(&dry.stdout),
        String::from_utf8_lossy(&dry.stderr)
    );
    assert!(!bin_dir.join("boxq").exists());
    assert!(lib_dir.join("box-lock.sh").exists());
    assert!(!conf_dir.join("queue.conf").exists());

    // 2. Real install succeeds, installs binary + symlinks, removes legacy lib, updates configs.
    let inst = run_bin(
        &bin,
        &[
            "install",
            "--repo",
            &repo_s,
            "--home",
            &home_s,
            "--bin",
            &bin_s,
        ],
        &[("HOME", &home_s)],
        None,
    );
    assert_eq!(
        inst.status.code(),
        Some(0),
        "stdout={}\nstderr={}",
        String::from_utf8_lossy(&inst.stdout),
        String::from_utf8_lossy(&inst.stderr)
    );
    assert!(bin_dir.join("boxq").is_file());
    assert!(!lib_dir.join("box-lock.sh").exists());
    assert!(conf_dir.join("queue.conf").is_file());
    for link in [
        "box-run",
        "box-cp",
        "box-status",
        "box-mode",
        "box-queue",
        "box-config",
        "box-guard",
        "box-guard-agy",
    ] {
        assert!(fs::symlink_metadata(bin_dir.join(link))
            .unwrap()
            .file_type()
            .is_symlink());
    }
    assert!(hook_dir.join("box-guard.sh").is_file());
    assert!(agy_hook_dir.join("box-guard-agy.sh").is_file());

    // Installed hooks must work when invoked via `bash <hook>` (as Claude and Agy do).
    let bash_claude = run_bin(
        Path::new("bash"),
        &[hook_dir.join("box-guard.sh").to_str().unwrap()],
        &[("HOME", &home_s)],
        Some(r#"{"tool_input":{"command":"ssh worker-01 ls"}}"#),
    );
    assert_eq!(bash_claude.status.code(), Some(2));

    let bash_agy = run_bin(
        Path::new("bash"),
        &[agy_hook_dir.join("box-guard-agy.sh").to_str().unwrap()],
        &[("HOME", &home_s)],
        Some(r#"{"toolCall":{"args":{"CommandLine":"ssh worker-01 ls"}}}"#),
    );
    assert_eq!(bash_agy.status.code(), Some(0));
    let bash_agy_json: Value = serde_json::from_slice(&bash_agy.stdout).unwrap();
    assert_eq!(bash_agy_json["decision"], "deny");

    // Installed symlinks must run box-status cleanly.
    let check_run = run_bin(&bin_dir.join("box-status"), &[], &[("HOME", &home_s)], None);
    assert_eq!(check_run.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&check_run.stdout).contains("worker-01: mode=off"));

    // Protected keys in worker-01.conf stayed untouched while missing keys were added.
    let worker_conf = fs::read_to_string(conf_dir.join("worker-01.conf")).unwrap();
    assert!(worker_conf.contains("mode=off"));
    assert!(worker_conf.contains("slots=2"));
    assert!(worker_conf.contains("class=worker"));

    // 3. Find backup folder and run --restore.
    let backup_base = home.join(".local/share/box-locks");
    let backup_dir = fs::read_dir(&backup_base)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.is_dir())
        .expect("backup dir");
    let backup_s = backup_dir.to_string_lossy().to_string();

    let rest = run_bin(
        &bin,
        &["install", "--restore", &backup_s, "--home", &home_s],
        &[("HOME", &home_s)],
        None,
    );
    assert_eq!(
        rest.status.code(),
        Some(0),
        "stdout={}\nstderr={}",
        String::from_utf8_lossy(&rest.stdout),
        String::from_utf8_lossy(&rest.stderr)
    );
    assert!(lib_dir.join("box-lock.sh").is_file());
    assert!(!bin_dir.join("boxq").exists());
    assert!(!bin_dir.join("box-queue").exists());
    assert!(!bin_dir.join("box-config").exists());
    let restored_run = fs::read_to_string(bin_dir.join("box-run")).unwrap();
    assert!(restored_run.contains("legacy-box-run"));
}

#[test]
fn test_boxq_install_refuses_busy_slot_and_active_queue() {
    let tmp = TestDir::new("install-refuse");
    let home = tmp.path.join("home");
    let conf_dir = home.join(".config/box-locks");
    let state_dir = home.join(".local/state/box-locks");
    fs::create_dir_all(&conf_dir).unwrap();
    fs::create_dir_all(state_dir.join("b1")).unwrap();
    fs::write(
        conf_dir.join("b1.conf"),
        "ssh=b1\nhosts=b1\nslots=2\nmode=shared\n",
    )
    .unwrap();

    // Hold a slot lock and write an active waiting request in queue.json.
    let _slot_lock = boxq::liveness::take_lock(&state_dir.join("b1/slot1.lock")).unwrap();
    fs::write(
        state_dir.join("queue.json"),
        r#"{"version":1,"next_seq":2,"reset_epoch":0,"requests":[{"id":"q1","state":"waiting"}],"tombstones":[]}"#,
    )
    .unwrap();

    let bin = bin_path();
    let repo = repo_root();
    let home_s = home.to_string_lossy().to_string();
    let repo_s = repo.to_string_lossy().to_string();
    let bin_s = bin.to_string_lossy().to_string();

    let out = run_bin(
        &bin,
        &[
            "install",
            "--repo",
            &repo_s,
            "--home",
            &home_s,
            "--bin",
            &bin_s,
        ],
        &[("HOME", &home_s)],
        None,
    );
    assert_eq!(out.status.code(), Some(1));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("check 2 (slot locks): FAIL"));
    assert!(stdout.contains("check 3 (queue.json): FAIL"));
}

#[test]
fn test_queue_actions_and_mode_drain_end_to_end() {
    let tmp = TestDir::new("qactions");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();

    fs::write(
        conf.join("b1.conf"),
        "ssh=b1\nhosts=b1\nclass=grp\nslots=2\nmode=shared\ntransport=local\n",
    )
    .unwrap();

    let bin = bin_path();
    let cdir = conf.to_string_lossy().to_string();
    let sdir = state.to_string_lossy().to_string();
    let base_env = [
        ("BOX_CONF_DIR", cdir.as_str()),
        ("BOX_STATE_DIR", sdir.as_str()),
        ("BOX_AGENT", "tester"),
    ];

    // Run one job to populate history.jsonl.
    let r = run_bin(
        &bin,
        &[
            "box-run",
            "b1",
            "--est",
            "1m",
            "--label",
            "smoke",
            "--",
            "echo",
            "hello",
        ],
        &base_env,
        None,
    );
    assert_eq!(r.status.code(), Some(0));

    let hist = run_bin(
        &bin,
        &["box-queue", "--history", "--label", "smoke", "--json"],
        &base_env,
        None,
    );
    assert_eq!(hist.status.code(), Some(0));
    let hist_arr: Value = serde_json::from_slice(&hist.stdout).unwrap();
    assert_eq!(hist_arr.as_array().unwrap().len(), 1);
    assert_eq!(hist_arr[0]["label"], "smoke");

    // What-if returns probable_box b1.
    let wi = run_bin(
        &bin,
        &["box-queue", "--what-if", "@grp", "--est", "5m", "--json"],
        &base_env,
        None,
    );
    assert_eq!(wi.status.code(), Some(0));
    let wi_json: Value = serde_json::from_slice(&wi.stdout).unwrap();
    assert_eq!(wi_json["probable_box"], "b1");
    assert!(wi_json["id"].is_null());

    // Drain mode refuses new queue jobs with exit code 77.
    let drain = run_bin(
        &bin,
        &["box-mode", "b1", "drain", "--note", "bios"],
        &base_env,
        None,
    );
    assert_eq!(drain.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&drain.stdout).contains("drained (idle)"));

    let refused = run_bin(
        &bin,
        &["box-run", "b1", "--est", "1m", "--", "true"],
        &base_env,
        None,
    );
    assert_eq!(refused.status.code(), Some(77));
    assert!(String::from_utf8_lossy(&refused.stderr).contains("draining for maintenance (bios)"));
}

#[test]
fn test_light_rate_limit_and_box_cp_and_push_pull() {
    let tmp = TestDir::new("light-cp");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();

    fs::write(
        conf.join("b1.conf"),
        "ssh=b1\nhosts=b1\nclass=grp\nslots=2\nmode=shared\ntransport=local\nlight_rate=2/10m\n",
    )
    .unwrap();

    let bin = bin_path();
    let cdir = conf.to_string_lossy().to_string();
    let sdir = state.to_string_lossy().to_string();
    let envs = [
        ("BOX_CONF_DIR", cdir.as_str()),
        ("BOX_STATE_DIR", sdir.as_str()),
        ("BOX_AGENT", "agent-x"),
    ];

    // Two light jobs succeed; third hits per-box light_rate=2/10m (exit 75).
    for _ in 0..2 {
        let r = run_bin(&bin, &["box-run", "b1", "--light", "--", "echo", "ok"], &envs, None);
        assert_eq!(r.status.code(), Some(0));
    }
    let r3 = run_bin(&bin, &["box-run", "b1", "--light", "--", "echo", "ok"], &envs, None);
    assert_eq!(r3.status.code(), Some(75));
    assert!(String::from_utf8_lossy(&r3.stderr).contains("light_rate=2/10m"));

    // box-cp rejects wrong host (exit 64).
    let bad_cp = run_bin(
        &bin,
        &["box-cp", "b1", "--", "rsync", "-a", "a", "other:/tmp/b"],
        &envs,
        None,
    );
    assert_eq!(bad_cp.status.code(), Some(64));

    // box-run --push and --pull work on transport=local.
    let src_file = tmp.path.join("in.txt");
    let mid_file = tmp.path.join("mid.txt");
    let out_file = tmp.path.join("out.txt");
    fs::write(&src_file, "payload-123\n").unwrap();

    let push_spec = format!("{}:{}", src_file.display(), mid_file.display());
    let pull_spec = format!("{}:{}", mid_file.display(), out_file.display());
    let pp = run_bin(
        &bin,
        &[
            "box-run",
            "b1",
            "--est",
            "1m",
            "--push",
            &push_spec,
            "--pull",
            &pull_spec,
            "--",
            "true",
        ],
        &envs,
        None,
    );
    assert_eq!(
        pp.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&pp.stderr)
    );
    assert_eq!(fs::read_to_string(&out_file).unwrap(), "payload-123\n");
}

#[test]
fn test_concurrent_shared_and_exclusive_native() {
    let tmp = TestDir::new("conc-native");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();

    fs::write(
        conf.join("b1.conf"),
        "ssh=b1\nhosts=b1\nclass=grp\nslots=2\nmode=shared\ntransport=local\n",
    )
    .unwrap();

    let bin = bin_path();
    let cdir = conf.to_string_lossy().to_string();
    let sdir = state.to_string_lossy().to_string();
    let epoch = format!("{}", boxq::clock::real_now());

    let mut handles = Vec::new();
    for idx in 0..6 {
        let bin_c = bin.clone();
        let cdir_c = cdir.clone();
        let sdir_c = sdir.clone();
        let epoch_c = epoch.clone();
        let is_excl = idx == 2;
        handles.push(std::thread::spawn(move || {
            let agent = format!("ag-{idx}");
            let mut args = vec!["box-run", "b1", "--est", "5m", "--wait", "inf"];
            if is_excl {
                args.push("--exclusive");
            }
            args.extend(["--", "sleep", "0.15"]);
            run_bin(
                &bin_c,
                &args,
                &[
                    ("BOX_CONF_DIR", cdir_c.as_str()),
                    ("BOX_STATE_DIR", sdir_c.as_str()),
                    ("BOX_AGENT", agent.as_str()),
                    ("BOX_CLOCK_SCALE", "60"),
                    ("BOX_CLOCK_EPOCH", epoch_c.as_str()),
                    ("BOX_PASS_S", "0.05"),
                ],
                None,
            )
        }));
    }

    for (idx, h) in handles.into_iter().enumerate() {
        let out = h.join().expect("thread join");
        assert_eq!(
            out.status.code(),
            Some(0),
            "job {idx} failed: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // All 6 jobs finished cleanly and slots are free.
    assert!(!boxq::liveness::slot_busy(&state.join("b1"), 1));
    assert!(!boxq::liveness::slot_busy(&state.join("b1"), 2));
    let hist = boxq::history::History::new(&state).entries();
    assert_eq!(hist.len(), 6);
}

#[test]
fn test_macos_central_host_end_to_end() {
    let tmp = TestDir::new("macos-central");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    let work = tmp.path.join("work sub");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();
    fs::create_dir_all(&work).unwrap();

    fs::write(
        conf.join("macos-host.conf"),
        "transport=local\n\
         hosts=macos-host localhost 127.0.0.1\n\
         class=macos-host\n\
         os=darwin\n\
         mode=shared\n\
         slots=2\n\
         threads=10\n\
         light_max=4\n\
         light_rate=10/10m\n\
         preserve_cwd=true\n",
    )
    .unwrap();
    fs::write(
        conf.join("worker-01.conf"),
        "ssh=worker-01\nhosts=worker-01\nclass=worker\nos=linux\nslots=2\nmode=shared\n",
    )
    .unwrap();
    fs::write(
        conf.join("queue.conf"),
        "local_guard=enforce\nlocal_box=macos-host\n",
    )
    .unwrap();

    let bin = bin_path();
    let cdir = conf.to_string_lossy().to_string();
    let sdir = state.to_string_lossy().to_string();
    let work_s = work.to_string_lossy().to_string();
    let work_canon = fs::canonicalize(&work).unwrap().to_string_lossy().to_string();
    let envs = [
        ("BOX_CONF_DIR", cdir.as_str()),
        ("BOX_STATE_DIR", sdir.as_str()),
        ("BOX_AGENT", "mac-tester"),
    ];

    // box-config check --no-ssh passes for a local macOS central host without ssh=.
    let cfg_ok = run_bin(&bin, &["box-config", "check", "--no-ssh"], &envs, None);
    assert_eq!(
        cfg_ok.status.code(),
        Some(0),
        "stdout={}\nstderr={}",
        String::from_utf8_lossy(&cfg_ok.stdout),
        String::from_utf8_lossy(&cfg_ok.stderr)
    );

    // Shared job gets slot 1, 5 threads (10 / 2), and preserves requested cwd.
    let shared = run_bin(
        &bin,
        &[
            "box-run",
            "macos-host",
            "--est",
            "1m",
            "-C",
            &work_s,
            "-q",
            "--",
            "printf '%s|%s|%s\\n' \"$BOX_SLOTS\" \"$BOX_THREADS\" \"$(pwd -P)\"",
        ],
        &envs,
        None,
    );
    assert_eq!(
        shared.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&shared.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&shared.stdout).trim(),
        format!("1|5|{work_canon}")
    );

    // Exclusive job gets slots 1,2 and all 10 threads.
    let excl = run_bin(
        &bin,
        &[
            "box-run",
            "macos-host",
            "--exclusive",
            "--est",
            "1m",
            "-q",
            "--",
            "printf '%s|%s\\n' \"$BOX_SLOTS\" \"$BOX_THREADS\"",
        ],
        &envs,
        None,
    );
    assert_eq!(
        excl.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&excl.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&excl.stdout).trim(), "1,2|10");

    // Light job gets BOX_SLOTS=light and 5 threads.
    let light_out = run_bin(
        &bin,
        &[
            "box-run",
            "macos-host",
            "--light",
            "--",
            "printf '%s|%s\\n' \"$BOX_SLOTS\" \"$BOX_THREADS\"",
        ],
        &envs,
        None,
    );
    assert_eq!(
        light_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&light_out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&light_out.stdout).trim(), "light|5");

    // Guard allows caffeinate/gtimeout around box-run and blocks macOS wrapper bypasses.
    for (cmd_str, want_rc) in [
        ("caffeinate -i box-run macos-host --light -- ls", 0),
        ("gtimeout 30 box-run macos-host --light -- ls", 0),
        ("caffeinate -i ls", 2),
        ("arch -arm64 ssh worker-01 ls", 2),
        ("taskpolicy -b ssh worker-01 ls", 2),
        ("gtimeout 10 ssh worker-01 ls", 2),
    ] {
        let payload = serde_json::json!({"tool_input": {"command": cmd_str}}).to_string();
        let g = run_bin(&bin, &["guard"], &envs, Some(&payload));
        assert_eq!(g.status.code(), Some(want_rc), "guard case: {cmd_str}");
    }

    // Linux-only cgroup keys on an os=darwin box fail box-config check.
    fs::write(
        conf.join("bad-mac.conf"),
        "transport=local\nos=darwin\nmode=shared\nslots=2\ncgroup_slice=box-local.slice\n",
    )
    .unwrap();
    let cfg_bad = run_bin(&bin, &["box-config", "check", "--no-ssh"], &envs, None);
    assert_eq!(cfg_bad.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&cfg_bad.stdout)
        .contains("bad-mac: cgroup_slice is not supported when os=darwin"));
}

#[test]
fn test_multi_slot_shared_jobs_cli_and_concurrency() {
    let tmp = TestDir::new("multislot");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();

    fs::write(
        conf.join("big.conf"),
        "transport=local\nhosts=big\nclass=pool\nslots=4\nthreads=32\nmode=shared\n",
    )
    .unwrap();
    fs::write(
        conf.join("small.conf"),
        "transport=local\nhosts=small\nclass=pool\nslots=2\nthreads=16\nmode=shared\n",
    )
    .unwrap();
    fs::write(conf.join("queue.conf"), "max_slots_per_agent=3\n").unwrap();

    let bin = bin_path();
    let cdir = conf.to_string_lossy().to_string();
    let sdir = state.to_string_lossy().to_string();
    let envs_a = [
        ("BOX_CONF_DIR", cdir.as_str()),
        ("BOX_STATE_DIR", sdir.as_str()),
        ("BOX_AGENT", "agent-a"),
    ];
    let envs_b = [
        ("BOX_CONF_DIR", cdir.as_str()),
        ("BOX_STATE_DIR", sdir.as_str()),
        ("BOX_AGENT", "agent-b"),
    ];

    // Usage errors for bad --slots combinations and values.
    for args in [
        &["box-run", "big", "--slots", "0", "--est", "1m", "--", "true"][..],
        &["box-run", "big", "--slots", "abc", "--est", "1m", "--", "true"][..],
        &["box-run", "big", "--slots", "2", "--exclusive", "--est", "1m", "--", "true"][..],
        &["box-run", "big", "--slots", "2", "--light", "--", "true"][..],
        &["box-run", "big", "--slots", "5", "--est", "1m", "--", "true"][..],
        &["box-queue", "--slots", "2"][..],
        &["box-queue", "--what-if", "big", "--slots", "2", "--exclusive", "--est", "1m"][..],
    ] {
        let out = run_bin(&bin, args, &envs_a, None);
        assert_eq!(
            out.status.code(),
            Some(64),
            "expected usage error for {args:?}, got stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // Class target with --slots 3 skips small (2 slots) and runs on big (4 slots).
    let class_out = run_bin(
        &bin,
        &[
            "box-run",
            "@pool",
            "--slots",
            "3",
            "--est",
            "1m",
            "-q",
            "--",
            "printf '%s|%s|%s\\n' \"$BOX_NAME\" \"$BOX_SLOTS\" \"$BOX_THREADS\"",
        ],
        &envs_a,
        None,
    );
    assert_eq!(
        class_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&class_out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&class_out.stdout).trim(),
        "big|1,2,3|24"
    );

    // Hold 2 shared slots in a background job on big while testing concurrent jobs, light, and limits.
    let ready_file = tmp.path.join("ready");
    let stop_file = tmp.path.join("stop");
    let hold_cmd = format!(
        "printf '%s|%s\\n' \"$BOX_SLOTS\" \"$BOX_THREADS\"; touch {}; while [ ! -f {} ]; do sleep 0.05; done",
        ready_file.display(),
        stop_file.display()
    );
    let bg = Command::new(&bin)
        .args(["box-run", "big", "--slots", "2", "--est", "5m", "-q", "--", &hold_cmd])
        .env_remove("BOX_AGENT")
        .env_remove("BOX_PROJECT")
        .env_remove("BOX_CONF_DIR")
        .env_remove("BOX_STATE_DIR")
        .env_remove("BOX_HOME")
        .env_remove("CLAUDE_CODE_SESSION_ID")
        .env_remove("AGY_CONVERSATION_ID")
        .env("BOX_CONF_DIR", &cdir)
        .env("BOX_STATE_DIR", &sdir)
        .env("BOX_AGENT", "agent-a")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn background multi-slot job");

    for _ in 0..200 {
        if ready_file.exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    assert!(ready_file.exists(), "background job did not start");

    // box-status shows slots 1-2 busy with shared(2) and slots 3, 4 free.
    let st = run_bin(&bin, &["box-status", "big"], &envs_a, None);
    assert_eq!(st.status.code(), Some(0));
    let st_text = String::from_utf8_lossy(&st.stdout);
    assert!(st_text.contains("slots 1-2:"), "status:\n{st_text}");
    assert!(st_text.contains("shared(2)"), "status:\n{st_text}");
    assert!(st_text.contains("slot 3: free"), "status:\n{st_text}");
    assert!(st_text.contains("slot 4: free"), "status:\n{st_text}");

    // Light jobs still run during a multi-slot shared job.
    let light_out = run_bin(&bin, &["box-run", "big", "--light", "--", "echo ok"], &envs_b, None);
    assert_eq!(
        light_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&light_out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&light_out.stdout).trim(), "ok");

    // Another agent can take the remaining 2 slots at the same time.
    let peer_out = run_bin(
        &bin,
        &[
            "box-run",
            "big",
            "--slots",
            "2",
            "--est",
            "1m",
            "-q",
            "--",
            "printf '%s|%s\\n' \"$BOX_SLOTS\" \"$BOX_THREADS\"",
        ],
        &envs_b,
        None,
    );
    assert_eq!(
        peer_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&peer_out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&peer_out.stdout).trim(),
        "3,4|16"
    );

    // Same agent asking for 2 more slots hits max_slots_per_agent=3 (2 + 2 > 3) -> exit 75.
    let lim_out = run_bin(
        &bin,
        &["box-run", "big", "--slots", "2", "--est", "1m", "--", "true"],
        &envs_a,
        None,
    );
    assert_eq!(lim_out.status.code(), Some(75));
    assert!(
        String::from_utf8_lossy(&lim_out.stderr).contains("agent limit"),
        "stderr={}",
        String::from_utf8_lossy(&lim_out.stderr)
    );

    // box-queue --what-if --slots 2 --json reports slots=2 and probable_box=big for agent-b.
    let wi_out = run_bin(
        &bin,
        &["box-queue", "--what-if", "big", "--slots", "2", "--est", "2m", "--json"],
        &envs_b,
        None,
    );
    assert_eq!(wi_out.status.code(), Some(0));
    let wi_val: Value = serde_json::from_slice(&wi_out.stdout).expect("parse what-if json");
    assert_eq!(wi_val["kind"], "shared");
    assert_eq!(wi_val["slots"], 2);
    assert_eq!(wi_val["probable_box"], "big");

    // Release the background job and verify its output and history record.
    fs::write(&stop_file, b"done").unwrap();
    let bg_out = bg.wait_with_output().expect("wait bg");
    assert_eq!(bg_out.status.code(), Some(0));
    assert_eq!(String::from_utf8_lossy(&bg_out.stdout).trim(), "1,2|16");

    let hist_out = run_bin(&bin, &["box-queue", "--history", "--json"], &envs_a, None);
    assert_eq!(hist_out.status.code(), Some(0));
    let hist_arr: Vec<Value> = serde_json::from_slice(&hist_out.stdout).expect("parse history");
    assert!(hist_arr.iter().any(|item| item["kind"] == "shared" && item["slots"] == 3));
    assert!(hist_arr.iter().any(|item| item["kind"] == "shared" && item["slots"] == 2));
}

#[test]
fn test_need_selection_and_what_if() {
    let tmp = TestDir::new("need-select");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();

    fs::write(
        conf.join("worker-01.conf"),
        "transport=local\n\
         os=linux\n\
         arch=x86_64\n\
         mem_gb=32\n\
         slots=2\n\
         mode=shared\n",
    )
    .unwrap();
    fs::write(
        conf.join("worker-02.conf"),
        "transport=local\n\
         os=linux\n\
         arch=arm64\n\
         mem_gb=32\n\
         slots=2\n\
         mode=shared\n",
    )
    .unwrap();

    let bin = bin_path();
    let cdir = conf.to_string_lossy().to_string();
    let sdir = state.to_string_lossy().to_string();
    let envs = [
        ("BOX_CONF_DIR", cdir.as_str()),
        ("BOX_STATE_DIR", sdir.as_str()),
        ("BOX_AGENT", "agent-a"),
    ];

    // box-run with --need arch=arm64 runs on worker-02.
    let run_ok = run_bin(
        &bin,
        &[
            "box-run",
            "--need",
            "arch=arm64",
            "--est",
            "1m",
            "-q",
            "--",
            "echo $BOX_NAME",
        ],
        &envs,
        None,
    );
    assert_eq!(
        run_ok.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&run_ok.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&run_ok.stdout).trim(), "worker-02");

    // box-run with --need mem=64g fails with code 64 and the refusal text.
    let run_bad = run_bin(
        &bin,
        &["box-run", "--need", "mem=64g", "--est", "1m", "--", "true"],
        &envs,
        None,
    );
    assert_eq!(run_bad.status.code(), Some(64));
    let run_bad_err = String::from_utf8_lossy(&run_bad.stderr);
    assert!(
        run_bad_err.contains("no box satisfies --need mem=64g"),
        "stderr={run_bad_err}"
    );

    // box-queue --what-if with --need arch=x86_64 names worker-01 as the probable box.
    let wi_ok = run_bin(
        &bin,
        &[
            "box-queue",
            "--what-if",
            "--need",
            "arch=x86_64",
            "--est",
            "5m",
        ],
        &envs,
        None,
    );
    assert_eq!(
        wi_ok.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&wi_ok.stderr)
    );
    let wi_ok_out = String::from_utf8_lossy(&wi_ok.stdout);
    assert!(
        wi_ok_out.contains("probable box worker-01"),
        "stdout={wi_ok_out}"
    );

    // box-queue --what-if --json with --need mem=64g fails with code 64 and empty stdout.
    let wi_bad = run_bin(
        &bin,
        &[
            "box-queue",
            "--what-if",
            "--need",
            "mem=64g",
            "--est",
            "5m",
            "--json",
        ],
        &envs,
        None,
    );
    assert_eq!(wi_bad.status.code(), Some(64));
    assert!(
        wi_bad.stdout.is_empty(),
        "stdout={}",
        String::from_utf8_lossy(&wi_bad.stdout)
    );
    let wi_bad_err = String::from_utf8_lossy(&wi_bad.stderr);
    assert!(
        wi_bad_err.contains("no box satisfies --need mem=64g"),
        "stderr={wi_bad_err}"
    );
}

#[test]
fn test_gpu_need_selection_what_if_and_status() {
    let tmp = TestDir::new("gpu-need");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();

    fs::write(
        conf.join("worker-01.conf"),
        "transport=local\n\
         os=linux\n\
         slots=2\n\
         mode=shared\n\
         gpus=nvidia:24g\n",
    )
    .unwrap();
    fs::write(
        conf.join("worker-02.conf"),
        "transport=local\n\
         os=linux\n\
         slots=2\n\
         mode=shared\n\
         gpus=none\n",
    )
    .unwrap();

    let bin = bin_path();
    let cdir = conf.to_string_lossy().to_string();
    let sdir = state.to_string_lossy().to_string();
    let envs = [
        ("BOX_CONF_DIR", cdir.as_str()),
        ("BOX_STATE_DIR", sdir.as_str()),
        ("BOX_AGENT", "agent-a"),
    ];

    // box-run with --need gpu=nvidia runs on worker-01.
    let run_ok = run_bin(
        &bin,
        &[
            "box-run",
            "--need",
            "gpu=nvidia",
            "--est",
            "1m",
            "-q",
            "--",
            "echo $BOX_NAME",
        ],
        &envs,
        None,
    );
    assert_eq!(
        run_ok.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&run_ok.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&run_ok.stdout).trim(), "worker-01");

    // box-run with --need gpu=amd exits 64 with refusal text.
    let run_bad = run_bin(
        &bin,
        &["box-run", "--need", "gpu=amd", "--est", "1m", "--", "true"],
        &envs,
        None,
    );
    assert_eq!(run_bad.status.code(), Some(64));
    let run_bad_err = String::from_utf8_lossy(&run_bad.stderr);
    assert!(
        run_bad_err.contains("no box satisfies --need gpu=amd"),
        "stderr={run_bad_err}"
    );

    // box-queue --what-if --need vram=16g names worker-01.
    let wi_ok = run_bin(
        &bin,
        &[
            "box-queue",
            "--what-if",
            "--need",
            "vram=16g",
            "--est",
            "5m",
        ],
        &envs,
        None,
    );
    assert_eq!(
        wi_ok.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&wi_ok.stderr)
    );
    let wi_ok_out = String::from_utf8_lossy(&wi_ok.stdout);
    assert!(
        wi_ok_out.contains("probable box worker-01"),
        "stdout={wi_ok_out}"
    );

    // box-queue --what-if --need vram=32g exits 64.
    let wi_bad = run_bin(
        &bin,
        &[
            "box-queue",
            "--what-if",
            "--need",
            "vram=32g",
            "--est",
            "5m",
        ],
        &envs,
        None,
    );
    assert_eq!(wi_bad.status.code(), Some(64));

    // box-status text shows gpus=nvidia:24g and gpus=none.
    let st = run_bin(&bin, &["box-status"], &envs, None);
    assert_eq!(st.status.code(), Some(0));
    let st_text = String::from_utf8_lossy(&st.stdout);
    assert!(st_text.contains("gpus=nvidia:24g"), "stdout={st_text}");
    assert!(st_text.contains("gpus=none"), "stdout={st_text}");

    // box-status --json includes both gpus values.
    let st_json_out = run_bin(&bin, &["box-status", "--json"], &envs, None);
    assert_eq!(st_json_out.status.code(), Some(0));
    let st_json: Value = serde_json::from_slice(&st_json_out.stdout).expect("parse status json");
    let boxes = st_json["boxes"].as_array().unwrap();
    assert_eq!(boxes[0]["name"], "worker-01");
    assert_eq!(
        boxes[0]["gpus"],
        serde_json::json!([{"index": 0, "type": "nvidia", "mem_gb": 24}])
    );
    assert_eq!(boxes[1]["name"], "worker-02");
    assert_eq!(boxes[1]["gpus"], serde_json::json!([]));
}

#[test]
fn test_history_records_target_pinned_and_wait_time() {
    let tmp = TestDir::new("history-pin");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();

    fs::write(
        conf.join("worker-01.conf"),
        "transport=local\nhosts=worker-01\nclass=worker\nslots=2\nmode=shared\n",
    )
    .unwrap();
    fs::write(
        conf.join("worker-02.conf"),
        "transport=local\nhosts=worker-02\nclass=worker\nslots=2\nmode=shared\n",
    )
    .unwrap();

    let bin = bin_path();
    let cdir = conf.to_string_lossy().to_string();
    let sdir = state.to_string_lossy().to_string();
    let envs = [
        ("BOX_CONF_DIR", cdir.as_str()),
        ("BOX_STATE_DIR", sdir.as_str()),
        ("BOX_AGENT", "agent-a"),
    ];

    // Run one pinned job on worker-01 and one class job on @worker.
    let run_pinned = run_bin(
        &bin,
        &[
            "box-run",
            "worker-01",
            "--est",
            "1m",
            "--label",
            "pin-test",
            "-q",
            "--",
            "true",
        ],
        &envs,
        None,
    );
    assert_eq!(
        run_pinned.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&run_pinned.stderr)
    );

    let run_class = run_bin(
        &bin,
        &[
            "box-run",
            "@worker",
            "--est",
            "1m",
            "--label",
            "pin-test",
            "-q",
            "--",
            "true",
        ],
        &envs,
        None,
    );
    assert_eq!(
        run_class.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&run_class.stderr)
    );

    // JSON history records target, pinned, submitted, and wait_s.
    let hist_json_out = run_bin(&bin, &["box-queue", "--history", "--json"], &envs, None);
    assert_eq!(
        hist_json_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&hist_json_out.stderr)
    );
    let hist_arr: Vec<Value> =
        serde_json::from_slice(&hist_json_out.stdout).expect("parse history json");
    assert_eq!(hist_arr.len(), 2);

    assert_eq!(hist_arr[0]["pinned"], Value::Bool(true));
    assert_eq!(
        hist_arr[0]["target"]["boxes"],
        serde_json::json!(["worker-01"])
    );
    assert!(hist_arr[0]["target"]["class"].is_null());
    assert!(hist_arr[0]["submitted"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));
    assert!(hist_arr[0]["wait_s"].as_i64().is_some_and(|w| w >= 0));

    assert_eq!(hist_arr[1]["pinned"], Value::Bool(false));
    assert!(hist_arr[1]["target"]["boxes"].is_null());
    assert_eq!(hist_arr[1]["target"]["class"], "worker");
    assert!(hist_arr[1]["submitted"]
        .as_str()
        .is_some_and(|s| !s.is_empty()));
    assert!(hist_arr[1]["wait_s"].as_i64().is_some_and(|w| w >= 0));

    // Text history includes the pinned share summary line.
    let hist_text_out = run_bin(&bin, &["box-queue", "--history"], &envs, None);
    assert_eq!(
        hist_text_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&hist_text_out.stderr)
    );
    let hist_text = String::from_utf8_lossy(&hist_text_out.stdout);
    assert!(
        hist_text.contains("pinned: 1 of 2 jobs (50%)"),
        "stdout:\n{hist_text}"
    );
}

struct BusyWorkerGuard {
    stop_file: PathBuf,
    children: Vec<std::process::Child>,
}

impl BusyWorkerGuard {
    fn start(bin: &Path, conf: &Path, state: &Path, tmp_dir: &Path) -> Self {
        let cdir = conf.to_string_lossy().to_string();
        let sdir = state.to_string_lossy().to_string();
        let stop_file = tmp_dir.join("stop");
        let mut children = Vec::new();
        let mut ready_files = Vec::new();

        for idx in 1..=2 {
            let ready_file = tmp_dir.join(format!("ready-{idx}"));
            let cmd_str = format!(
                "touch {}; while [ ! -f {} ]; do sleep 0.05; done",
                ready_file.display(),
                stop_file.display()
            );
            let agent = format!("agent-bg{idx}");
            let child = Command::new(bin)
                .args(["box-run", "worker-01", "--est", "30m", "-q", "--", &cmd_str])
                .env_remove("BOX_AGENT")
                .env_remove("BOX_PROJECT")
                .env_remove("BOX_CONF_DIR")
                .env_remove("BOX_STATE_DIR")
                .env_remove("BOX_HOME")
                .env_remove("BOX_CLOCK_SCALE")
                .env_remove("BOX_CLOCK_EPOCH")
                .env_remove("BOX_PASS_S")
                .env_remove("BOX_LEAD_ADMIN")
                .env_remove("CLAUDE_CODE_SESSION_ID")
                .env_remove("AGY_CONVERSATION_ID")
                .env("BOX_CONF_DIR", &cdir)
                .env("BOX_STATE_DIR", &sdir)
                .env("BOX_AGENT", &agent)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .expect("spawn background job");
            children.push(child);
            ready_files.push(ready_file);
        }

        let guard = Self {
            stop_file,
            children,
        };
        for ready_file in &ready_files {
            for _ in 0..200 {
                if ready_file.exists() {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            assert!(
                ready_file.exists(),
                "background job did not start: {}",
                ready_file.display()
            );
        }
        guard
    }

    fn stop(mut self) {
        let _ = fs::write(&self.stop_file, b"done");
        for mut child in self.children.drain(..) {
            let status = child.wait().expect("wait background job");
            assert_eq!(status.code(), Some(0));
        }
    }
}

impl Drop for BusyWorkerGuard {
    fn drop(&mut self) {
        if !self.children.is_empty() {
            let _ = fs::write(&self.stop_file, b"done");
            for child in &mut self.children {
                let _ = child.wait();
            }
        }
    }
}

fn write_pin_hint_boxes(conf: &Path) {
    let body = "transport=local\nos=linux\narch=x86_64\nslots=2\nmode=shared\n";
    fs::write(conf.join("worker-01.conf"), body).unwrap();
    fs::write(conf.join("worker-02.conf"), body).unwrap();
}

#[test]
fn test_pin_hint_what_if_text_and_json() {
    let tmp = TestDir::new("pin-hint-wi");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();
    write_pin_hint_boxes(&conf);

    let bin = bin_path();
    let cdir = conf.to_string_lossy().to_string();
    let sdir = state.to_string_lossy().to_string();
    let envs = [
        ("BOX_CONF_DIR", cdir.as_str()),
        ("BOX_STATE_DIR", sdir.as_str()),
        ("BOX_AGENT", "agent-a"),
    ];

    let busy = BusyWorkerGuard::start(&bin, &conf, &state, &tmp.path);

    let text_out = run_bin(
        &bin,
        &["box-queue", "--what-if", "worker-01", "--est", "30m"],
        &envs,
        None,
    );
    assert_eq!(
        text_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&text_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&text_out.stdout);
    let hint_lines: Vec<&str> = stdout
        .lines()
        .filter(|l| l.starts_with("what-if: hint:"))
        .collect();
    assert_eq!(hint_lines.len(), 2, "stdout:\n{stdout}");
    assert!(
        hint_lines[1].contains("--any worker-01,worker-02"),
        "stdout:\n{stdout}"
    );
    assert!(
        hint_lines[1].contains("--push LOCAL:REMOTE"),
        "stdout:\n{stdout}"
    );

    let json_out = run_bin(
        &bin,
        &[
            "box-queue",
            "--what-if",
            "worker-01",
            "--est",
            "30m",
            "--json",
        ],
        &envs,
        None,
    );
    assert_eq!(
        json_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&json_out.stderr)
    );
    let wi_json: Value = serde_json::from_slice(&json_out.stdout).expect("parse what-if json");
    assert_eq!(wi_json["pin_hint"]["box"], "worker-02");
    assert_eq!(wi_json["pin_hint"]["local_folder"], Value::Bool(true));

    busy.stop();
}

#[test]
fn test_pin_hint_box_run_stderr() {
    let tmp = TestDir::new("pin-hint-run");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();
    write_pin_hint_boxes(&conf);

    let bin = bin_path();
    let cdir = conf.to_string_lossy().to_string();
    let sdir = state.to_string_lossy().to_string();
    let envs = [
        ("BOX_CONF_DIR", cdir.as_str()),
        ("BOX_STATE_DIR", sdir.as_str()),
        ("BOX_AGENT", "agent-a"),
    ];

    let busy = BusyWorkerGuard::start(&bin, &conf, &state, &tmp.path);

    let run_out = run_bin(
        &bin,
        &["box-run", "worker-01", "--est", "30m", "--", "true"],
        &envs,
        None,
    );
    assert_eq!(
        run_out.status.code(),
        Some(75),
        "stderr={}",
        String::from_utf8_lossy(&run_out.stderr)
    );
    let stderr = String::from_utf8_lossy(&run_out.stderr);
    let hint_lines: Vec<&str> = stderr
        .lines()
        .filter(|l| l.starts_with("box: hint:"))
        .collect();
    assert_eq!(hint_lines.len(), 2, "stderr:\n{stderr}");
    assert!(
        hint_lines[1].contains("--any worker-01,worker-02"),
        "stderr:\n{stderr}"
    );
    assert!(
        hint_lines[1].contains("--push LOCAL:REMOTE"),
        "stderr:\n{stderr}"
    );

    busy.stop();
}

#[test]
fn test_pin_hint_disabled_in_queue_conf() {
    let tmp = TestDir::new("pin-hint-off");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();
    write_pin_hint_boxes(&conf);
    fs::write(conf.join("queue.conf"), "pin_hint=off\n").unwrap();

    let bin = bin_path();
    let cdir = conf.to_string_lossy().to_string();
    let sdir = state.to_string_lossy().to_string();
    let envs = [
        ("BOX_CONF_DIR", cdir.as_str()),
        ("BOX_STATE_DIR", sdir.as_str()),
        ("BOX_AGENT", "agent-a"),
    ];

    let busy = BusyWorkerGuard::start(&bin, &conf, &state, &tmp.path);

    let text_out = run_bin(
        &bin,
        &["box-queue", "--what-if", "worker-01", "--est", "30m"],
        &envs,
        None,
    );
    assert_eq!(
        text_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&text_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&text_out.stdout);
    assert!(
        !stdout.contains("what-if: hint:"),
        "stdout:\n{stdout}"
    );

    let json_out = run_bin(
        &bin,
        &[
            "box-queue",
            "--what-if",
            "worker-01",
            "--est",
            "30m",
            "--json",
        ],
        &envs,
        None,
    );
    assert_eq!(
        json_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&json_out.stderr)
    );
    let wi_json: Value = serde_json::from_slice(&json_out.stdout).expect("parse what-if json");
    assert_eq!(wi_json.get("pin_hint"), Some(&Value::Null));

    busy.stop();
}

#[test]
fn test_estimate_end_note_cli() {
    let tmp = TestDir::new("est-end-note");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();
    fs::write(
        conf.join("worker-01.conf"),
        "transport=local\nos=linux\nslots=2\nmode=shared\n",
    )
    .unwrap();

    let bin = bin_path();
    let cdir = conf.to_string_lossy().to_string();
    let sdir = state.to_string_lossy().to_string();
    let envs = [
        ("BOX_CONF_DIR", cdir.as_str()),
        ("BOX_STATE_DIR", sdir.as_str()),
        ("BOX_AGENT", "agent-a"),
    ];

    let big_est = run_bin(
        &bin,
        &["box-run", "worker-01", "--est", "30m", "--", "true"],
        &envs,
        None,
    );
    assert_eq!(
        big_est.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&big_est.stderr)
    );
    let big_stderr = String::from_utf8_lossy(&big_est.stderr);
    assert!(big_stderr.contains("ran "), "stderr:\n{big_stderr}");
    assert!(
        big_stderr.contains("give a smaller --est"),
        "stderr:\n{big_stderr}"
    );

    let small_est = run_bin(
        &bin,
        &["box-run", "worker-01", "--est", "5m", "--", "true"],
        &envs,
        None,
    );
    assert_eq!(
        small_est.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&small_est.stderr)
    );
    let small_stderr = String::from_utf8_lossy(&small_est.stderr);
    assert!(
        !small_stderr.contains("give a smaller --est"),
        "stderr:\n{small_stderr}"
    );
}
