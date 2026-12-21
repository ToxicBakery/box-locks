//! Integration tests for boxq hostpulse dump, push, watch, and config keys.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;

static SEQ: AtomicU64 = AtomicU64::new(0);

fn bin_path() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_boxq"))
}

struct TestDir {
    path: PathBuf,
}

impl TestDir {
    fn new(tag: &str) -> Self {
        let p = std::env::temp_dir().join(format!(
            "boxq-hp-int-{tag}-{}-{}",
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

fn run_boxq(args: &[&str], envs: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(bin_path());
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
        .env_remove("HOSTPULSE_HOST")
        .env_remove("CLAUDE_CODE_SESSION_ID")
        .env_remove("AGY_CONVERSATION_ID");
    for &(k, v) in envs {
        cmd.env(k, v);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    cmd.output().expect("run boxq")
}

fn write_fake_ssh(bin_dir: &Path, fail_host: Option<&str>) {
    fs::create_dir_all(bin_dir).unwrap();
    let fail_block = match fail_host {
        Some(h) => format!("if [ \"$host\" = \"{h}\" ]; then echo 'host down' >&2; exit 255; fi\n"),
        None => String::new(),
    };
    let script = format!(
        "#!/bin/sh\n\
         while [ \"$#\" -gt 0 ]; do\n\
           case \"$1\" in\n\
             -o) shift 2 ;;\n\
             -*) shift ;;\n\
             *) break ;;\n\
           esac\n\
         done\n\
         host=$1\n\
         shift\n\
         {fail_block}\
         exec sh -c \"$*\"\n"
    );
    let ssh_path = bin_dir.join("ssh");
    fs::write(&ssh_path, script).unwrap();
    fs::set_permissions(&ssh_path, fs::Permissions::from_mode(0o755)).unwrap();
}

#[test]
fn test_hostpulse_config_validation_and_show() {
    let tmp = TestDir::new("config");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();

    fs::write(
        conf.join("queue.conf"),
        "local_box=workstation\nhostpulse_data_dir=/run/hostpulse/data\n",
    )
    .unwrap();
    fs::write(
        conf.join("workstation.conf"),
        "ssh=workstation\nhosts=workstation localhost\nclass=workstation\nslots=4\nmode=shared\n",
    )
    .unwrap();
    fs::write(
        conf.join("macos-01.conf"),
        "ssh=macos-01\nhosts=macos-01 macos-host\nclass=macos\nos=darwin\nslots=2\nmode=shared\n\
         hostpulse_data_dir=/usr/local/var/hostpulse/data\n",
    )
    .unwrap();
    fs::write(
        conf.join("skip.conf"),
        "ssh=skip\nhosts=skip\nclass=worker\nslots=2\nmode=shared\nhostpulse_data_dir=off\n",
    )
    .unwrap();

    let conf_s = conf.to_string_lossy().to_string();
    let state_s = state.to_string_lossy().to_string();
    let envs = [("BOX_CONF_DIR", conf_s.as_str()), ("BOX_STATE_DIR", state_s.as_str())];

    let chk = run_boxq(&["config", "check", "--no-ssh"], &envs);
    assert!(
        chk.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&chk.stdout),
        String::from_utf8_lossy(&chk.stderr)
    );

    let show = run_boxq(&["config", "show"], &envs);
    assert!(show.status.success());
    let show_out = String::from_utf8_lossy(&show.stdout);
    assert!(show_out.contains("hostpulse_data_dir=/run/hostpulse/data"));
    assert!(show_out.contains("hostpulse_data_dir=/usr/local/var/hostpulse/data"));
    assert!(show_out.contains("hostpulse_data_dir=off"));

    fs::write(
        conf.join("bad.conf"),
        "ssh=bad\nhosts=bad\nclass=worker\nslots=2\nmode=shared\nhostpulse_data_dir=relative/dir\n",
    )
    .unwrap();
    let chk_bad = run_boxq(&["config", "check", "--no-ssh"], &envs);
    assert!(!chk_bad.status.success());
    let bad_err = format!(
        "{}{}",
        String::from_utf8_lossy(&chk_bad.stdout),
        String::from_utf8_lossy(&chk_bad.stderr)
    );
    assert!(bad_err.contains("bad hostpulse_data_dir value"));
}

#[test]
fn test_hostpulse_dump_and_live_exclusive_and_shared_jobs() {
    let tmp = TestDir::new("dump");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();

    fs::write(conf.join("queue.conf"), "local_box=workstation\n").unwrap();
    fs::write(
        conf.join("workstation.conf"),
        "transport=local\nhosts=workstation dev-host\nclass=local\nslots=2\nmode=shared\n",
    )
    .unwrap();
    fs::write(
        conf.join("maint.conf"),
        "transport=local\nhosts=maint\nclass=worker\nslots=2\nmode=drain\nmode_note=BIOS\n",
    )
    .unwrap();

    let conf_s = conf.to_string_lossy().to_string();
    let state_s = state.to_string_lossy().to_string();
    let envs = [("BOX_CONF_DIR", conf_s.as_str()), ("BOX_STATE_DIR", state_s.as_str())];

    // Idle dump via HOSTPULSE_HOST alias.
    let mut env_alias = envs.to_vec();
    env_alias.push(("HOSTPULSE_HOST", "dev-host"));
    let out_idle = run_boxq(&["hostpulse", "dump"], &env_alias);
    assert!(out_idle.status.success());
    let idle_json: Value = serde_json::from_slice(&out_idle.stdout).unwrap();
    assert_eq!(idle_json["box"], "workstation");
    assert_eq!(idle_json["mode"], "shared");
    assert_eq!(idle_json["exclusive"], false);
    assert_eq!(idle_json["slots_total"], 2);
    assert_eq!(idle_json["slots_used"], 0);
    assert_eq!(idle_json["slots_free"], 2);

    // Unknown HOSTPULSE_HOST prints nothing and exits 0.
    let mut env_unknown = envs.to_vec();
    env_unknown.push(("HOSTPULSE_HOST", "unknown-host"));
    let out_unk = run_boxq(&["hostpulse", "dump"], &env_unknown);
    assert!(out_unk.status.success());
    assert!(out_unk.stdout.is_empty());

    // Drain box dump shows drained=true and mode_note.
    let out_drain = run_boxq(&["hostpulse", "dump", "maint"], &envs);
    assert!(out_drain.status.success());
    let drain_json: Value = serde_json::from_slice(&out_drain.stdout).unwrap();
    assert_eq!(drain_json["mode"], "drain");
    assert_eq!(drain_json["drained"], true);
    assert_eq!(drain_json["mode_note"], "BIOS");

    // Start a real exclusive job with --allow-io on workstation and verify dump reports it.
    let ready_file = tmp.path.join("ready");
    let stop_file = tmp.path.join("stop");
    let cmd_str = format!(
        "touch '{}'; while [ ! -f '{}' ]; do sleep 0.05; done",
        ready_file.display(),
        stop_file.display()
    );
    let mut job = Command::new(bin_path())
        .args([
            "run",
            "workstation",
            "--exclusive",
            "--allow-io",
            "--est",
            "10m",
            "--project",
            "box-locks",
            "--label",
            "bench-1",
            "--",
            &cmd_str,
        ])
        .env("BOX_CONF_DIR", &conf)
        .env("BOX_STATE_DIR", &state)
        .env("BOX_AGENT", "test-agent")
        .env_remove("BOX_PROJECT")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn exclusive job");

    for _ in 0..100 {
        if ready_file.exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert!(ready_file.exists(), "exclusive job did not start");

    let qjson_before = fs::metadata(state.join("queue.json")).unwrap().modified().unwrap();
    let out_excl = run_boxq(&["hostpulse", "dump", "workstation"], &envs);
    assert!(out_excl.status.success());
    let qjson_after = fs::metadata(state.join("queue.json")).unwrap().modified().unwrap();
    assert_eq!(qjson_before, qjson_after, "read-only snapshot must not rewrite queue.json");

    let excl_json: Value = serde_json::from_slice(&out_excl.stdout).unwrap();
    assert_eq!(excl_json["exclusive"], true);
    assert_eq!(excl_json["allow_io"], true);
    assert_eq!(excl_json["slots_total"], 2);
    assert_eq!(excl_json["slots_used"], 2);
    assert_eq!(excl_json["slots_free"], 0);
    assert_eq!(excl_json["jobs_running"], 1);
    let slots = excl_json["slots"].as_array().unwrap();
    assert_eq!(slots.len(), 2);
    assert_eq!(slots[0]["state"], "busy");
    assert_eq!(slots[0]["kind"], "exclusive");
    assert_eq!(slots[0]["project"], "box-locks");
    assert_eq!(slots[0]["label"], "bench-1");
    assert_eq!(slots[0]["agent"], "test-agent");
    assert_eq!(slots[1]["kind"], "exclusive");

    // Verify CLI status and queue views display the truncated 8-char project name alongside job ID.
    let status_out = run_boxq(&["status", "workstation"], &envs);
    assert!(status_out.status.success());
    let status_text = String::from_utf8_lossy(&status_out.stdout);
    assert!(status_text.contains("box-loc… (q1)"), "status={status_text}");

    let queue_out = run_boxq(&["queue", "workstation"], &envs);
    assert!(queue_out.status.success());
    let queue_text = String::from_utf8_lossy(&queue_out.stdout);
    assert!(queue_text.contains("box-loc… (q1)"), "queue={queue_text}");

    fs::write(&stop_file, b"done").unwrap();
    let status = job.wait().unwrap();
    assert!(status.success());
}

#[test]
fn test_hostpulse_push_local_remote_dry_run_and_partial_failure() {
    let tmp = TestDir::new("push");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    let local_out = tmp.path.join("local-data");
    let remote_out = tmp.path.join("remote-data");
    let fake_bin = tmp.path.join("bin");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();

    fs::write(
        conf.join("queue.conf"),
        format!(
            "local_box=workstation\nhostpulse_data_dir={}\n",
            remote_out.display()
        ),
    )
    .unwrap();
    fs::write(
        conf.join("workstation.conf"),
        format!(
            "ssh=workstation\nhosts=workstation localhost\nclass=workstation\nslots=4\nmode=shared\n\
             hostpulse_data_dir={}\n",
            local_out.display()
        ),
    )
    .unwrap();
    fs::write(
        conf.join("worker-01.conf"),
        "ssh=worker-01\nhosts=worker-01\nclass=worker\ntags=gpu\nslots=2\nmode=shared\n",
    )
    .unwrap();
    fs::write(
        conf.join("skip.conf"),
        "ssh=skip\nhosts=skip\nclass=worker\nslots=2\nmode=shared\nhostpulse_data_dir=off\n",
    )
    .unwrap();

    write_fake_ssh(&fake_bin, None);
    let orig_path = std::env::var("PATH").unwrap_or_default();
    let test_path = format!("{}:{orig_path}", fake_bin.display());

    let conf_s = conf.to_string_lossy().to_string();
    let state_s = state.to_string_lossy().to_string();
    let envs = [
        ("BOX_CONF_DIR", conf_s.as_str()),
        ("BOX_STATE_DIR", state_s.as_str()),
        ("PATH", test_path.as_str()),
    ];

    // Dry run prints actions and creates no files.
    let dry = run_boxq(&["hostpulse", "push", "--dry-run"], &envs);
    assert!(dry.status.success());
    let dry_out = String::from_utf8_lossy(&dry.stdout);
    assert!(dry_out.contains("would push workstation (local)"));
    assert!(dry_out.contains("would push worker-01 (ssh worker-01)"));
    assert!(!dry_out.contains("skip"));
    assert!(!local_out.join("box-locks.json").exists());
    assert!(!remote_out.join("box-locks.json").exists());

    // Real push writes both local and remote atomically with mode 0644.
    let push = run_boxq(&["hostpulse", "push"], &envs);
    assert!(
        push.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&push.stdout),
        String::from_utf8_lossy(&push.stderr)
    );

    let local_file = local_out.join("box-locks.json");
    let remote_file = remote_out.join("box-locks.json");
    assert!(local_file.exists());
    assert!(remote_file.exists());
    assert_eq!(fs::metadata(&local_file).unwrap().permissions().mode() & 0o777, 0o644);
    assert_eq!(fs::metadata(&remote_file).unwrap().permissions().mode() & 0o777, 0o644);

    let local_val: Value = serde_json::from_str(&fs::read_to_string(&local_file).unwrap()).unwrap();
    let remote_val: Value = serde_json::from_str(&fs::read_to_string(&remote_file).unwrap()).unwrap();
    assert_eq!(local_val["box"], "workstation");
    assert_eq!(local_val["slots_total"], 4);
    assert_eq!(remote_val["box"], "worker-01");
    assert_eq!(remote_val["tags"][0], "gpu");

    // Partial failure: remote ssh fails, local push still succeeds, exit code is 75.
    write_fake_ssh(&fake_bin, Some("worker-01"));
    fs::remove_file(&local_file).unwrap();
    let partial = run_boxq(&["hostpulse", "push"], &envs);
    assert_eq!(partial.status.code(), Some(75));
    assert!(local_file.exists(), "local push must still succeed when remote fails");
    assert!(String::from_utf8_lossy(&partial.stderr).contains("worker-01"));

    // Watch --once succeeds when targeting local box only.
    let watch = run_boxq(&["hostpulse", "watch", "workstation", "--once"], &envs);
    assert!(watch.status.success());
}

#[test]
fn test_hostpulse_light_stats_rate_limit_and_saturation() {
    let tmp = TestDir::new("light-stats");
    let conf = tmp.path.join("conf");
    let state = tmp.path.join("state");
    fs::create_dir_all(&conf).unwrap();
    fs::create_dir_all(&state).unwrap();

    fs::write(conf.join("queue.conf"), "local_box=workstation\n").unwrap();
    fs::write(
        conf.join("workstation.conf"),
        "transport=local\nhosts=workstation\nclass=workstation\nslots=2\nmode=shared\n\
         light_max=1\nlight_rate=2/10m\n",
    )
    .unwrap();

    let conf_s = conf.to_string_lossy().to_string();
    let state_s = state.to_string_lossy().to_string();
    let envs = [
        ("BOX_CONF_DIR", conf_s.as_str()),
        ("BOX_STATE_DIR", state_s.as_str()),
        ("BOX_AGENT", "agent-1"),
    ];

    // Two light commands succeed and hit light_max=1 saturation twice.
    assert!(run_boxq(&["run", "workstation", "--light", "--", "true"], &envs).status.success());
    assert!(run_boxq(&["run", "workstation", "--light", "--", "true"], &envs).status.success());
    // Third light command hits light_rate=2/10m refusal.
    let third = run_boxq(&["run", "workstation", "--light", "--", "true"], &envs);
    assert_eq!(third.status.code(), Some(75));

    let dump = run_boxq(&["hostpulse", "dump", "workstation"], &envs);
    assert!(dump.status.success());
    let val: Value = serde_json::from_slice(&dump.stdout).unwrap();
    let light = &val["light"];
    assert_eq!(light["active"], 0);
    assert_eq!(light["max"], 1);
    assert_eq!(light["recent"], 2);
    assert_eq!(light["rate_limit"], 2);
    assert_eq!(light["rate_window_s"], 600);
    assert_eq!(light["rate_refused"], 1);
    assert_eq!(light["saturated"], 2);
    let agents = light["agents"].as_array().unwrap();
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0]["agent"], "agent-1");
    assert_eq!(agents[0]["count"], 2);
}
