//! Process liveness checks and slot lock and info file helpers.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::platform::{self, fake_proc, FileLock};

static INFO_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Read (state, start_time) for pid from host OS or a test /proc folder.
pub fn read_stat(pid: i32, proc_override: Option<&Path>) -> Option<(char, u64)> {
    if pid <= 0 {
        return None;
    }
    if let Some(root) = proc_override {
        return fake_proc::read_stat_pair(root, pid);
    }
    platform::inspect_process(pid, None).map(|info| (info.state, info.start_time))
}

/// Return the process state letter, or None.
pub fn pid_state(pid: i32, proc_override: Option<&Path>) -> Option<char> {
    read_stat(pid, proc_override).map(|(st, _)| st)
}

/// Return the process start timestamp/ticks, or None.
pub fn pid_start(pid: i32, proc_override: Option<&Path>) -> Option<u64> {
    read_stat(pid, proc_override).map(|(_, start)| start)
}

/// Return true when pid exists, is not Z or X, and matches start.
pub fn pid_alive(pid: i32, start: Option<u64>, proc_override: Option<&Path>) -> bool {
    let Some((state, actual_start)) = read_stat(pid, proc_override) else {
        return false;
    };
    if state == 'Z' || state == 'X' {
        return false;
    }
    if let Some(expected) = start {
        if actual_start != expected {
            return false;
        }
    }
    true
}

/// Return true when another open file holds an exclusive flock on path.
pub fn lock_busy(path: &Path) -> bool {
    platform::lock_busy(path)
}

/// Return the lock file path for slot n.
pub fn slot_lock_path(box_dir: &Path, n: usize) -> PathBuf {
    box_dir.join(format!("slot{n}.lock"))
}

/// Return true when slot n lock is held.
pub fn slot_busy(box_dir: &Path, n: usize) -> bool {
    lock_busy(&slot_lock_path(box_dir, n))
}

/// Take an exclusive flock without waiting on path, or return None.
pub fn take_lock(path: &Path) -> Option<FileLock> {
    FileLock::try_exclusive(path).ok().flatten()
}

/// Read key=value lines from slot<n>.info, or return an empty map if absent.
pub fn read_slot_info(box_dir: &Path, n: usize) -> BTreeMap<String, String> {
    let path = box_dir.join(format!("slot{n}.info"));
    let Ok(bytes) = fs::read(&path) else {
        return BTreeMap::new();
    };
    let text = String::from_utf8_lossy(&bytes);
    let mut info = BTreeMap::new();
    for line in text.lines() {
        if let Some((key, val)) = line.split_once('=') {
            info.insert(key.to_string(), val.to_string());
        }
    }
    info
}

fn clean_info_val(val: &str) -> String {
    val.replace("\r\n", " ").replace(['\n', '\r'], " ")
}

/// Write slot<n>.info atomically as key=value lines.
pub fn write_slot_info(
    box_dir: &Path,
    n: usize,
    entries: &[(&str, String)],
) -> Result<(), String> {
    fs::create_dir_all(box_dir)
        .map_err(|e| format!("cannot create {}: {e}", box_dir.display()))?;
    let path = box_dir.join(format!("slot{n}.info"));
    let mut content = String::new();
    for (k, v) in entries {
        content.push_str(k);
        content.push('=');
        content.push_str(&clean_info_val(v));
        content.push('\n');
    }

    let pid = std::process::id();
    let seq = INFO_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = box_dir.join(format!(".slot{n}.info.{pid}.{seq}.tmp"));

    let res = (|| -> Result<(), String> {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o644)
            .open(&tmp_path)
            .map_err(|e| format!("cannot create {}: {e}", tmp_path.display()))?;
        f.write_all(content.as_bytes())
            .map_err(|e| format!("cannot write {}: {e}", tmp_path.display()))?;
        f.sync_all()
            .map_err(|e| format!("cannot sync {}: {e}", tmp_path.display()))?;
        drop(f);
        fs::rename(&tmp_path, &path)
            .map_err(|e| format!("cannot rename to {}: {e}", path.display()))?;
        Ok(())
    })();

    if res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    res
}

/// Remove slot<n>.info if it exists.
pub fn remove_slot_info(box_dir: &Path, n: usize) {
    let path = box_dir.join(format!("slot{n}.info"));
    let _ = fs::remove_file(path);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    fn tmp_dir(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "boxq-test-live-{name}-{}-{}",
            std::process::id(),
            INFO_TMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn test_pid_alive_self_and_reused_pid() {
        let my_pid = std::process::id() as i32;
        let start = pid_start(my_pid, None).expect("self pid_start");
        assert!(pid_alive(my_pid, Some(start), None));
        assert!(pid_alive(my_pid, None, None));
        assert!(!pid_alive(my_pid, Some(start + 1), None));
    }

    #[test]
    fn test_pid_alive_zombie_and_dead_child() {
        let mut child = Command::new("true")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn true");
        let cpid = child.id() as i32;

        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if !pid_alive(cpid, None, None) {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        #[cfg(target_os = "linux")]
        assert_eq!(pid_state(cpid, None), Some('Z'));
        #[cfg(target_os = "macos")]
        assert!(matches!(pid_state(cpid, None), None | Some('Z')));
        assert!(!pid_alive(cpid, None, None));
        assert!(!pid_alive(cpid, pid_start(cpid, None), None));

        let _ = child.wait();
        assert!(!pid_alive(cpid, None, None));
    }

    #[test]
    fn test_pid_state_stopped_child() {
        let mut child = Command::new("sleep")
            .arg("30")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sleep");
        let cpid = child.id() as i32;
        assert!(pid_alive(cpid, None, None));

        unsafe {
            libc::kill(cpid, libc::SIGSTOP);
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut st = None;
        while Instant::now() < deadline {
            st = pid_state(cpid, None);
            if matches!(st, Some('T' | 't')) {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        unsafe {
            libc::kill(cpid, libc::SIGKILL);
        }
        let _ = child.wait();
        assert!(matches!(st, Some('T' | 't')), "got state {st:?}");
    }

    #[test]
    fn test_fake_proc_stat_with_spaces_and_parens() {
        let dir = tmp_dir("fakeproc");
        let pdir = dir.join("4242");
        fs::create_dir_all(&pdir).unwrap();
        let mut fields = vec!["S"];
        fields.extend(std::iter::repeat_n("0", 18));
        fields.push("987654321");
        fields.push("100");
        fs::write(
            pdir.join("stat"),
            format!("4242 (my (odd) cmd name) {}\n", fields.join(" ")),
        )
        .unwrap();

        assert_eq!(read_stat(4242, Some(&dir)), Some(('S', 987654321)));
        assert!(pid_alive(4242, Some(987654321), Some(&dir)));
        assert!(!pid_alive(4242, Some(111), Some(&dir)));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_take_lock_twice_and_cloexec() {
        let dir = tmp_dir("lock");
        let lock_path = slot_lock_path(&dir, 1);
        assert!(!lock_busy(&lock_path));

        let lk1 = take_lock(&lock_path).expect("first lock");
        assert!(lock_busy(&lock_path));
        assert!(take_lock(&lock_path).is_none());

        // Verify O_CLOEXEC is set so child processes do not inherit the lock fd.
        let flags = unsafe { libc::fcntl(lk1.raw_fd(), libc::F_GETFD) };
        assert_ne!(flags & libc::FD_CLOEXEC, 0);

        drop(lk1);
        assert!(!lock_busy(&lock_path));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_slot_info_round_trip() {
        let dir = tmp_dir("info");
        assert!(read_slot_info(&dir, 1).is_empty());
        write_slot_info(
            &dir,
            1,
            &[
                ("id", "q42".to_string()),
                ("cmd", "A=1\necho hi".to_string()),
                ("label", "a\r\nb".to_string()),
            ],
        )
        .unwrap();
        let info = read_slot_info(&dir, 1);
        assert_eq!(info.get("id").map(String::as_str), Some("q42"));
        assert_eq!(info.get("cmd").map(String::as_str), Some("A=1 echo hi"));
        assert_eq!(info.get("label").map(String::as_str), Some("a b"));
        remove_slot_info(&dir, 1);
        assert!(read_slot_info(&dir, 1).is_empty());
        let _ = fs::remove_dir_all(&dir);
    }
}
