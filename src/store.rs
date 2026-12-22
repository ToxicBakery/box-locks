//! Locked JSON store and crash recovery for the box queue.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::Serialize;
use serde_json::ser::{PrettyFormatter, Serializer};

use crate::clock::{iso, parse_iso, real_now};
use crate::history::History;
use crate::liveness::{read_slot_info, slot_busy};
use crate::model::{QueueState, Request, Target};
use crate::platform::{fsync_dir, FileLock};
use crate::project;

const DEFAULT_EST_S: i64 = 3600;
const DEFAULT_GRACE_FACTOR: f64 = 0.25;
const DEFAULT_GRACE_MIN_S: i64 = 600;

static EPOCH_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn write_atomic_bytes(
    tmp_path: &Path,
    target_path: &Path,
    data: &[u8],
    do_fsync_parent: bool,
) -> Result<(), String> {
    let mut f = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(tmp_path)
        .map_err(|e| format!("cannot open {}: {e}", tmp_path.display()))?;
    f.write_all(data)
        .map_err(|e| format!("cannot write {}: {e}", tmp_path.display()))?;
    f.sync_all()
        .map_err(|e| format!("cannot sync {}: {e}", tmp_path.display()))?;
    drop(f);
    fs::rename(tmp_path, target_path)
        .map_err(|e| format!("cannot rename to {}: {e}", target_path.display()))?;
    if do_fsync_parent {
        if let Some(parent) = target_path.parent() {
            fsync_dir(parent);
        }
    }
    Ok(())
}

fn parse_state_bytes(raw: &[u8]) -> Option<QueueState> {
    let text = std::str::from_utf8(raw).ok()?;
    let val: serde_json::Value = serde_json::from_str(text).ok()?;
    QueueState::from_json(&val).ok()
}

fn read_state_file(path: &Path) -> Option<QueueState> {
    let raw = fs::read(path).ok()?;
    parse_state_bytes(&raw)
}

fn parse_int_or(raw: Option<&String>, default: i64, minimum: Option<i64>) -> i64 {
    let Some(s) = raw else {
        return default;
    };
    let Ok(val) = s.trim().parse::<i64>() else {
        return default;
    };
    if let Some(min) = minimum {
        if val < min {
            return default;
        }
    }
    val
}

fn parse_bool_flag(raw: Option<&String>) -> bool {
    raw.map(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(false)
}

fn parse_seq(info: &BTreeMap<String, String>) -> i64 {
    let seq = parse_int_or(info.get("seq"), -1, Some(0));
    if seq >= 0 {
        return seq;
    }
    if let Some(raw_id) = info.get("id") {
        let trimmed = raw_id.trim();
        if let Some(rest) = trimmed.strip_prefix('q') {
            if !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()) {
                if let Ok(n) = rest.parse::<i64>() {
                    return n;
                }
            }
        }
    }
    0
}

fn parse_start_time(info: &BTreeMap<String, String>, fallback: f64) -> f64 {
    if let Some(raw_ts) = info.get("start_ts") {
        if let Ok(val) = raw_ts.trim().parse::<f64>() {
            if val.is_finite() {
                return val;
            }
        }
    }
    if let Some(raw_start) = info.get("start") {
        let cleaned = raw_start.trim();
        if !cleaned.is_empty() {
            if let Ok(ts) = parse_iso(cleaned) {
                return ts;
            }
            if let Ok(val) = cleaned.parse::<f64>() {
                if val.is_finite() {
                    return val;
                }
            }
        }
    }
    fallback
}

fn default_hard_s(est_s: i64) -> i64 {
    let grace = ((est_s as f64) * DEFAULT_GRACE_FACTOR) as i64;
    est_s + grace.max(DEFAULT_GRACE_MIN_S)
}

fn merge_slot_info(entries: &[BTreeMap<String, String>]) -> BTreeMap<String, String> {
    let mut merged = BTreeMap::new();
    for item in entries {
        for (k, v) in item {
            match merged.get(k) {
                None => {
                    merged.insert(k.clone(), v.clone());
                }
                Some(cur) if cur.is_empty() && !v.is_empty() => {
                    merged.insert(k.clone(), v.clone());
                }
                _ => {}
            }
        }
    }
    merged
}

fn build_running_request(
    box_name: &str,
    req_id: &str,
    infos: &[BTreeMap<String, String>],
    now: f64,
) -> Request {
    let info = merge_slot_info(infos);
    let slot_count = infos.len();
    let seq = parse_seq(&info);
    let agent = info
        .get("agent")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown")
        .to_string();
    let label = info.get("label").cloned().unwrap_or_default();

    let raw_kind = info.get("kind").map(|s| s.trim()).unwrap_or("");
    let kind = if raw_kind == "shared" || raw_kind == "exclusive" {
        raw_kind.to_string()
    } else if slot_count > 1 {
        "exclusive".to_string()
    } else {
        "shared".to_string()
    };

    let est_s = parse_int_or(info.get("est_s"), DEFAULT_EST_S, Some(1));
    let hard_s = parse_int_or(info.get("hard_s"), default_hard_s(est_s), Some(1));
    let allow_io = parse_bool_flag(info.get("allow_io"));
    let pid = parse_int_or(info.get("pid"), 0, Some(0)) as i32;
    let pid_start = info
        .get("pid_start")
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let cwd = info.get("cwd").cloned().unwrap_or_default();
    let raw_proj = info.get("project").map(String::as_str).unwrap_or("");
    let project = project::effective_project(raw_proj, &cwd);
    let cmd = info.get("cmd").cloned().unwrap_or_default();
    let started = parse_start_time(&info, now);

    Request {
        id: req_id.to_string(),
        seq,
        agent,
        project,
        label,
        kind,
        slots: slot_count,
        est_s,
        hard_s,
        target: Target {
            boxes: Some(vec![box_name.to_string()]),
            cls: None,
            tags: Vec::new(),
            need: crate::model::Need::default(),
            extra: serde_json::Map::new(),
        },
        prefer: None,
        allow_io,
        limit_free: false,
        settle_s: 0,
        pid,
        pid_start,
        cwd,
        cmd,
        submitted: started,
        wait_until: None,
        heartbeat: now,
        priority: 0,
        round: 0,
        frozen: false,
        sub: 0,
        reserved_box: None,
        state: "running".to_string(),
        box_name: Some(box_name.to_string()),
        started: Some(started),
        extra: serde_json::Map::new(),
    }
}

fn parse_slot_info_num(name: &str) -> Option<usize> {
    let rest = name.strip_prefix("slot")?.strip_suffix(".info")?;
    if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    rest.parse().ok()
}

/// Locked file store for queue.json with backup and crash recovery.
#[derive(Debug, Clone)]
pub struct QueueStore {
    pub state_dir: PathBuf,
    pub lock_path: PathBuf,
    pub json_path: PathBuf,
    pub bak_path: PathBuf,
    pub epoch_path: PathBuf,
    pub errors_path: PathBuf,
}

impl QueueStore {
    pub fn new(state_dir: &Path) -> Self {
        let _ = fs::create_dir_all(state_dir);
        Self {
            state_dir: state_dir.to_path_buf(),
            lock_path: state_dir.join("queue.lock"),
            json_path: state_dir.join("queue.json"),
            bak_path: state_dir.join("queue.json.bak"),
            epoch_path: state_dir.join("queue.epoch"),
            errors_path: state_dir.join("errors.log"),
        }
    }

    pub fn lock(&self, exclusive: bool) -> Result<LockedStore<'_>, String> {
        fs::create_dir_all(&self.state_dir)
            .map_err(|e| format!("cannot create {}: {e}", self.state_dir.display()))?;
        let lock = FileLock::lock(&self.lock_path, exclusive)
            .map_err(|e| format!("cannot lock {}: {e}", self.lock_path.display()))?;
        Ok(LockedStore {
            store: self,
            _lock: lock,
            exclusive,
            recovered: None,
        })
    }

    pub fn lock_exclusive(&self) -> Result<LockedStore<'_>, String> {
        self.lock(true)
    }

    pub fn lock_shared(&self) -> Result<LockedStore<'_>, String> {
        self.lock(false)
    }

    /// Append one timestamped error line to errors.log.
    pub fn log_error(&self, text: &str) {
        let _ = fs::create_dir_all(&self.state_dir);
        let clean = text.replace("\r\n", " ").replace(['\n', '\r'], " ");
        let line = format!("{} {clean}\n", iso(real_now()));
        if let Ok(mut fh) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.errors_path)
        {
            let _ = fh.write_all(line.as_bytes());
            let _ = fh.sync_all();
        }
    }
}

/// Guard holding queue.lock; releases flock on Drop.
pub struct LockedStore<'a> {
    store: &'a QueueStore,
    _lock: FileLock,
    exclusive: bool,
    pub recovered: Option<String>,
}

impl<'a> LockedStore<'a> {
    fn read_epoch(&self) -> i64 {
        let Ok(raw) = fs::read_to_string(&self.store.epoch_path) else {
            return 0;
        };
        raw.trim().parse::<i64>().ok().filter(|&v| v >= 0).unwrap_or(0)
    }

    fn write_epoch(&self, epoch: i64) -> Result<(), String> {
        fs::create_dir_all(&self.store.state_dir)
            .map_err(|e| format!("cannot create {}: {e}", self.store.state_dir.display()))?;
        let pid = std::process::id();
        let seq = EPOCH_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let tmp_path = self
            .store
            .state_dir
            .join(format!(".queue.epoch.{pid}.{seq}.tmp"));
        let res = (|| -> Result<(), String> {
            let mut f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o644)
                .open(&tmp_path)
                .map_err(|e| format!("cannot create {}: {e}", tmp_path.display()))?;
            f.write_all(format!("{epoch}\n").as_bytes())
                .map_err(|e| format!("cannot write {}: {e}", tmp_path.display()))?;
            f.sync_all()
                .map_err(|e| format!("cannot sync {}: {e}", tmp_path.display()))?;
            drop(f);
            fs::rename(&tmp_path, &self.store.epoch_path)
                .map_err(|e| format!("cannot rename epoch: {e}"))?;
            fsync_dir(&self.store.state_dir);
            Ok(())
        })();
        if res.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }
        res
    }

    fn scan_slots(&self) -> (i64, Vec<Request>) {
        let mut max_slot_seq = 0i64;
        let mut grouped: BTreeMap<(String, String), Vec<BTreeMap<String, String>>> = BTreeMap::new();

        let Ok(entries) = fs::read_dir(&self.store.state_dir) else {
            return (0, Vec::new());
        };
        let mut dirs: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        dirs.sort();

        for entry in dirs {
            let Some(box_name) = entry.file_name().map(|s| s.to_string_lossy().to_string()) else {
                continue;
            };
            let Ok(children) = fs::read_dir(&entry) else {
                continue;
            };
            let mut slot_nums = Vec::new();
            for child in children.flatten() {
                let p = child.path();
                if !p.is_file() {
                    continue;
                }
                if let Some(fname) = p.file_name().and_then(|s| s.to_str()) {
                    if let Some(num) = parse_slot_info_num(fname) {
                        slot_nums.push(num);
                    }
                }
            }
            slot_nums.sort_unstable();

            for slot_num in slot_nums {
                let info = read_slot_info(&entry, slot_num);
                if info.is_empty() {
                    continue;
                }
                let seq = parse_seq(&info);
                if seq > max_slot_seq {
                    max_slot_seq = seq;
                }
                let req_id = info.get("id").map(|s| s.trim()).unwrap_or("");
                if req_id.is_empty() {
                    continue;
                }
                if !slot_busy(&entry, slot_num) {
                    continue;
                }
                grouped
                    .entry((box_name.clone(), req_id.to_string()))
                    .or_default()
                    .push(info);
            }
        }

        let now = real_now();
        let mut rebuilt: Vec<Request> = grouped
            .into_iter()
            .map(|((bname, rid), infos)| build_running_request(&bname, &rid, &infos, now))
            .collect();
        rebuilt.sort_by(|a, b| (a.seq, &a.id).cmp(&(b.seq, &b.id)));
        (max_slot_seq, rebuilt)
    }

    /// Load QueueState under the lock with backup fallback and crash recovery.
    pub fn load(&mut self) -> QueueState {
        if !self.store.json_path.exists() {
            self.recovered = None;
            return QueueState::default();
        }

        if let Some(state) = read_state_file(&self.store.json_path) {
            self.recovered = None;
            return state;
        }

        if let Some(bak_state) = read_state_file(&self.store.bak_path) {
            self.recovered = Some("bak".to_string());
            self.store.log_error("queue.json bad; used queue.json.bak");
            return bak_state;
        }

        let history_max = History::new(&self.store.state_dir).max_seq();
        let (slot_max, running_requests) = self.scan_slots();
        let next_seq = history_max.max(slot_max) + 1;
        let new_epoch = self.read_epoch() + 1;
        let _ = self.write_epoch(new_epoch);
        self.recovered = Some("reset".to_string());
        self.store.log_error(&format!(
            "queue.json and queue.json.bak bad; reset queue \
             (reset_epoch={new_epoch}, next_seq={next_seq})"
        ));
        QueueState {
            version: 1,
            next_seq,
            reset_epoch: new_epoch,
            requests: running_requests,
            tombstones: Vec::new(),
            extra: serde_json::Map::new(),
        }
    }

    /// Save QueueState atomically under the exclusive lock and update .bak.
    pub fn save(&self, state: &QueueState) -> Result<(), String> {
        if !self.exclusive {
            return Err("save requires an exclusive queue lock".to_string());
        }
        fs::create_dir_all(&self.store.state_dir)
            .map_err(|e| format!("cannot create {}: {e}", self.store.state_dir.display()))?;

        if self.store.json_path.exists() {
            if let Ok(old_bytes) = fs::read(&self.store.json_path) {
                if parse_state_bytes(&old_bytes).is_some() {
                    let bak_tmp = self.store.state_dir.join("queue.json.bak.tmp");
                    write_atomic_bytes(&bak_tmp, &self.store.bak_path, &old_bytes, false)?;
                }
            }
        }

        let val = state.to_json();
        let mut buf = Vec::new();
        let formatter = PrettyFormatter::with_indent(b" ");
        let mut ser = Serializer::with_formatter(&mut buf, formatter);
        val.serialize(&mut ser)
            .map_err(|e| format!("cannot serialize queue state: {e}"))?;
        buf.push(b'\n');

        let json_tmp = self.store.state_dir.join("queue.json.tmp");
        write_atomic_bytes(&json_tmp, &self.store.json_path, &buf, true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_store_save_backup_and_recovery() {
        let dir = std::env::temp_dir().join(format!(
            "boxq-test-store-{}-{}",
            std::process::id(),
            EPOCH_TMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        let store = QueueStore::new(&dir);

        {
            let mut lk = store.lock_exclusive().unwrap();
            let mut s = lk.load();
            assert_eq!(s.next_seq, 1);
            s.next_seq = 10;
            lk.save(&s).unwrap();
            s.next_seq = 11;
            lk.save(&s).unwrap();
        }

        // Corrupt queue.json; load must fall back to queue.json.bak (next_seq=10).
        fs::write(&store.json_path, b"{broken").unwrap();
        {
            let mut lk = store.lock_exclusive().unwrap();
            let s = lk.load();
            assert_eq!(lk.recovered.as_deref(), Some("bak"));
            assert_eq!(s.next_seq, 10);
        }

        // Corrupt both; load must reset and bump epoch.
        fs::write(&store.bak_path, b"{broken").unwrap();
        {
            let mut lk = store.lock_exclusive().unwrap();
            let s = lk.load();
            assert_eq!(lk.recovered.as_deref(), Some("reset"));
            assert_eq!(s.reset_epoch, 1);
        }

        let _ = fs::remove_dir_all(&dir);
    }
}
