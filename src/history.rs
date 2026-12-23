//! Append-only job history store in history.jsonl.

use std::cmp::Ordering;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use crate::clock::iso;
use crate::model::Request;
use crate::platform::FileLock;

fn as_finite_number(value: Option<&Value>) -> Option<f64> {
    let v = value?;
    if v.is_boolean() {
        return None;
    }
    let f = v.as_f64()?;
    if f.is_finite() {
        Some(f)
    } else {
        None
    }
}

/// Build the history line of one job. `finish` and the cleanup of lost jobs use it.
#[allow(clippy::too_many_arguments)]
pub fn job_entry(
    req: &Request,
    box_name: Option<&str>,
    slots: usize,
    start: Option<f64>,
    end: Option<f64>,
    real_s: Option<i64>,
    rc: Option<i32>,
    reason: &str,
) -> Map<String, Value> {
    let mut m = Map::new();
    m.insert("id".to_string(), Value::String(req.id.clone()));
    m.insert("seq".to_string(), Value::from(req.seq));
    m.insert("agent".to_string(), Value::String(req.agent.clone()));
    m.insert("project".to_string(), Value::String(req.project.clone()));
    m.insert("label".to_string(), Value::String(req.label.clone()));
    m.insert("kind".to_string(), Value::String(req.kind.clone()));
    m.insert("slots".to_string(), Value::from(slots as u64));
    m.insert(
        "box".to_string(),
        box_name
            .map(|b| Value::String(b.to_string()))
            .unwrap_or(Value::Null),
    );
    m.insert("est_s".to_string(), Value::from(req.est_s));
    m.insert("hard_s".to_string(), Value::from(req.hard_s));
    m.insert(
        "start".to_string(),
        start
            .map(|t| Value::String(iso(t)))
            .unwrap_or(Value::Null),
    );
    m.insert(
        "end".to_string(),
        match end {
            Some(t) => Value::String(iso(t)),
            None => Value::String("lost".to_string()),
        },
    );
    m.insert(
        "real_s".to_string(),
        real_s.map(Value::from).unwrap_or(Value::Null),
    );
    m.insert("rc".to_string(), rc.map(Value::from).unwrap_or(Value::Null));
    m.insert("reason".to_string(), Value::String(reason.to_string()));
    m.insert("target".to_string(), req.target.to_json());
    m.insert("pinned".to_string(), Value::Bool(req.target.pinned()));
    m.insert("submitted".to_string(), Value::String(iso(req.submitted)));
    let wait_s = start
        .map(|s| Value::from(((s - req.submitted).round_ties_even() as i64).max(0)))
        .unwrap_or(Value::Null);
    m.insert("wait_s".to_string(), wait_s);
    m
}

/// Summary of the pinned share and the wait times of history entries.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PinSummary {
    pub with_data: usize,
    pub pinned: usize,
    pub median_wait_pinned_s: Option<f64>,
    pub median_wait_other_s: Option<f64>,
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

/// Calculate the pinned share and the median wait time of history entries.
pub fn pin_summary(entries: &[Map<String, Value>]) -> PinSummary {
    let mut with_data = 0usize;
    let mut pinned = 0usize;
    let mut pinned_waits: Vec<f64> = Vec::new();
    let mut other_waits: Vec<f64> = Vec::new();

    for entry in entries {
        let Some(is_pinned) = entry.get("pinned").and_then(Value::as_bool) else {
            continue;
        };
        with_data += 1;
        if is_pinned {
            pinned += 1;
            if let Some(w) = as_finite_number(entry.get("wait_s")) {
                pinned_waits.push(w);
            }
        } else if let Some(w) = as_finite_number(entry.get("wait_s")) {
            other_waits.push(w);
        }
    }

    PinSummary {
        with_data,
        pinned,
        median_wait_pinned_s: median(&mut pinned_waits),
        median_wait_other_s: median(&mut other_waits),
    }
}

/// Locked JSON Lines history log for finished jobs.
#[derive(Debug, Clone)]
pub struct History {
    pub state_dir: PathBuf,
    pub path: PathBuf,
    pub lock_path: PathBuf,
}

impl History {
    pub fn new(state_dir: &Path) -> Self {
        let _ = fs::create_dir_all(state_dir);
        Self {
            state_dir: state_dir.to_path_buf(),
            path: state_dir.join("history.jsonl"),
            lock_path: state_dir.join("history.lock"),
        }
    }

    /// Append one JSON object entry to history.jsonl under an exclusive flock.
    pub fn append(&self, entry: &Map<String, Value>) -> Result<(), String> {
        fs::create_dir_all(&self.state_dir)
            .map_err(|e| format!("cannot create {}: {e}", self.state_dir.display()))?;
        let line = serde_json::to_string(&Value::Object(entry.clone()))
            .map_err(|e| format!("cannot serialize history entry: {e}"))?
            + "\n";
        let _lock = FileLock::lock(&self.lock_path, true)
            .map_err(|e| format!("cannot lock {}: {e}", self.lock_path.display()))?;
        let mut fh = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .map_err(|e| format!("cannot open {}: {e}", self.path.display()))?;
        fh.write_all(line.as_bytes())
            .map_err(|e| format!("cannot write {}: {e}", self.path.display()))?;
        fh.sync_all()
            .map_err(|e| format!("cannot sync {}: {e}", self.path.display()))?;
        Ok(())
    }

    /// Read all valid JSON object lines from history.jsonl in file order.
    pub fn entries(&self) -> Vec<Map<String, Value>> {
        if !self.path.is_file() {
            return Vec::new();
        }
        let Ok(_lock) = FileLock::lock(&self.lock_path, false) else {
            return Vec::new();
        };
        let Ok(bytes) = fs::read(&self.path) else {
            return Vec::new();
        };
        let text = String::from_utf8_lossy(&bytes);
        let mut out = Vec::new();
        for raw_line in text.lines() {
            let stripped = raw_line.trim();
            if stripped.is_empty() {
                continue;
            }
            if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(stripped) {
                out.push(map);
            }
        }
        out
    }

    /// Return the largest integer seq in history.jsonl, or 0 if none.
    pub fn max_seq(&self) -> i64 {
        let mut best = 0i64;
        for entry in self.entries() {
            if let Some(val) = entry.get("seq") {
                if !val.is_boolean() {
                    if let Some(seq) = val.as_i64() {
                        if seq > best {
                            best = seq;
                        }
                    }
                }
            }
        }
        best
    }

    /// Return the median real_s/est_s ratio of the last n entries with label.
    pub fn ratio(&self, label: &str, n: usize) -> Option<f64> {
        if n == 0 {
            return None;
        }
        let mut ratios = Vec::new();
        for entry in self.entries() {
            if entry.get("label").and_then(Value::as_str) != Some(label) {
                continue;
            }
            let Some(est_s) = as_finite_number(entry.get("est_s")) else {
                continue;
            };
            let Some(real_s) = as_finite_number(entry.get("real_s")) else {
                continue;
            };
            if est_s > 0.0 {
                ratios.push(real_s / est_s);
            }
        }
        let start = ratios.len().saturating_sub(n);
        let mut recent: Vec<f64> = ratios[start..].to_vec();
        if recent.len() < 3 {
            return None;
        }
        recent.sort_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
        let mid = recent.len() / 2;
        if recent.len() % 2 == 1 {
            Some(recent[mid])
        } else {
            Some((recent[mid - 1] + recent[mid]) / 2.0)
        }
    }

    /// Return (est_s, real_s) of the last n successful jobs with this label, oldest first.
    /// A successful job has rc == 0, a finite est_s > 0, and a finite real_s >= 0.
    pub fn recent_ok(&self, label: &str, n: usize) -> Vec<(f64, f64)> {
        if n == 0 {
            return Vec::new();
        }
        let mut out = Vec::new();
        for entry in self.entries() {
            if entry.get("label").and_then(Value::as_str) != Some(label) {
                continue;
            }
            let Some(rc_val) = entry.get("rc") else {
                continue;
            };
            if rc_val.is_boolean() || rc_val.as_i64() != Some(0) {
                continue;
            }
            let Some(est_s) = as_finite_number(entry.get("est_s")) else {
                continue;
            };
            let Some(real_s) = as_finite_number(entry.get("real_s")) else {
                continue;
            };
            if est_s > 0.0 && real_s >= 0.0 {
                out.push((est_s, real_s));
            }
        }
        let start = out.len().saturating_sub(n);
        out[start..].to_vec()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering as AtomOrd};

    static SEQ: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn test_history_append_max_seq_and_ratio() {
        let dir = std::env::temp_dir().join(format!(
            "boxq-test-hist-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, AtomOrd::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        let h = History::new(&dir);
        assert_eq!(h.max_seq(), 0);
        assert_eq!(h.ratio("lbl", 5), None);

        for (seq, real_s) in [(1, 100), (2, 150), (3, 200), (4, 300)] {
            let mut m = Map::new();
            m.insert("seq".to_string(), Value::from(seq));
            m.insert("label".to_string(), Value::String("lbl".to_string()));
            m.insert("est_s".to_string(), Value::from(100));
            m.insert("real_s".to_string(), Value::from(real_s));
            h.append(&m).unwrap();
        }
        assert_eq!(h.max_seq(), 4);
        assert!((h.ratio("lbl", 5).unwrap() - 1.75).abs() < 1e-9);
        let _ = fs::remove_dir_all(&dir);
    }

    fn sample_request(target: crate::model::Target, submitted: f64) -> Request {
        Request {
            id: "q7".to_string(),
            seq: 7,
            agent: "agent-a".to_string(),
            project: "proj-a".to_string(),
            label: "build".to_string(),
            kind: "shared".to_string(),
            slots: 2,
            est_s: 300,
            hard_s: 600,
            target,
            prefer: None,
            allow_io: false,
            limit_free: false,
            settle_s: 0,
            pid: 1234,
            pid_start: 5678,
            cwd: "/tmp".to_string(),
            cmd: "true".to_string(),
            submitted,
            wait_until: None,
            heartbeat: submitted,
            priority: 0,
            round: 0,
            frozen: false,
            sub: 0,
            reserved_box: None,
            state: "running".to_string(),
            box_name: Some("worker-01".to_string()),
            started: None,
            extra: Map::new(),
        }
    }

    #[test]
    fn test_job_entry_finished_and_clamped_wait() {
        let target = crate::model::Target {
            boxes: Some(vec!["worker-01".to_string()]),
            cls: None,
            tags: vec![],
            need: crate::model::Need::default(),
            extra: Map::new(),
        };
        let submitted = 1_700_000_000.0;
        let start = submitted + 45.4;
        let end = start + 120.0;
        let req = sample_request(target.clone(), submitted);

        let entry = job_entry(
            &req,
            Some("worker-01"),
            2,
            Some(start),
            Some(end),
            Some(120),
            Some(0),
            "done",
        );

        assert_eq!(entry.get("id"), Some(&Value::String("q7".to_string())));
        assert_eq!(entry.get("seq"), Some(&Value::from(7)));
        assert_eq!(
            entry.get("agent"),
            Some(&Value::String("agent-a".to_string()))
        );
        assert_eq!(
            entry.get("project"),
            Some(&Value::String("proj-a".to_string()))
        );
        assert_eq!(
            entry.get("label"),
            Some(&Value::String("build".to_string()))
        );
        assert_eq!(
            entry.get("kind"),
            Some(&Value::String("shared".to_string()))
        );
        assert_eq!(entry.get("slots"), Some(&Value::from(2u64)));
        assert_eq!(
            entry.get("box"),
            Some(&Value::String("worker-01".to_string()))
        );
        assert_eq!(entry.get("est_s"), Some(&Value::from(300)));
        assert_eq!(entry.get("hard_s"), Some(&Value::from(600)));
        assert_eq!(entry.get("start"), Some(&Value::String(iso(start))));
        assert_eq!(entry.get("end"), Some(&Value::String(iso(end))));
        assert_eq!(entry.get("real_s"), Some(&Value::from(120)));
        assert_eq!(entry.get("rc"), Some(&Value::from(0)));
        assert_eq!(
            entry.get("reason"),
            Some(&Value::String("done".to_string()))
        );
        assert_eq!(entry.get("target"), Some(&target.to_json()));
        assert_eq!(entry.get("pinned"), Some(&Value::Bool(true)));
        assert_eq!(entry.get("submitted"), Some(&Value::String(iso(submitted))));
        assert_eq!(entry.get("wait_s"), Some(&Value::from(45)));

        // Clock skew before submit clamps wait_s to 0.
        let skewed = job_entry(
            &req,
            Some("worker-01"),
            1,
            Some(submitted - 10.0),
            Some(end),
            Some(130),
            Some(0),
            "done",
        );
        assert_eq!(skewed.get("wait_s"), Some(&Value::from(0)));
    }

    #[test]
    fn test_job_entry_lost_without_start() {
        let target = crate::model::Target {
            boxes: None,
            cls: Some("worker".to_string()),
            tags: vec![],
            need: crate::model::Need::default(),
            extra: Map::new(),
        };
        let submitted = 1_700_000_000.0;
        let req = sample_request(target.clone(), submitted);

        let entry = job_entry(&req, None, req.slots, None, None, None, None, "job process died");
        assert_eq!(entry.get("box"), Some(&Value::Null));
        assert_eq!(entry.get("start"), Some(&Value::Null));
        assert_eq!(entry.get("end"), Some(&Value::String("lost".to_string())));
        assert_eq!(entry.get("real_s"), Some(&Value::Null));
        assert_eq!(entry.get("rc"), Some(&Value::Null));
        assert_eq!(entry.get("wait_s"), Some(&Value::Null));
        assert_eq!(entry.get("target"), Some(&target.to_json()));
        assert_eq!(entry.get("pinned"), Some(&Value::Bool(false)));
        assert_eq!(entry.get("submitted"), Some(&Value::String(iso(submitted))));
    }

    #[test]
    fn test_job_entry_with_need_target() {
        let need = crate::model::Need {
            os: Some("linux".to_string()),
            mem_mb: Some(16_384),
            ..crate::model::Need::default()
        };
        let target = crate::model::Target {
            boxes: None,
            cls: None,
            tags: vec![],
            need,
            extra: Map::new(),
        };
        let submitted = 1_700_000_000.0;
        let req = sample_request(target, submitted);

        let entry = job_entry(
            &req,
            Some("worker-02"),
            1,
            Some(submitted + 5.0),
            Some(submitted + 65.0),
            Some(60),
            Some(0),
            "done",
        );
        let tgt = entry.get("target").and_then(Value::as_object).unwrap();
        let need_obj = tgt.get("need").and_then(Value::as_object).unwrap();
        assert_eq!(need_obj.get("os"), Some(&Value::String("linux".to_string())));
        assert_eq!(need_obj.get("mem_mb"), Some(&Value::from(16_384u64)));
        assert_eq!(entry.get("pinned"), Some(&Value::Bool(false)));
    }

    #[test]
    fn test_pin_summary_cases() {
        let mut old_entry = Map::new();
        old_entry.insert("id".to_string(), Value::String("q1".to_string()));
        assert_eq!(pin_summary(&[old_entry.clone()]), PinSummary::default());

        let make_new = |is_pinned: bool, wait_s: Option<i64>| -> Map<String, Value> {
            let mut m = Map::new();
            m.insert("pinned".to_string(), Value::Bool(is_pinned));
            m.insert(
                "wait_s".to_string(),
                wait_s.map(Value::from).unwrap_or(Value::Null),
            );
            m
        };

        // Mix of old entries, odd pinned waits (10, 30, 90), even other waits (20, 40),
        // and one pinned entry with null wait_s.
        let mixed = vec![
            old_entry,
            make_new(true, Some(90)),
            make_new(true, Some(10)),
            make_new(true, Some(30)),
            make_new(true, None),
            make_new(false, Some(40)),
            make_new(false, Some(20)),
        ];
        let summary = pin_summary(&mixed);
        assert_eq!(summary.with_data, 6);
        assert_eq!(summary.pinned, 4);
        assert_eq!(summary.median_wait_pinned_s, Some(30.0));
        assert_eq!(summary.median_wait_other_s, Some(30.0));

        // Even pinned count checks the mean of the two middle values.
        let even_pinned = vec![
            make_new(true, Some(10)),
            make_new(true, Some(20)),
            make_new(true, Some(40)),
            make_new(true, Some(100)),
        ];
        let even_summary = pin_summary(&even_pinned);
        assert_eq!(even_summary.with_data, 4);
        assert_eq!(even_summary.pinned, 4);
        assert_eq!(even_summary.median_wait_pinned_s, Some(30.0));
        assert_eq!(even_summary.median_wait_other_s, None);
    }

    #[test]
    fn test_recent_ok() {
        let dir = std::env::temp_dir().join(format!(
            "boxq-test-recent-ok-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, AtomOrd::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        let h = History::new(&dir);

        let add = |label: &str, est_s: Option<Value>, real_s: Option<Value>, rc: Option<Value>| {
            let mut m = Map::new();
            m.insert("label".to_string(), Value::String(label.to_string()));
            if let Some(v) = est_s {
                m.insert("est_s".to_string(), v);
            }
            if let Some(v) = real_s {
                m.insert("real_s".to_string(), v);
            }
            if let Some(v) = rc {
                m.insert("rc".to_string(), v);
            }
            h.append(&m).unwrap();
        };

        // Other label does not match.
        add("other", Some(Value::from(100)), Some(Value::from(50)), Some(Value::from(0)));
        // First valid entry for lbl.
        add("lbl", Some(Value::from(1000)), Some(Value::from(100)), Some(Value::from(0)));
        // Bad rc values and absent real_s do not count.
        add("lbl", Some(Value::from(1000)), Some(Value::from(150)), Some(Value::from(1)));
        add("lbl", Some(Value::from(1000)), Some(Value::from(160)), Some(Value::Null));
        add("lbl", Some(Value::from(1000)), Some(Value::from(170)), Some(Value::Bool(false)));
        add("lbl", Some(Value::from(1000)), None, Some(Value::from(0)));
        // Three more valid entries for lbl.
        add("lbl", Some(Value::from(1000)), Some(Value::from(200)), Some(Value::from(0)));
        add("lbl", Some(Value::from(1000)), Some(Value::from(300)), Some(Value::from(0)));
        add("lbl", Some(Value::from(2000)), Some(Value::from(400)), Some(Value::from(0)));

        assert_eq!(
            h.recent_ok("lbl", 3),
            vec![(1000.0, 200.0), (1000.0, 300.0), (2000.0, 400.0)]
        );
        assert_eq!(
            h.recent_ok("lbl", 10),
            vec![
                (1000.0, 100.0),
                (1000.0, 200.0),
                (1000.0, 300.0),
                (2000.0, 400.0),
            ]
        );
        assert!(h.recent_ok("lbl", 0).is_empty());

        let _ = fs::remove_dir_all(&dir);
    }
}
