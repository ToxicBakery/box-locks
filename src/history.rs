//! Append-only job history store in history.jsonl.

use std::cmp::Ordering;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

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
}
