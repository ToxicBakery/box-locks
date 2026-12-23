//! Box configuration and global queue configuration.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::clock::parse_iso;
use crate::duration::parse_duration;
use crate::errors::{BoxError, BoxResult, EX_USAGE};
use crate::model::{Need, Target};
pub use crate::model::size_text;

const VALID_MODES: &[&str] = &["shared", "exclusive-only", "drain", "hold", "off"];
const VALID_OS: &[&str] = &["linux", "darwin"];
const VALID_TRANSPORTS: &[&str] = &["ssh", "local"];
const VALID_COPY_TOOLS: &[&str] = &["rsync", "scp"];
const VALID_REQUIRE_EST: &[&str] = &["warn", "error"];
const VALID_LOCAL_GUARDS: &[&str] = &["off", "warn", "enforce"];

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Return the base home folder from BOX_HOME or HOME.
pub fn home_dir(env: &HashMap<String, String>) -> PathBuf {
    if let Some(raw) = env.get("BOX_HOME").filter(|s| !s.is_empty()) {
        return PathBuf::from(raw);
    }
    if let Some(raw) = env.get("HOME").filter(|s| !s.is_empty()) {
        return PathBuf::from(raw);
    }
    PathBuf::from(".")
}

/// Return the config folder from BOX_CONF_DIR or the default path.
pub fn conf_dir(env: &HashMap<String, String>) -> PathBuf {
    if let Some(raw) = env.get("BOX_CONF_DIR").filter(|s| !s.is_empty()) {
        return PathBuf::from(raw);
    }
    home_dir(env).join(".config").join("box-locks")
}

/// Return the state folder from BOX_STATE_DIR or the default path.
pub fn state_dir(env: &HashMap<String, String>) -> PathBuf {
    if let Some(raw) = env.get("BOX_STATE_DIR").filter(|s| !s.is_empty()) {
        return PathBuf::from(raw);
    }
    home_dir(env)
        .join(".local")
        .join("state")
        .join("box-locks")
}

pub fn strip_inline_comment(line: &str) -> &str {
    let bytes = line.as_bytes();
    for i in 0..bytes.len().saturating_sub(1) {
        if (bytes[i] == b' ' || bytes[i] == b'\t') && bytes[i + 1] == b'#' {
            return &line[..i];
        }
    }
    line
}

fn parse_kv_file(path: &Path) -> (HashMap<String, String>, Vec<String>) {
    let mut values = HashMap::new();
    let mut problems = Vec::new();
    let file_name = path
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    let text = match fs::read_to_string(path) {
        Ok(t) => t,
        Err(err) => {
            problems.push(format!("{file_name}: cannot read file: {err}"));
            return (values, problems);
        }
    };
    for (idx, raw_line) in text.lines().enumerate() {
        let lineno = idx + 1;
        let stripped = raw_line.trim();
        if stripped.is_empty() || stripped.starts_with('#') {
            continue;
        }
        let cleaned = strip_inline_comment(raw_line);
        let Some((raw_key, raw_val)) = cleaned.split_once('=') else {
            problems.push(format!("{file_name}:{lineno}: line has no '='"));
            continue;
        };
        let key = raw_key.trim();
        let val = raw_val.trim();
        if key.is_empty() {
            problems.push(format!("{file_name}:{lineno}: empty key"));
            continue;
        }
        values.insert(key.to_string(), val.to_string());
    }
    (values, problems)
}

fn split_list(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    for item in text.split(|c: char| c.is_whitespace() || c == ',') {
        if !item.is_empty() && !out.iter().any(|x| x == item) {
            out.push(item.to_string());
        }
    }
    out
}

fn parse_int(val: &str, minimum: i64) -> Result<i64, String> {
    let num: i64 = val.parse().map_err(|_| "bad int".to_string())?;
    if num < minimum {
        return Err(format!("value must be at least {minimum}"));
    }
    Ok(num)
}

fn parse_float(val: &str, minimum: f64, strict: bool) -> Result<f64, String> {
    let num: f64 = val.parse().map_err(|_| "bad float".to_string())?;
    if !num.is_finite() {
        return Err("value must be finite".to_string());
    }
    if strict && num <= minimum {
        return Err(format!("value must be greater than {minimum}"));
    }
    if !strict && num < minimum {
        return Err(format!("value must be at least {minimum}"));
    }
    Ok(num)
}

fn parse_pos_duration(val: &str, minimum: i64) -> Result<i64, String> {
    let sec = parse_duration(val, 's', false)?
        .ok_or_else(|| "duration must be finite".to_string())?;
    if sec < minimum {
        return Err(format!("duration must be at least {minimum}s"));
    }
    Ok(sec)
}

fn parse_bool(val: &str) -> Result<bool, String> {
    match val.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" => Ok(true),
        "0" | "false" | "no" => Ok(false),
        _ => Err(format!("bad boolean value '{val}'")),
    }
}

fn parse_light_rate(val: &str) -> Result<Option<(usize, i64)>, String> {
    let low = val.trim().to_ascii_lowercase();
    if matches!(low.as_str(), "0" | "off" | "none") {
        return Ok(None);
    }
    let parts: Vec<&str> = val.split('/').collect();
    if parts.len() != 2 {
        return Err(format!("bad light_rate value '{val}'"));
    }
    let count = parse_int(parts[0].trim(), 1)? as usize;
    let window = parse_pos_duration(parts[1], 1)?;
    Ok(Some((count, window)))
}

fn valid_cpu_spec(spec: &str) -> bool {
    if spec.is_empty() {
        return false;
    }
    for part in spec.split(',') {
        if part.is_empty() {
            return false;
        }
        if let Some((lo_s, hi_s)) = part.split_once('-') {
            if lo_s.is_empty()
                || hi_s.is_empty()
                || !lo_s.bytes().all(|b| b.is_ascii_digit())
                || !hi_s.bytes().all(|b| b.is_ascii_digit())
            {
                return false;
            }
            let Ok(lo) = lo_s.parse::<u32>() else {
                return false;
            };
            let Ok(hi) = hi_s.parse::<u32>() else {
                return false;
            };
            if lo > hi {
                return false;
            }
        } else if !part.bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
    }
    true
}

fn valid_cpu_quota(spec: &str) -> bool {
    if spec == "infinity" {
        return true;
    }
    let Some(num) = spec.strip_suffix('%') else {
        return false;
    };
    !num.is_empty()
        && !num.starts_with('0')
        && num.bytes().all(|b| b.is_ascii_digit())
}

fn valid_slice_name(spec: &str) -> bool {
    let Some(stem) = spec.strip_suffix(".slice") else {
        return false;
    };
    !stem.is_empty()
        && stem
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'@' | b'-'))
}

pub fn valid_abs_dir(spec: &str) -> bool {
    !spec.is_empty()
        && spec.starts_with('/')
        && !spec.contains('\0')
        && !spec.contains('\n')
        && !spec.contains('\r')
}

/// Return the canonical arch name, or None for an unknown name.
pub fn normalize_arch(text: &str) -> Option<&'static str> {
    match text.trim().to_ascii_lowercase().as_str() {
        "x86_64" | "amd64" => Some("x86_64"),
        "arm64" | "aarch64" => Some("arm64"),
        _ => None,
    }
}

/// Parse a size: a positive integer with an optional unit g, gb, m, or mb (ignore case). A bare number is GB.
/// Return the size in MB.
pub fn parse_size_mb(text: &str) -> Result<u64, String> {
    let low = text.trim().to_ascii_lowercase();
    if low.is_empty() {
        return Err(format!("bad size '{text}'"));
    }
    let (digits, mult) = if let Some(n) = low.strip_suffix("gb") {
        (n, 1024u64)
    } else if let Some(n) = low.strip_suffix('g') {
        (n, 1024u64)
    } else if let Some(n) = low.strip_suffix("mb") {
        (n, 1u64)
    } else if let Some(n) = low.strip_suffix('m') {
        (n, 1u64)
    } else {
        (low.as_str(), 1024u64)
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("bad size '{text}'"));
    }
    let num: u64 = digits.parse().map_err(|_| format!("bad size '{text}'"))?;
    if num == 0 {
        return Err(format!("bad size '{text}'"));
    }
    num.checked_mul(mult)
        .ok_or_else(|| format!("bad size '{text}'"))
}

/// One GPU of a box. The list order gives the GPU number, from 0.
#[derive(Debug, Clone, PartialEq)]
pub struct GpuInfo {
    pub kind: String,
    pub mem_mb: Option<u64>,
}

pub const VALID_GPU_TYPES: &[&str] = &["amd", "nvidia", "intel", "apple"];

/// Parse the value of the gpus key. "none" gives an empty list.
pub fn parse_gpus(text: &str) -> Result<Vec<GpuInfo>, String> {
    let trimmed = text.trim();
    if trimmed.eq_ignore_ascii_case("none") {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for raw_item in text.split(',') {
        let item = raw_item.trim();
        if item.is_empty() {
            return Err("empty GPU item".to_string());
        }
        let (raw_type, raw_size) = match item.split_once(':') {
            Some((t, s)) => (t.trim(), Some(s.trim())),
            None => (item, None),
        };
        let kind = raw_type.to_ascii_lowercase();
        if kind == "none" {
            return Err("'none' is valid only alone".to_string());
        }
        if !VALID_GPU_TYPES.contains(&kind.as_str()) {
            return Err(format!(
                "unknown GPU type '{raw_type}' (use amd, nvidia, intel, or apple)"
            ));
        }
        let mem_mb = match raw_size {
            None => None,
            Some(s) => Some(
                parse_size_mb(s)
                    .map_err(|_| format!("bad GPU size '{s}' (for example 16g)"))?,
            ),
        };
        out.push(GpuInfo { kind, mem_mb });
    }
    Ok(out)
}

/// Configuration of one compute box.
#[derive(Debug, Clone, PartialEq)]
pub struct BoxConfig {
    pub name: String,
    pub ssh: String,
    pub hosts: Vec<String>,
    pub cls: String,
    pub tags: Vec<String>,
    pub slots: usize,
    pub mode: String,
    pub mode_until: Option<f64>,
    pub mode_note: String,
    pub os: String,
    pub arch: String,
    pub threads: Option<usize>,
    pub mem_gb: Option<u64>,
    pub slot_threads: Option<usize>,
    pub slot_mem_gb: Option<u64>,
    pub gpus: Option<Vec<GpuInfo>>,
    pub perf_epoch: String,
    pub light_max: usize,
    pub light_rate_count: Option<usize>,
    pub light_rate_window: Option<i64>,
    pub light_rate_disabled: bool,
    pub max_est_shared: i64,
    pub max_est_exclusive: i64,
    pub max_slots_per_agent: Option<usize>,
    pub max_queued_per_agent: Option<usize>,
    pub max_exclusive_per_agent: Option<usize>,
    pub transport: String,
    pub copy_tool: String,
    pub preserve_cwd: bool,
    pub cgroup_slice: String,
    pub slot_cpus: Vec<String>,
    pub slot_cpu_quota: String,
    pub light_cpus: String,
    pub light_cpu_quota: String,
    pub hostpulse_data_dir: String,
    pub hostpulse_disabled: bool,
    pub path: Option<PathBuf>,
    pub problems: Vec<String>,
    pub extra: BTreeMap<String, String>,
}

impl BoxConfig {
    pub fn default_for(name: impl Into<String>) -> Self {
        let n = name.into();
        Self {
            ssh: n.clone(),
            hosts: vec![n.clone()],
            cls: n.clone(),
            name: n,
            tags: Vec::new(),
            slots: 2,
            mode: "off".to_string(),
            mode_until: None,
            mode_note: String::new(),
            os: "linux".to_string(),
            arch: String::new(),
            threads: None,
            mem_gb: None,
            slot_threads: None,
            slot_mem_gb: None,
            gpus: None,
            perf_epoch: String::new(),
            light_max: 3,
            light_rate_count: None,
            light_rate_window: None,
            light_rate_disabled: false,
            max_est_shared: 43_200,
            max_est_exclusive: 10_800,
            max_slots_per_agent: None,
            max_queued_per_agent: None,
            max_exclusive_per_agent: None,
            transport: "ssh".to_string(),
            copy_tool: "rsync".to_string(),
            preserve_cwd: false,
            cgroup_slice: String::new(),
            slot_cpus: Vec::new(),
            slot_cpu_quota: String::new(),
            light_cpus: String::new(),
            light_cpu_quota: String::new(),
            hostpulse_data_dir: String::new(),
            hostpulse_disabled: false,
            path: None,
            problems: Vec::new(),
            extra: BTreeMap::new(),
        }
    }

    /// Return the maximum estimate in seconds for the given job kind.
    pub fn max_est(&self, kind: &str) -> Result<i64, String> {
        match kind {
            "shared" => Ok(self.max_est_shared),
            "exclusive" => Ok(self.max_est_exclusive),
            _ => Err(format!("unknown job kind: '{kind}'")),
        }
    }

    /// Return (count, window_s) for light jobs on this box, or None when disabled.
    pub fn effective_light_rate(&self, qconf: &QueueConfig) -> Option<(usize, i64)> {
        if self.light_rate_disabled {
            return None;
        }
        if let (Some(c), Some(w)) = (self.light_rate_count, self.light_rate_window) {
            return Some((c, w));
        }
        Some((qconf.light_rate_count, qconf.light_rate_window))
    }

    pub fn effective_max_slots(&self, qconf: &QueueConfig) -> usize {
        self.max_slots_per_agent
            .unwrap_or(qconf.max_slots_per_agent)
    }

    pub fn effective_max_queued(&self, qconf: &QueueConfig) -> usize {
        self.max_queued_per_agent
            .unwrap_or(qconf.max_queued_per_agent)
    }

    pub fn effective_max_exclusive(&self, qconf: &QueueConfig) -> usize {
        self.max_exclusive_per_agent
            .unwrap_or(qconf.max_exclusive_per_agent)
    }

    /// Return the target hostpulse data folder for this box, or None when disabled.
    pub fn effective_hostpulse_data_dir<'a>(&'a self, qconf: &'a QueueConfig) -> Option<&'a str> {
        if self.hostpulse_disabled {
            return None;
        }
        if !self.hostpulse_data_dir.is_empty() {
            return Some(&self.hostpulse_data_dir);
        }
        if !qconf.hostpulse_data_dir.is_empty() {
            return Some(&qconf.hostpulse_data_dir);
        }
        None
    }

    /// Return the thread share of `held` slots, or None when `threads` is not set.
    /// Value: max(1, threads * min(held, slots) / slots).
    pub fn thread_share(&self, held: usize) -> Option<usize> {
        let total = self.threads?;
        let clamped = held.min(self.slots);
        total
            .saturating_mul(clamped)
            .checked_div(self.slots)
            .map(|n| n.max(1))
    }

    /// Return the threads for one slot: `slot_threads`, else `thread_share(1)`.
    pub fn effective_slot_threads(&self) -> Option<usize> {
        self.slot_threads.or_else(|| self.thread_share(1))
    }

    /// Return the memory for one slot in GB: `slot_mem_gb`, else `mem_gb / slots` (rounded down).
    pub fn effective_slot_mem_gb(&self) -> Option<u64> {
        if let Some(m) = self.slot_mem_gb {
            return Some(m);
        }
        self.mem_gb?.checked_div(self.slots as u64)
    }

    /// Return the threads of the full box: `threads`, else `slot_threads * slots`.
    pub fn total_threads(&self) -> Option<usize> {
        self.threads
            .or_else(|| self.slot_threads.map(|t| t.saturating_mul(self.slots)))
    }

    /// Return the memory of the full box in GB: `mem_gb`, else `slot_mem_gb * slots`.
    pub fn total_mem_gb(&self) -> Option<u64> {
        self.mem_gb.or_else(|| {
            self.slot_mem_gb
                .map(|m| m.saturating_mul(self.slots as u64))
        })
    }

    /// Return the short text of the GPUs of the box, or None when gpus is not set.
    pub fn gpus_text(&self) -> Option<String> {
        let list = self.gpus.as_ref()?;
        if list.is_empty() {
            return Some("none".to_string());
        }
        let items: Vec<String> = list
            .iter()
            .map(|g| match g.mem_mb {
                Some(mb) => format!("{}:{}", g.kind, size_text(mb)),
                None => g.kind.clone(),
            })
            .collect();
        Some(items.join(","))
    }

    /// Return one line of facts for people and agents.
    pub fn facts_text(&self) -> String {
        let mut parts = vec![format!("os={}", self.os)];
        if !self.arch.is_empty() {
            parts.push(format!("arch={}", self.arch));
        }
        if let Some(mem) = self.total_mem_gb() {
            parts.push(format!("mem={mem}G"));
        }
        match (self.effective_slot_threads(), self.effective_slot_mem_gb()) {
            (Some(t), Some(m)) => parts.push(format!("slot={t}t/{m}G")),
            (Some(t), None) => parts.push(format!("slot={t}t")),
            (None, Some(m)) => parts.push(format!("slot={m}G")),
            (None, None) => {}
        }
        if self.gpus.as_ref().is_some_and(|list| !list.is_empty()) {
            if let Some(text) = self.gpus_text() {
                parts.push(format!("gpus={text}"));
            }
        }
        parts.join(" ")
    }
}

/// Global queue configuration from queue.conf.
#[derive(Debug, Clone, PartialEq)]
pub struct QueueConfig {
    pub grace_factor: f64,
    pub grace_min: i64,
    pub freeze_window: i64,
    pub overrun_step: f64,
    pub overrun_min: i64,
    pub stop_margin: i64,
    pub require_est: String,
    pub local_guard: String,
    pub local_box: String,
    pub owner_commands: Vec<String>,
    pub local_guard_exempt: Vec<String>,
    pub local_guard_eval_exempt: Vec<String>,
    pub default_est_shared: i64,
    pub default_est_exclusive: i64,
    pub max_slots_per_agent: usize,
    pub max_queued_per_agent: usize,
    pub max_exclusive_per_agent: usize,
    pub heartbeat_timeout: i64,
    pub light_timeout: i64,
    pub light_rate_count: usize,
    pub light_rate_window: i64,
    pub copy_timeout: i64,
    pub copy_max: usize,
    pub tombstone_keep: i64,
    pub hostpulse_data_dir: String,
    pub pin_hint: bool,
    pub pin_hint_min: i64,
    pub est_hint_low: f64,
    pub extra: BTreeMap<String, String>,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            grace_factor: 0.25,
            grace_min: 600,
            freeze_window: 900,
            overrun_step: 0.10,
            overrun_min: 120,
            stop_margin: 95,
            require_est: "warn".to_string(),
            local_guard: "off".to_string(),
            local_box: String::new(),
            owner_commands: Vec::new(),
            local_guard_exempt: Vec::new(),
            local_guard_eval_exempt: Vec::new(),
            default_est_shared: 3600,
            default_est_exclusive: 3600,
            max_slots_per_agent: 2,
            max_queued_per_agent: 4,
            max_exclusive_per_agent: 1,
            heartbeat_timeout: 60,
            light_timeout: 60,
            light_rate_count: 20,
            light_rate_window: 600,
            copy_timeout: 1800,
            copy_max: 2,
            tombstone_keep: 3600,
            hostpulse_data_dir: String::new(),
            pin_hint: true,
            pin_hint_min: 300,
            est_hint_low: 0.5,
            extra: BTreeMap::new(),
        }
    }
}

impl QueueConfig {
    /// Return the hard limit in seconds for est_s, with round-half-to-even grace.
    pub fn hard_s(&self, est_s: i64) -> i64 {
        let pct = ((est_s as f64) * self.grace_factor).round_ties_even() as i64;
        est_s + pct.max(self.grace_min)
    }
}

fn load_one_box(path: &Path) -> BoxConfig {
    let name = path
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    let (kv, mut problems) = parse_kv_file(path);

    let mut transport = "ssh".to_string();
    if let Some(v) = kv.get("transport") {
        if VALID_TRANSPORTS.contains(&v.as_str()) {
            transport = v.clone();
        } else {
            problems.push(format!("{name}: unknown transport '{v}'"));
        }
    }

    let ssh = match kv.get("ssh").map(String::as_str) {
        Some(v) if !v.is_empty() => v.to_string(),
        _ => {
            if transport == "ssh" {
                problems.push(format!("{name}: ssh key is absent"));
                name.clone()
            } else {
                String::new()
            }
        }
    };

    let hosts = match kv.get("hosts") {
        Some(v) => split_list(v),
        None => {
            if ssh.is_empty() || ssh == name {
                vec![name.clone()]
            } else {
                vec![ssh.clone(), name.clone()]
            }
        }
    };

    let mut cls = name.clone();
    if let Some(v) = kv.get("class").filter(|s| !s.is_empty()) {
        if v.chars().any(char::is_whitespace) {
            problems.push(format!("{name}: bad class value '{v}'"));
        } else {
            cls = v.clone();
        }
    }

    let tags = kv.get("tags").map(|v| split_list(v)).unwrap_or_default();

    let mut slots = 2usize;
    if let Some(v) = kv.get("slots") {
        match parse_int(v, 1) {
            Ok(n) => slots = n as usize,
            Err(_) => problems.push(format!("{name}: bad slots value '{v}'")),
        }
    }

    let mut mode = "off".to_string();
    if let Some(v) = kv.get("mode") {
        if VALID_MODES.contains(&v.as_str()) {
            mode = v.clone();
        } else {
            problems.push(format!("{name}: unknown mode '{v}'"));
        }
    }

    let mut mode_until = None;
    if let Some(v) = kv.get("mode_until").filter(|s| !s.is_empty()) {
        match parse_iso(v) {
            Ok(ts) => mode_until = Some(ts),
            Err(_) => problems.push(format!("{name}: bad mode_until value '{v}'")),
        }
    }

    let mode_note = kv.get("mode_note").cloned().unwrap_or_default();

    let mut box_os = "linux".to_string();
    if let Some(v) = kv.get("os") {
        if VALID_OS.contains(&v.as_str()) {
            box_os = v.clone();
        } else {
            problems.push(format!("{name}: unknown os '{v}'"));
        }
    }

    let mut arch = String::new();
    if let Some(v) = kv.get("arch").filter(|s| !s.is_empty()) {
        if let Some(canon) = normalize_arch(v) {
            arch = canon.to_string();
        } else {
            problems.push(format!("{name}: unknown arch '{v}'"));
        }
    }

    let mut threads = None;
    if let Some(v) = kv.get("threads").filter(|s| !s.is_empty()) {
        match parse_int(v, 1) {
            Ok(n) => threads = Some(n as usize),
            Err(_) => problems.push(format!("{name}: bad threads value '{v}'")),
        }
    }

    let mut mem_gb = None;
    if let Some(v) = kv.get("mem_gb").filter(|s| !s.is_empty()) {
        match parse_int(v, 1) {
            Ok(n) => mem_gb = Some(n as u64),
            Err(_) => problems.push(format!("{name}: bad mem_gb value '{v}'")),
        }
    }

    let mut slot_threads = None;
    if let Some(v) = kv.get("slot_threads").filter(|s| !s.is_empty()) {
        match parse_int(v, 1) {
            Ok(n) => slot_threads = Some(n as usize),
            Err(_) => problems.push(format!("{name}: bad slot_threads value '{v}'")),
        }
    }

    let mut slot_mem_gb = None;
    if let Some(v) = kv.get("slot_mem_gb").filter(|s| !s.is_empty()) {
        match parse_int(v, 1) {
            Ok(n) => slot_mem_gb = Some(n as u64),
            Err(_) => problems.push(format!("{name}: bad slot_mem_gb value '{v}'")),
        }
    }

    let mut gpus = None;
    if let Some(v) = kv.get("gpus").filter(|s| !s.is_empty()) {
        match parse_gpus(v) {
            Ok(list) => gpus = Some(list),
            Err(err) => problems.push(format!("{name}: bad gpus value '{v}': {err}")),
        }
    }

    let perf_epoch = kv.get("perf_epoch").cloned().unwrap_or_default();

    let mut light_max = 3usize;
    if let Some(v) = kv.get("light_max") {
        match parse_int(v, 0) {
            Ok(n) => light_max = n as usize,
            Err(_) => problems.push(format!("{name}: bad light_max value '{v}'")),
        }
    }

    let mut light_rate_count = None;
    let mut light_rate_window = None;
    let mut light_rate_disabled = false;
    if let Some(v) = kv.get("light_rate").filter(|s| !s.is_empty()) {
        match parse_light_rate(v) {
            Ok(None) => light_rate_disabled = true,
            Ok(Some((c, w))) => {
                light_rate_count = Some(c);
                light_rate_window = Some(w);
            }
            Err(_) => problems.push(format!("{name}: bad light_rate value '{v}'")),
        }
    }

    let mut max_est_shared = 43_200i64;
    if let Some(v) = kv.get("max_est_shared") {
        match parse_pos_duration(v, 1) {
            Ok(s) => max_est_shared = s,
            Err(_) => problems.push(format!("{name}: bad max_est_shared value '{v}'")),
        }
    }

    let mut max_est_exclusive = 10_800i64;
    if let Some(v) = kv.get("max_est_exclusive") {
        match parse_pos_duration(v, 1) {
            Ok(s) => max_est_exclusive = s,
            Err(_) => problems.push(format!("{name}: bad max_est_exclusive value '{v}'")),
        }
    }

    let mut max_slots_per_agent = None;
    if let Some(v) = kv.get("max_slots_per_agent").filter(|s| !s.is_empty()) {
        match parse_int(v, 1) {
            Ok(n) => max_slots_per_agent = Some(n as usize),
            Err(_) => problems.push(format!("{name}: bad max_slots_per_agent value '{v}'")),
        }
    }

    let mut max_queued_per_agent = None;
    if let Some(v) = kv.get("max_queued_per_agent").filter(|s| !s.is_empty()) {
        match parse_int(v, 1) {
            Ok(n) => max_queued_per_agent = Some(n as usize),
            Err(_) => problems.push(format!("{name}: bad max_queued_per_agent value '{v}'")),
        }
    }

    let mut max_exclusive_per_agent = None;
    if let Some(v) = kv.get("max_exclusive_per_agent").filter(|s| !s.is_empty()) {
        match parse_int(v, 1) {
            Ok(n) => max_exclusive_per_agent = Some(n as usize),
            Err(_) => problems.push(format!("{name}: bad max_exclusive_per_agent value '{v}'")),
        }
    }

    let mut copy_tool = "rsync".to_string();
    if let Some(v) = kv.get("copy_tool") {
        if VALID_COPY_TOOLS.contains(&v.as_str()) {
            copy_tool = v.clone();
        } else {
            problems.push(format!("{name}: unknown copy_tool '{v}'"));
        }
    }

    let mut preserve_cwd = false;
    if let Some(v) = kv.get("preserve_cwd").filter(|s| !s.is_empty()) {
        match parse_bool(v) {
            Ok(b) => preserve_cwd = b,
            Err(_) => problems.push(format!("{name}: bad preserve_cwd value '{v}'")),
        }
    }

    let mut cgroup_slice = String::new();
    if let Some(v) = kv.get("cgroup_slice").filter(|s| !s.is_empty()) {
        let raw_slice = v.trim();
        if valid_slice_name(raw_slice) {
            cgroup_slice = raw_slice.to_string();
        } else {
            problems.push(format!("{name}: bad cgroup_slice value '{raw_slice}'"));
        }
    }

    let mut slot_cpus = Vec::new();
    if let Some(v) = kv.get("slot_cpus").filter(|s| !s.is_empty()) {
        let parts: Vec<String> = v.split(';').map(|s| s.trim().to_string()).collect();
        if parts.is_empty() || parts.iter().any(|item| !valid_cpu_spec(item)) {
            problems.push(format!("{name}: bad slot_cpus value '{v}'"));
        } else {
            slot_cpus = parts;
        }
    }

    let mut slot_cpu_quota = String::new();
    if let Some(v) = kv.get("slot_cpu_quota").filter(|s| !s.is_empty()) {
        let raw_q = v.trim();
        if valid_cpu_quota(raw_q) {
            slot_cpu_quota = raw_q.to_string();
        } else {
            problems.push(format!("{name}: bad slot_cpu_quota value '{raw_q}'"));
        }
    }

    let mut light_cpus = String::new();
    if let Some(v) = kv.get("light_cpus").filter(|s| !s.is_empty()) {
        let raw_lc = v.trim();
        if valid_cpu_spec(raw_lc) {
            light_cpus = raw_lc.to_string();
        } else {
            problems.push(format!("{name}: bad light_cpus value '{raw_lc}'"));
        }
    }

    let mut light_cpu_quota = String::new();
    if let Some(v) = kv.get("light_cpu_quota").filter(|s| !s.is_empty()) {
        let raw_lq = v.trim();
        if valid_cpu_quota(raw_lq) {
            light_cpu_quota = raw_lq.to_string();
        } else {
            problems.push(format!("{name}: bad light_cpu_quota value '{raw_lq}'"));
        }
    }

    let mut hostpulse_data_dir = String::new();
    let mut hostpulse_disabled = false;
    if let Some(v) = kv.get("hostpulse_data_dir").filter(|s| !s.is_empty()) {
        let raw_hp = v.trim();
        let low = raw_hp.to_ascii_lowercase();
        if matches!(low.as_str(), "off" | "none") {
            hostpulse_disabled = true;
        } else if valid_abs_dir(raw_hp) {
            hostpulse_data_dir = raw_hp.to_string();
        } else {
            problems.push(format!("{name}: bad hostpulse_data_dir value '{raw_hp}'"));
        }
    }

    const KNOWN_KEYS: &[&str] = &[
        "ssh",
        "hosts",
        "class",
        "tags",
        "slots",
        "mode",
        "mode_until",
        "mode_note",
        "os",
        "arch",
        "threads",
        "mem_gb",
        "slot_threads",
        "slot_mem_gb",
        "gpus",
        "perf_epoch",
        "light_max",
        "light_rate",
        "max_est_shared",
        "max_est_exclusive",
        "max_slots_per_agent",
        "max_queued_per_agent",
        "max_exclusive_per_agent",
        "transport",
        "copy_tool",
        "preserve_cwd",
        "cgroup_slice",
        "slot_cpus",
        "slot_cpu_quota",
        "light_cpus",
        "light_cpu_quota",
        "hostpulse_data_dir",
    ];

    let mut extra = BTreeMap::new();
    for (k, v) in kv {
        if !KNOWN_KEYS.contains(&k.as_str()) {
            extra.insert(k, v);
        }
    }

    BoxConfig {
        name,
        ssh,
        hosts,
        cls,
        tags,
        slots,
        mode,
        mode_until,
        mode_note,
        os: box_os,
        arch,
        threads,
        mem_gb,
        slot_threads,
        slot_mem_gb,
        gpus,
        perf_epoch,
        light_max,
        light_rate_count,
        light_rate_window,
        light_rate_disabled,
        max_est_shared,
        max_est_exclusive,
        max_slots_per_agent,
        max_queued_per_agent,
        max_exclusive_per_agent,
        transport,
        copy_tool,
        preserve_cwd,
        cgroup_slice,
        slot_cpus,
        slot_cpu_quota,
        light_cpus,
        light_cpu_quota,
        hostpulse_data_dir,
        hostpulse_disabled,
        path: Some(path.to_path_buf()),
        problems,
        extra,
    }
}

/// Load all box config files from conf_dir, sorted by box name.
pub fn load_boxes(conf_dir: &Path) -> BTreeMap<String, BoxConfig> {
    let mut out = BTreeMap::new();
    let Ok(entries) = fs::read_dir(conf_dir) else {
        return out;
    };
    let mut paths: Vec<PathBuf> = Vec::new();
    for entry in entries.flatten() {
        let p = entry.path();
        if !p.is_file() {
            continue;
        }
        let Some(fname) = p.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if fname.ends_with(".conf") && fname != "queue.conf" {
            paths.push(p);
        }
    }
    paths.sort();
    for path in paths {
        let cfg = load_one_box(&path);
        out.insert(cfg.name.clone(), cfg);
    }
    out
}

fn warn_queue(message: &str) {
    eprintln!("box: queue.conf: {message}");
}

/// Load queue.conf from conf_dir, or return the default QueueConfig.
pub fn load_queue_config(conf_dir: &Path) -> QueueConfig {
    let path = conf_dir.join("queue.conf");
    let mut cfg = QueueConfig::default();
    if !path.is_file() {
        return cfg;
    }

    let (kv, problems) = parse_kv_file(&path);
    for problem in problems {
        warn_queue(&problem);
    }

    if let Some(v) = kv.get("grace_factor") {
        match parse_float(v, 0.0, false) {
            Ok(f) => cfg.grace_factor = f,
            Err(_) => warn_queue(&format!("bad grace_factor value '{v}'")),
        }
    }
    if let Some(v) = kv.get("overrun_step") {
        match parse_float(v, 0.0, true) {
            Ok(f) => cfg.overrun_step = f,
            Err(_) => warn_queue(&format!("bad overrun_step value '{v}'")),
        }
    }

    type DurTarget = (&'static str, i64, fn(&mut QueueConfig, i64));
    let dur_targets: [DurTarget; 11] = [
        ("grace_min", 0, |c, x| c.grace_min = x),
        ("freeze_window", 0, |c, x| c.freeze_window = x),
        ("overrun_min", 1, |c, x| c.overrun_min = x),
        ("stop_margin", 0, |c, x| c.stop_margin = x),
        ("default_est_shared", 1, |c, x| c.default_est_shared = x),
        ("default_est_exclusive", 1, |c, x| c.default_est_exclusive = x),
        ("heartbeat_timeout", 1, |c, x| c.heartbeat_timeout = x),
        ("light_timeout", 1, |c, x| c.light_timeout = x),
        ("copy_timeout", 1, |c, x| c.copy_timeout = x),
        ("tombstone_keep", 0, |c, x| c.tombstone_keep = x),
        ("pin_hint_min", 0, |c, x| c.pin_hint_min = x),
    ];
    for (key, min_val, setter) in dur_targets {
        if let Some(v) = kv.get(key) {
            match parse_pos_duration(v, min_val) {
                Ok(sec) => setter(&mut cfg, sec),
                Err(_) => warn_queue(&format!("bad {key} value '{v}'")),
            }
        }
    }

    type IntTarget = (&'static str, i64, fn(&mut QueueConfig, usize));
    let int_targets: [IntTarget; 4] = [
        ("max_slots_per_agent", 1, |c, x| c.max_slots_per_agent = x),
        ("max_queued_per_agent", 1, |c, x| c.max_queued_per_agent = x),
        ("max_exclusive_per_agent", 1, |c, x| c.max_exclusive_per_agent = x),
        ("copy_max", 1, |c, x| c.copy_max = x),
    ];
    for (key, min_val, setter) in int_targets {
        if let Some(v) = kv.get(key) {
            match parse_int(v, min_val) {
                Ok(n) => setter(&mut cfg, n as usize),
                Err(_) => warn_queue(&format!("bad {key} value '{v}'")),
            }
        }
    }

    if let Some(v) = kv.get("require_est") {
        if VALID_REQUIRE_EST.contains(&v.as_str()) {
            cfg.require_est = v.clone();
        } else {
            warn_queue(&format!("unknown require_est value '{v}'"));
        }
    }

    if let Some(v) = kv.get("local_guard") {
        if VALID_LOCAL_GUARDS.contains(&v.as_str()) {
            cfg.local_guard = v.clone();
        } else {
            warn_queue(&format!("unknown local_guard value '{v}'"));
        }
    }

    if let Some(v) = kv.get("local_box").filter(|s| !s.is_empty()) {
        if v.chars().any(char::is_whitespace) {
            warn_queue(&format!("bad local_box value '{v}'"));
        } else {
            cfg.local_box = v.clone();
        }
    }

    if let Some(v) = kv.get("owner_commands") {
        cfg.owner_commands = split_list(v);
    }

    if let Some(v) = kv.get("local_guard_exempt") {
        cfg.local_guard_exempt = split_list(v);
    }

    if let Some(v) = kv.get("local_guard_eval_exempt") {
        cfg.local_guard_eval_exempt = split_list(v);
    }

    if let Some(v) = kv.get("light_rate") {
        let parts: Vec<&str> = v.split('/').collect();
        if parts.len() != 2 {
            warn_queue(&format!("bad light_rate value '{v}'"));
        } else {
            match (parse_int(parts[0].trim(), 1), parse_pos_duration(parts[1], 1)) {
                (Ok(count), Ok(win)) => {
                    cfg.light_rate_count = count as usize;
                    cfg.light_rate_window = win;
                }
                _ => warn_queue(&format!("bad light_rate value '{v}'")),
            }
        }
    }

    if let Some(v) = kv.get("hostpulse_data_dir").filter(|s| !s.is_empty()) {
        let raw_hp = v.trim();
        let low = raw_hp.to_ascii_lowercase();
        if matches!(low.as_str(), "off" | "none") {
            cfg.hostpulse_data_dir.clear();
        } else if valid_abs_dir(raw_hp) {
            cfg.hostpulse_data_dir = raw_hp.to_string();
        } else {
            warn_queue(&format!("bad hostpulse_data_dir value '{raw_hp}'"));
        }
    }

    if let Some(v) = kv.get("pin_hint") {
        match v.as_str() {
            "on" => cfg.pin_hint = true,
            "off" => cfg.pin_hint = false,
            _ => warn_queue(&format!("unknown pin_hint value '{v}'")),
        }
    }

    if let Some(v) = kv.get("est_hint_low") {
        match parse_float(v, 0.0, false) {
            Ok(f) if f < 1.0 => cfg.est_hint_low = f,
            _ => warn_queue(&format!("bad est_hint_low value '{v}'")),
        }
    }

    const KNOWN_QKEYS: &[&str] = &[
        "grace_factor",
        "grace_min",
        "freeze_window",
        "overrun_step",
        "overrun_min",
        "stop_margin",
        "require_est",
        "local_guard",
        "local_box",
        "owner_commands",
        "local_guard_exempt",
        "local_guard_eval_exempt",
        "default_est_shared",
        "default_est_exclusive",
        "max_slots_per_agent",
        "max_queued_per_agent",
        "max_exclusive_per_agent",
        "heartbeat_timeout",
        "light_timeout",
        "light_rate",
        "copy_timeout",
        "copy_max",
        "tombstone_keep",
        "hostpulse_data_dir",
        "pin_hint",
        "pin_hint_min",
        "est_hint_low",
    ];
    for (k, v) in kv {
        if !KNOWN_QKEYS.contains(&k.as_str()) {
            cfg.extra.insert(k, v);
        }
    }

    cfg
}

/// Map each host name, box name, and ssh value to its sorted box list.
pub fn host_names(boxes: &BTreeMap<String, BoxConfig>) -> BTreeMap<String, Vec<String>> {
    let mut map: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (box_name, cfg) in boxes {
        let mut names: BTreeSet<&str> = BTreeSet::new();
        for h in &cfg.hosts {
            names.insert(h.as_str());
        }
        names.insert(cfg.name.as_str());
        if !cfg.ssh.is_empty() {
            names.insert(cfg.ssh.as_str());
        }
        for host in names {
            map.entry(host.to_string())
                .or_default()
                .insert(box_name.clone());
        }
    }
    map.into_iter()
        .map(|(k, v)| (k, v.into_iter().collect()))
        .collect()
}

/// Return all config problems across boxes.
pub fn check_boxes(boxes: &BTreeMap<String, BoxConfig>) -> Vec<String> {
    let mut issues = Vec::new();
    for (box_name, cfg) in boxes {
        issues.extend(cfg.problems.iter().cloned());
        if !cfg.ssh.is_empty() && !cfg.hosts.iter().any(|h| h == &cfg.ssh) {
            issues.push(format!(
                "{box_name}: ssh value '{}' is not in hosts",
                cfg.ssh
            ));
        }
        if !cfg.slot_cpus.is_empty() && cfg.slot_cpus.len() < cfg.slots {
            issues.push(format!(
                "{box_name}: slot_cpus has {} entries for {} slots",
                cfg.slot_cpus.len(),
                cfg.slots
            ));
        }
        if let (Some(a), Some(b)) = (cfg.slot_mem_gb, cfg.mem_gb) {
            if a.saturating_mul(cfg.slots as u64) > b {
                issues.push(format!(
                    "{box_name}: slot_mem_gb {a} for {} slots is above mem_gb {b}",
                    cfg.slots
                ));
            }
        }
        if let (Some(a), Some(b)) = (cfg.slot_threads, cfg.threads) {
            if a.saturating_mul(cfg.slots) > b {
                issues.push(format!(
                    "{box_name}: slot_threads {a} for {} slots is above threads {b}",
                    cfg.slots
                ));
            }
        }
        if cfg.os == "darwin" {
            if !cfg.cgroup_slice.is_empty() {
                issues.push(format!(
                    "{box_name}: cgroup_slice is not supported when os=darwin"
                ));
            }
            if !cfg.slot_cpus.is_empty() {
                issues.push(format!(
                    "{box_name}: slot_cpus is not supported when os=darwin"
                ));
            }
            if !cfg.slot_cpu_quota.is_empty() {
                issues.push(format!(
                    "{box_name}: slot_cpu_quota is not supported when os=darwin"
                ));
            }
            if !cfg.light_cpus.is_empty() {
                issues.push(format!(
                    "{box_name}: light_cpus is not supported when os=darwin"
                ));
            }
            if !cfg.light_cpu_quota.is_empty() {
                issues.push(format!(
                    "{box_name}: light_cpu_quota is not supported when os=darwin"
                ));
            }
        }
    }
    for (host, box_list) in host_names(boxes) {
        if box_list.len() > 1 {
            issues.push(format!(
                "host name '{host}' is in more than one box: {}",
                box_list.join(", ")
            ));
        }
    }
    issues
}

fn join_or(items: &[String]) -> String {
    if items.len() == 1 {
        return items[0].clone();
    }
    format!(
        "{} or {}",
        items[..items.len() - 1].join(", "),
        items[items.len() - 1]
    )
}

/// Resolve a box name or unique host alias to a canonical box name.
pub fn resolve_box(name: &str, boxes: &BTreeMap<String, BoxConfig>) -> BoxResult<String> {
    let mapping = host_names(boxes);
    if let Some(matches) = mapping.get(name) {
        if matches.len() == 1 {
            return Ok(matches[0].clone());
        }
        return Err(BoxError::new(
            EX_USAGE,
            format!("'{name}' names more than one box: {}", matches.join(", ")),
        ));
    }

    let cls_boxes: Vec<String> = boxes
        .iter()
        .filter(|(_, cfg)| cfg.cls == name)
        .map(|(b, _)| b.clone())
        .collect();
    if !cls_boxes.is_empty() {
        let choices = join_or(&cls_boxes);
        return Err(BoxError::new(
            EX_USAGE,
            format!(
                "'{name}' is not a box; use @{name} for any box of class {name}, or {choices}"
            ),
        ));
    }

    let known: Vec<&str> = boxes.keys().map(String::as_str).collect();
    Err(BoxError::new(
        EX_USAGE,
        format!("unknown box '{name}' (known: {})", known.join(", ")),
    ))
}

/// Return sorted box names that match target, without a mode check.
pub fn candidates(target: &Target, boxes: &BTreeMap<String, BoxConfig>) -> Vec<String> {
    let mut matched = Vec::new();
    for (name, cfg) in boxes {
        if let Some(ref allowed) = target.boxes {
            if !allowed.iter().any(|b| b == name) {
                continue;
            }
        }
        if let Some(ref cls) = target.cls {
            if &cfg.cls != cls {
                continue;
            }
        }
        if !target.tags.iter().all(|t| cfg.tags.iter().any(|ct| ct == t)) {
            continue;
        }
        matched.push(name.clone());
    }
    matched
}

/// Return the refusal text for new work on boxes in drain mode.
pub fn drain_message(names: &[String], boxes: &BTreeMap<String, BoxConfig>) -> String {
    assert!(!names.is_empty(), "names must not be empty");
    if names.len() == 1 {
        let name = &names[0];
        let note = boxes
            .get(name)
            .map(|b| b.mode_note.as_str())
            .unwrap_or("");
        if !note.is_empty() {
            return format!(
                "{name} is draining for maintenance ({note}); \
                 it takes no new jobs; use a different box"
            );
        }
        return format!(
            "{name} is draining for maintenance; \
             it takes no new jobs; use a different box"
        );
    }
    let parts: Vec<String> = names
        .iter()
        .map(|name| {
            let note = boxes
                .get(name)
                .map(|b| b.mode_note.as_str())
                .unwrap_or("");
            if note.is_empty() {
                name.clone()
            } else {
                format!("{name} ({note})")
            }
        })
        .collect();
    format!(
        "{} are draining for maintenance; \
         they take no new jobs; use a different box",
        parts.join(", ")
    )
}

/// Return sorted box names that match target and satisfy target.need.
pub fn request_candidates(
    target: &Target,
    kind: &str,
    slots: usize,
    boxes: &BTreeMap<String, BoxConfig>,
) -> Vec<String> {
    candidates(target, boxes)
        .into_iter()
        .filter(|name| need_miss(&target.need, &boxes[name], kind, slots).is_none())
        .collect()
}

/// Return the refusal text when no candidate box satisfies target.need.
pub fn need_refusal(
    target: &Target,
    kind: &str,
    slots: usize,
    boxes: &BTreeMap<String, BoxConfig>,
) -> Option<String> {
    if target.need.is_empty() {
        return None;
    }
    let mut causes = Vec::new();
    for name in candidates(target, boxes) {
        causes.push(need_miss(&target.need, &boxes[&name], kind, slots)?);
    }
    if causes.is_empty() {
        Some(format!("no box satisfies --need {}", target.need.text()))
    } else {
        Some(format!(
            "no box satisfies --need {}: {}",
            target.need.text(),
            causes.join("; ")
        ))
    }
}

/// Return the refusal text when each candidate box of target is in drain mode.
pub fn drain_refusal(
    target: &Target,
    kind: &str,
    slots: usize,
    boxes: &BTreeMap<String, BoxConfig>,
) -> Option<String> {
    let cands = request_candidates(target, kind, slots, boxes);
    if cands.is_empty() {
        return None;
    }
    if cands.iter().any(|name| boxes[name].mode != "drain") {
        return None;
    }
    Some(drain_message(&cands, boxes))
}

/// Parse the values of each --need option into one Need.
pub fn parse_need(specs: &[String]) -> BoxResult<Need> {
    let mut need = Need::default();
    for spec in specs {
        for raw_item in spec.split(',') {
            let item = raw_item.trim();
            if item.is_empty() {
                return Err(BoxError::usage("bad --need item '' (use KEY=VALUE)"));
            }
            let Some((raw_key, raw_val)) = item.split_once('=') else {
                return Err(BoxError::usage(format!(
                    "bad --need item '{item}' (use KEY=VALUE)"
                )));
            };
            let key = raw_key.trim();
            let val = raw_val.trim();
            match key {
                "os" => {
                    if !VALID_OS.contains(&val) {
                        return Err(BoxError::usage(format!(
                            "bad --need value 'os={val}' (use linux or darwin)"
                        )));
                    }
                    if let Some(ref prev) = need.os {
                        if prev != val {
                            return Err(BoxError::usage("--need gives 'os' two times"));
                        }
                    } else {
                        need.os = Some(val.to_string());
                    }
                }
                "arch" => {
                    let Some(canon) = normalize_arch(val) else {
                        return Err(BoxError::usage(format!(
                            "bad --need value 'arch={val}' (use x86_64 or arm64)"
                        )));
                    };
                    if let Some(ref prev) = need.arch {
                        if prev != canon {
                            return Err(BoxError::usage("--need gives 'arch' two times"));
                        }
                    } else {
                        need.arch = Some(canon.to_string());
                    }
                }
                "mem" => {
                    let Ok(mb) = parse_size_mb(val) else {
                        return Err(BoxError::usage(format!(
                            "bad --need value 'mem={val}' (for example 20g or 512m)"
                        )));
                    };
                    if let Some(prev) = need.mem_mb {
                        if prev != mb {
                            return Err(BoxError::usage("--need gives 'mem' two times"));
                        }
                    } else {
                        need.mem_mb = Some(mb);
                    }
                }
                "threads" => {
                    let Ok(n) = parse_int(val, 1) else {
                        return Err(BoxError::usage(format!(
                            "bad --need value 'threads={val}'"
                        )));
                    };
                    let Ok(count) = usize::try_from(n) else {
                        return Err(BoxError::usage(format!(
                            "bad --need value 'threads={val}'"
                        )));
                    };
                    if let Some(prev) = need.threads {
                        if prev != count {
                            return Err(BoxError::usage("--need gives 'threads' two times"));
                        }
                    } else {
                        need.threads = Some(count);
                    }
                }
                "gpu" => {
                    let low = val.to_ascii_lowercase();
                    if low != "any" && !VALID_GPU_TYPES.contains(&low.as_str()) {
                        return Err(BoxError::usage(format!(
                            "bad --need value 'gpu={val}' (use any, amd, nvidia, intel, or apple)"
                        )));
                    }
                    if let Some(ref prev) = need.gpu {
                        if prev != &low {
                            return Err(BoxError::usage("--need gives 'gpu' two times"));
                        }
                    } else {
                        need.gpu = Some(low);
                    }
                }
                "vram" => {
                    let Ok(mb) = parse_size_mb(val) else {
                        return Err(BoxError::usage(format!(
                            "bad --need value 'vram={val}' (for example 16g)"
                        )));
                    };
                    if let Some(prev) = need.vram_mb {
                        if prev != mb {
                            return Err(BoxError::usage("--need gives 'vram' two times"));
                        }
                    } else {
                        need.vram_mb = Some(mb);
                    }
                }
                _ => {
                    return Err(BoxError::usage(format!(
                        "bad --need key '{key}' (use os, arch, mem, threads, gpu, or vram)"
                    )));
                }
            }
        }
    }
    Ok(need)
}

/// Return (threads, mem_mb) that the box gives to a job of this kind and slot count.
/// shared: the slot share times max(slots, 1), not above the box total when the total is known.
/// exclusive: the full box (total_threads(), total_mem_gb()).
pub fn job_capacity(box_cfg: &BoxConfig, kind: &str, slots: usize) -> (Option<usize>, Option<u64>) {
    if kind == "shared" {
        let count = slots.max(1);
        let threads = box_cfg.effective_slot_threads().map(|t| {
            let raw = t.saturating_mul(count);
            box_cfg.total_threads().map_or(raw, |tot| raw.min(tot))
        });
        let mem_mb = box_cfg.effective_slot_mem_gb().map(|m| {
            let raw = m.saturating_mul(count as u64).saturating_mul(1024);
            box_cfg
                .total_mem_gb()
                .map_or(raw, |tot| raw.min(tot.saturating_mul(1024)))
        });
        (threads, mem_mb)
    } else {
        let threads = box_cfg.total_threads();
        let mem_mb = box_cfg.total_mem_gb().map(|m| m.saturating_mul(1024));
        (threads, mem_mb)
    }
}

/// Return None when the box satisfies the need, else the cause as text.
pub fn need_miss(need: &Need, box_cfg: &BoxConfig, kind: &str, slots: usize) -> Option<String> {
    if need.is_empty() {
        return None;
    }
    if let Some(ref want) = need.os {
        if box_cfg.os != *want {
            return Some(format!("{}: os is {} (need {want})", box_cfg.name, box_cfg.os));
        }
    }
    if let Some(ref want) = need.arch {
        if box_cfg.arch.is_empty() {
            return Some(format!("{}: arch is not known (need {want})", box_cfg.name));
        }
        if box_cfg.arch != *want {
            return Some(format!(
                "{}: arch is {} (need {want})",
                box_cfg.name, box_cfg.arch
            ));
        }
    }
    let (have_threads, have_mem_mb) = job_capacity(box_cfg, kind, slots);
    if let Some(want) = need.mem_mb {
        match have_mem_mb {
            None => {
                return Some(format!(
                    "{}: memory is not known (need {})",
                    box_cfg.name,
                    size_text(want)
                ));
            }
            Some(have) if have < want => {
                return Some(format!(
                    "{}: gives {} memory to this job (need {})",
                    box_cfg.name,
                    size_text(have),
                    size_text(want)
                ));
            }
            _ => {}
        }
    }
    if let Some(want) = need.threads {
        match have_threads {
            None => {
                return Some(format!(
                    "{}: threads are not known (need {want})",
                    box_cfg.name
                ));
            }
            Some(have) if have < want => {
                return Some(format!(
                    "{}: gives {have} threads to this job (need {want})",
                    box_cfg.name
                ));
            }
            _ => {}
        }
    }
    if need.gpu.is_some() || need.vram_mb.is_some() {
        let mut want_parts = Vec::new();
        if let Some(ref g) = need.gpu {
            want_parts.push(format!("gpu={g}"));
        }
        if let Some(v) = need.vram_mb {
            want_parts.push(format!("vram={}", size_text(v)));
        }
        let want = want_parts.join(",");

        let Some(ref gpus) = box_cfg.gpus else {
            return Some(format!(
                "{}: GPUs are not known (need {want})",
                box_cfg.name
            ));
        };
        if gpus.is_empty() {
            return Some(format!("{}: has no GPU (need {want})", box_cfg.name));
        }
        let type_matches = |g: &GpuInfo| -> bool {
            match need.gpu.as_deref() {
                None | Some("any") => true,
                Some(req) => g.kind == req,
            }
        };
        let satisfied = gpus.iter().any(|g| {
            type_matches(g)
                && match need.vram_mb {
                    None => true,
                    Some(v) => g.mem_mb.is_some_and(|m| m >= v),
                }
        });
        if !satisfied {
            let has_text = box_cfg.gpus_text().unwrap_or_default();
            let unknown_vram = need.vram_mb.is_some()
                && gpus
                    .iter()
                    .any(|g| type_matches(g) && g.mem_mb.is_none());
            if unknown_vram {
                return Some(format!(
                    "{}: GPU memory is not known (need {want}; has {has_text})",
                    box_cfg.name
                ));
            }
            return Some(format!(
                "{}: no GPU satisfies the need (need {want}; has {has_text})",
                box_cfg.name
            ));
        }
    }
    None
}

/// Resolve CLI target arguments and a need into a validated Target.
pub fn resolve_target_need(
    positional: Option<&str>,
    any_list: Option<&[String]>,
    tags: &[String],
    need: &Need,
    boxes: &BTreeMap<String, BoxConfig>,
) -> BoxResult<Target> {
    if positional.is_some() && any_list.is_some() {
        return Err(BoxError::usage(
            "cannot use both a positional target and --any",
        ));
    }
    if tags.iter().any(|t| t.is_empty()) {
        return Err(BoxError::usage("tag must not be empty"));
    }
    let clean_tags: Vec<String> = tags
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    if positional.is_none() && any_list.is_none() && clean_tags.is_empty() && need.is_empty() {
        return Err(BoxError::usage(
            "no target: give a box, @class, --any, --tag, or --need",
        ));
    }

    let target = if let Some(pos) = positional {
        if let Some(cls_name) = pos.strip_prefix('@') {
            let known_classes: BTreeSet<&str> =
                boxes.values().map(|cfg| cfg.cls.as_str()).collect();
            if cls_name.is_empty() || !known_classes.contains(cls_name) {
                let known: Vec<&str> = known_classes.into_iter().collect();
                return Err(BoxError::usage(format!(
                    "unknown class '{cls_name}' (known: {})",
                    known.join(", ")
                )));
            }
            Target {
                boxes: None,
                cls: Some(cls_name.to_string()),
                tags: clean_tags,
                need: need.clone(),
                extra: serde_json::Map::new(),
            }
        } else {
            let box_name = resolve_box(pos, boxes)?;
            Target {
                boxes: Some(vec![box_name]),
                cls: None,
                tags: clean_tags,
                need: need.clone(),
                extra: serde_json::Map::new(),
            }
        }
    } else if let Some(list) = any_list {
        if list.is_empty() {
            return Err(BoxError::usage("--any needs at least one box"));
        }
        let mut resolved = Vec::new();
        for item in list {
            let box_name = resolve_box(item, boxes)?;
            if !resolved.iter().any(|b| b == &box_name) {
                resolved.push(box_name);
            }
        }
        Target {
            boxes: Some(resolved),
            cls: None,
            tags: clean_tags,
            need: need.clone(),
            extra: serde_json::Map::new(),
        }
    } else {
        Target {
            boxes: None,
            cls: None,
            tags: clean_tags,
            need: need.clone(),
            extra: serde_json::Map::new(),
        }
    };

    if candidates(&target, boxes).is_empty() {
        return Err(BoxError::usage(format!(
            "no box matches {}",
            target.text()
        )));
    }
    Ok(target)
}

/// Resolve CLI target arguments into a validated Target.
pub fn resolve_target(
    positional: Option<&str>,
    any_list: Option<&[String]>,
    tags: &[String],
    boxes: &BTreeMap<String, BoxConfig>,
) -> BoxResult<Target> {
    resolve_target_need(positional, any_list, tags, &Need::default(), boxes)
}

/// Update or remove keys in <box>.conf atomically.
pub fn set_box_keys(
    conf_dir: &Path,
    box_name: &str,
    keys: &[(&str, Option<&str>)],
) -> Result<(), String> {
    for (k, v) in keys {
        if let Some(val) = v {
            if val.contains('\n') || val.contains('\r') {
                return Err(format!("value for '{k}' must not contain a newline"));
            }
        }
    }

    let path = conf_dir.join(format!("{box_name}.conf"));
    let mode = fs::metadata(&path)
        .map_err(|e| format!("cannot stat {}: {e}", path.display()))?
        .permissions()
        .mode()
        & 0o7777;
    let raw_text = fs::read_to_string(&path)
        .map_err(|e| format!("cannot read {}: {e}", path.display()))?;

    let key_map: HashMap<&str, Option<&str>> = keys.iter().copied().collect();
    let mut handled: BTreeSet<String> = BTreeSet::new();
    let mut out_lines: Vec<String> = Vec::new();

    for raw_line in raw_text.lines() {
        let stripped = raw_line.trim();
        if stripped.is_empty() || stripped.starts_with('#') {
            out_lines.push(raw_line.to_string());
            continue;
        }
        let cleaned = strip_inline_comment(raw_line);
        let Some((lhs, _)) = cleaned.split_once('=') else {
            out_lines.push(raw_line.to_string());
            continue;
        };
        let line_key = lhs.trim();
        if let Some(new_val) = key_map.get(line_key) {
            if !handled.contains(line_key) {
                handled.insert(line_key.to_string());
                if let Some(val) = new_val {
                    out_lines.push(format!("{line_key}={val}"));
                }
                continue;
            }
        }
        out_lines.push(raw_line.to_string());
    }

    for (key, val) in keys {
        if !handled.contains(*key) {
            if let Some(v) = val {
                out_lines.push(format!("{key}={v}"));
            }
        }
    }

    let mut content = out_lines.join("\n");
    if !out_lines.is_empty() {
        content.push('\n');
    }

    let pid = std::process::id();
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = conf_dir.join(format!(".{box_name}.conf.{pid}.{seq}.tmp"));

    let write_res = (|| -> Result<(), String> {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp_path)
            .map_err(|e| format!("cannot create {}: {e}", tmp_path.display()))?;
        f.write_all(content.as_bytes())
            .map_err(|e| format!("cannot write {}: {e}", tmp_path.display()))?;
        f.sync_all()
            .map_err(|e| format!("cannot sync {}: {e}", tmp_path.display()))?;
        drop(f);
        fs::set_permissions(&tmp_path, fs::Permissions::from_mode(mode))
            .map_err(|e| format!("cannot chmod {}: {e}", tmp_path.display()))?;
        fs::rename(&tmp_path, &path)
            .map_err(|e| format!("cannot rename to {}: {e}", path.display()))?;
        Ok(())
    })();

    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    write_res
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "boxq-test-config-{name}-{}-{}",
            std::process::id(),
            TMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn test_hard_s_bankers_rounding() {
        let q = QueueConfig::default();
        assert_eq!(q.hard_s(1800), 2400); // 1800 + max(450, 600)
        assert_eq!(q.hard_s(3600), 4500); // 3600 + max(900, 600)
        assert_eq!(q.hard_s(5100), 6375); // 5100 + 1275
        let q2 = QueueConfig {
            grace_factor: 0.5,
            grace_min: 0,
            ..QueueConfig::default()
        };
        assert_eq!(q2.hard_s(5), 7); // 5 + round_ties_even(2.5)=2 -> 7
        assert_eq!(q2.hard_s(7), 11); // 7 + round_ties_even(3.5)=4 -> 11
    }

    #[test]
    fn test_load_local_box_and_check() {
        let dir = temp_dir("workstation");
        fs::write(
            dir.join("workstation.conf"),
            "ssh=workstation\n\
             hosts=workstation localhost 127.0.0.1\n\
             class=workstation\n\
             transport=ssh\n\
             mode=shared\n\
             slots=4\n\
             threads=32\n\
             light_max=16\n\
             light_rate=120/10m\n\
             preserve_cwd=true\n\
             cgroup_slice=box-local.slice\n\
             slot_cpus=0-3,24-27;4-7,28-31;8-11,32-35;12-15,36-39\n\
             slot_cpu_quota=800%\n\
             light_cpu_quota=800%\n",
        )
        .unwrap();
        fs::write(
            dir.join("queue.conf"),
            "local_guard=enforce\nlocal_box=workstation\nowner_commands=box-admin\n\
             local_guard_exempt=orchestrator-tasks\nlocal_guard_eval_exempt=orchestrator-pick\n",
        )
        .unwrap();

        let boxes = load_boxes(&dir);
        let qconf = load_queue_config(&dir);
        assert!(check_boxes(&boxes).is_empty());
        assert_eq!(qconf.local_guard, "enforce");
        assert_eq!(qconf.local_box, "workstation");
        assert_eq!(qconf.owner_commands, vec!["box-admin".to_string()]);
        assert_eq!(
            qconf.local_guard_exempt,
            vec!["orchestrator-tasks".to_string()]
        );
        assert_eq!(
            qconf.local_guard_eval_exempt,
            vec!["orchestrator-pick".to_string()]
        );
        let host = &boxes["workstation"];
        assert_eq!(host.effective_light_rate(&qconf), Some((120, 600)));
        assert!(host.preserve_cwd);
        assert_eq!(host.slot_cpus.len(), 4);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_resolve_and_set_box_keys() {
        let dir = temp_dir("setkeys");
        fs::write(
            dir.join("worker-01.conf"),
            "# comment\nssh=worker-01\nhosts=worker-01\nclass=worker\nmode=shared\nslots=2\n",
        )
        .unwrap();
        let boxes = load_boxes(&dir);
        assert_eq!(resolve_box("worker-01", &boxes).unwrap(), "worker-01");
        let err = resolve_box("worker", &boxes).unwrap_err();
        assert_eq!(err.code, EX_USAGE);
        assert!(err.message.contains("use @worker"));

        set_box_keys(
            &dir,
            "worker-01",
            &[("mode", Some("hold")), ("mode_note", Some("BIOS"))],
        )
        .unwrap();
        let boxes2 = load_boxes(&dir);
        assert_eq!(boxes2["worker-01"].mode, "hold");
        assert_eq!(boxes2["worker-01"].mode_note, "BIOS");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_macos_central_host_config_and_linux_key_rejection() {
        let dir = temp_dir("macos-host");
        fs::write(
            dir.join("macos-host.conf"),
            "transport=local\n\
             hosts=localhost 127.0.0.1\n\
             class=macos-host\n\
             os=darwin\n\
             mode=shared\n\
             slots=2\n\
             threads=10\n\
             light_max=8\n\
             light_rate=120/10m\n\
             preserve_cwd=true\n",
        )
        .unwrap();

        let boxes = load_boxes(&dir);
        assert!(check_boxes(&boxes).is_empty(), "{:?}", check_boxes(&boxes));
        let host = &boxes["macos-host"];
        assert_eq!(host.os, "darwin");
        assert_eq!(host.transport, "local");
        assert_eq!(host.ssh, "");
        assert_eq!(host.threads, Some(10));
        assert!(host.preserve_cwd);

        fs::write(
            dir.join("bad-mac.conf"),
            "transport=local\n\
             os=darwin\n\
             mode=shared\n\
             slots=2\n\
             cgroup_slice=box-local.slice\n\
             slot_cpus=0-1;2-3\n\
             slot_cpu_quota=200%\n\
             light_cpus=0-1\n\
             light_cpu_quota=100%\n",
        )
        .unwrap();
        let boxes2 = load_boxes(&dir);
        let issues = check_boxes(&boxes2);
        for key in [
            "cgroup_slice",
            "slot_cpus",
            "slot_cpu_quota",
            "light_cpus",
            "light_cpu_quota",
        ] {
            assert!(
                issues
                    .iter()
                    .any(|msg| msg.contains(&format!("bad-mac: {key} is not supported when os=darwin"))),
                "missing issue for {key}: {issues:?}"
            );
        }
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_normalize_arch() {
        assert_eq!(normalize_arch("x86_64"), Some("x86_64"));
        assert_eq!(normalize_arch("amd64"), Some("x86_64"));
        assert_eq!(normalize_arch("AMD64"), Some("x86_64"));
        assert_eq!(normalize_arch("  amd64  "), Some("x86_64"));
        assert_eq!(normalize_arch("arm64"), Some("arm64"));
        assert_eq!(normalize_arch("aarch64"), Some("arm64"));
        assert_eq!(normalize_arch("AARCH64"), Some("arm64"));
        assert_eq!(normalize_arch("riscv"), None);
        assert_eq!(normalize_arch(""), None);
    }

    #[test]
    fn test_load_box_facts_keys() {
        let dir = temp_dir("box-facts-ok");
        fs::write(
            dir.join("worker-01.conf"),
            "ssh=worker-01\n\
             hosts=worker-01\n\
             mode=shared\n\
             slots=2\n\
             threads=16\n\
             arch=x86_64\n\
             mem_gb=64\n\
             slot_threads=8\n\
             slot_mem_gb=32\n",
        )
        .unwrap();
        fs::write(
            dir.join("macos-01.conf"),
            "ssh=macos-01\n\
             hosts=macos-01\n\
             os=darwin\n\
             arch=aarch64\n\
             mode=shared\n\
             slots=2\n",
        )
        .unwrap();

        let boxes = load_boxes(&dir);
        let worker = &boxes["worker-01"];
        assert_eq!(worker.arch, "x86_64");
        assert_eq!(worker.mem_gb, Some(64));
        assert_eq!(worker.slot_threads, Some(8));
        assert_eq!(worker.slot_mem_gb, Some(32));
        assert!(worker.problems.is_empty());
        assert!(worker.extra.is_empty());

        let mac = &boxes["macos-01"];
        assert_eq!(mac.arch, "arm64");
        assert!(mac.problems.is_empty());
        assert!(mac.extra.is_empty());

        assert!(check_boxes(&boxes).is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_load_box_facts_bad_and_empty_values() {
        let dir = temp_dir("box-facts-bad");
        fs::write(
            dir.join("worker-02.conf"),
            "ssh=worker-02\n\
             hosts=worker-02\n\
             mode=shared\n\
             slots=2\n\
             arch=riscv\n\
             mem_gb=0\n\
             slot_threads=abc\n\
             slot_mem_gb=-5\n",
        )
        .unwrap();
        fs::write(
            dir.join("worker-01.conf"),
            "ssh=worker-01\n\
             hosts=worker-01\n\
             mode=shared\n\
             slots=2\n\
             arch=\n\
             mem_gb=\n\
             slot_threads=\n\
             slot_mem_gb=\n",
        )
        .unwrap();

        let boxes = load_boxes(&dir);
        let bad = &boxes["worker-02"];
        assert_eq!(bad.arch, "");
        assert_eq!(bad.mem_gb, None);
        assert_eq!(bad.slot_threads, None);
        assert_eq!(bad.slot_mem_gb, None);
        assert_eq!(bad.problems.len(), 4);
        assert!(bad
            .problems
            .contains(&"worker-02: unknown arch 'riscv'".to_string()));
        assert!(bad
            .problems
            .contains(&"worker-02: bad mem_gb value '0'".to_string()));
        assert!(bad
            .problems
            .contains(&"worker-02: bad slot_threads value 'abc'".to_string()));
        assert!(bad
            .problems
            .contains(&"worker-02: bad slot_mem_gb value '-5'".to_string()));

        let empty = &boxes["worker-01"];
        assert_eq!(empty.arch, "");
        assert_eq!(empty.mem_gb, None);
        assert_eq!(empty.slot_threads, None);
        assert_eq!(empty.slot_mem_gb, None);
        assert!(empty.problems.is_empty());
        assert!(empty.extra.is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_load_box_facts_absent() {
        let dir = temp_dir("box-facts-absent");
        fs::write(
            dir.join("workstation.conf"),
            "ssh=workstation\n\
             hosts=workstation\n\
             mode=shared\n\
             slots=2\n",
        )
        .unwrap();

        let boxes = load_boxes(&dir);
        let host = &boxes["workstation"];
        assert_eq!(host.arch, "");
        assert_eq!(host.mem_gb, None);
        assert_eq!(host.slot_threads, None);
        assert_eq!(host.slot_mem_gb, None);
        assert!(host.problems.is_empty());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_effective_slot_threads_and_mem() {
        let mut cfg = BoxConfig::default_for("worker-01");
        cfg.slots = 2;
        assert_eq!(cfg.effective_slot_threads(), None);
        assert_eq!(cfg.effective_slot_mem_gb(), None);

        cfg.threads = Some(32);
        assert_eq!(cfg.effective_slot_threads(), Some(16));

        cfg.slot_threads = Some(10);
        assert_eq!(cfg.effective_slot_threads(), Some(10));

        cfg.threads = None;
        assert_eq!(cfg.effective_slot_threads(), Some(10));

        cfg.mem_gb = Some(30);
        assert_eq!(cfg.effective_slot_mem_gb(), Some(15));

        cfg.mem_gb = Some(31);
        assert_eq!(cfg.effective_slot_mem_gb(), Some(15));

        cfg.slot_mem_gb = Some(12);
        assert_eq!(cfg.effective_slot_mem_gb(), Some(12));

        cfg.mem_gb = None;
        assert_eq!(cfg.effective_slot_mem_gb(), Some(12));
    }

    #[test]
    fn test_total_threads_and_mem() {
        let mut cfg = BoxConfig::default_for("worker-01");
        cfg.slots = 4;
        assert_eq!(cfg.total_threads(), None);
        assert_eq!(cfg.total_mem_gb(), None);

        cfg.slot_threads = Some(8);
        cfg.slot_mem_gb = Some(16);
        assert_eq!(cfg.total_threads(), Some(32));
        assert_eq!(cfg.total_mem_gb(), Some(64));

        cfg.threads = Some(48);
        cfg.mem_gb = Some(128);
        assert_eq!(cfg.total_threads(), Some(48));
        assert_eq!(cfg.total_mem_gb(), Some(128));
    }

    #[test]
    fn test_facts_text() {
        let mut full = BoxConfig::default_for("worker-01");
        full.os = "linux".to_string();
        full.arch = "x86_64".to_string();
        full.slots = 2;
        full.mem_gb = Some(64);
        full.slot_threads = Some(8);
        full.slot_mem_gb = Some(32);
        assert_eq!(
            full.facts_text(),
            "os=linux arch=x86_64 mem=64G slot=8t/32G"
        );

        let only_os = BoxConfig::default_for("worker-02");
        assert_eq!(only_os.facts_text(), "os=linux");

        let mut only_threads = BoxConfig::default_for("workstation");
        only_threads.slots = 2;
        only_threads.threads = Some(16);
        assert_eq!(only_threads.facts_text(), "os=linux slot=8t");

        let mut only_mem = BoxConfig::default_for("macos-01");
        only_mem.os = "darwin".to_string();
        only_mem.slots = 2;
        only_mem.mem_gb = Some(64);
        assert_eq!(only_mem.facts_text(), "os=darwin mem=64G slot=32G");
    }

    #[test]
    fn test_check_boxes_facts_limits_and_bad_values() {
        let dir = temp_dir("check-facts");
        fs::write(
            dir.join("worker-01.conf"),
            "ssh=worker-01\n\
             hosts=worker-01\n\
             mode=shared\n\
             slots=2\n\
             threads=16\n\
             mem_gb=64\n\
             slot_threads=8\n\
             slot_mem_gb=32\n",
        )
        .unwrap();
        let ok_boxes = load_boxes(&dir);
        assert!(check_boxes(&ok_boxes).is_empty());

        fs::write(
            dir.join("worker-02.conf"),
            "ssh=worker-02\n\
             hosts=worker-02\n\
             mode=shared\n\
             slots=2\n\
             threads=16\n\
             mem_gb=64\n\
             slot_threads=9\n\
             slot_mem_gb=33\n",
        )
        .unwrap();
        let over_boxes = load_boxes(&dir);
        let issues = check_boxes(&over_boxes);
        assert!(issues
            .contains(&"worker-02: slot_mem_gb 33 for 2 slots is above mem_gb 64".to_string()));
        assert!(issues
            .contains(&"worker-02: slot_threads 9 for 2 slots is above threads 16".to_string()));
        assert_eq!(issues.len(), 2);

        fs::write(
            dir.join("macos-01.conf"),
            "ssh=macos-01\n\
             hosts=macos-01\n\
             os=darwin\n\
             mode=shared\n\
             slots=2\n\
             arch=mips\n\
             mem_gb=bad\n\
             slot_threads=0\n\
             slot_mem_gb=bad\n",
        )
        .unwrap();
        let bad_boxes = load_boxes(&dir);
        let bad_issues = check_boxes(&bad_boxes);
        assert!(bad_issues.contains(&"macos-01: unknown arch 'mips'".to_string()));
        assert!(bad_issues.contains(&"macos-01: bad mem_gb value 'bad'".to_string()));
        assert!(bad_issues.contains(&"macos-01: bad slot_threads value '0'".to_string()));
        assert!(bad_issues.contains(&"macos-01: bad slot_mem_gb value 'bad'".to_string()));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_parse_need() {
        let one = parse_need(&["arch=amd64,mem=20g".to_string()]).unwrap();
        assert_eq!(
            one,
            Need {
                os: None,
                arch: Some("x86_64".to_string()),
                mem_mb: Some(20480),
                threads: None,
                ..Need::default()
            }
        );

        let two = parse_need(&["os=darwin".to_string(), "arch=aarch64,threads=8".to_string()])
            .unwrap();
        assert_eq!(
            two,
            Need {
                os: Some("darwin".to_string()),
                arch: Some("arm64".to_string()),
                mem_mb: None,
                threads: Some(8),
                ..Need::default()
            }
        );

        assert_eq!(
            parse_need(&["mem=512m".to_string()]).unwrap().mem_mb,
            Some(512)
        );
        assert_eq!(
            parse_need(&["mem=4".to_string()]).unwrap().mem_mb,
            Some(4096)
        );
        assert_eq!(
            parse_need(&["mem=4GB".to_string()]).unwrap().mem_mb,
            Some(4096)
        );
        assert_eq!(
            parse_need(&["threads=8".to_string()]).unwrap().threads,
            Some(8)
        );

        let same_repeat = parse_need(&[
            "os=linux,arch=amd64,mem=4g,threads=4".to_string(),
            "os=linux,arch=x86_64,mem=4096m,threads=4".to_string(),
        ])
        .unwrap();
        assert_eq!(same_repeat.os.as_deref(), Some("linux"));
        assert_eq!(same_repeat.arch.as_deref(), Some("x86_64"));
        assert_eq!(same_repeat.mem_mb, Some(4096));
        assert_eq!(same_repeat.threads, Some(4));

        assert_eq!(
            parse_need(&["gpu=nvidia".to_string()]).unwrap().gpu.as_deref(),
            Some("nvidia")
        );
        assert_eq!(
            parse_need(&["gpu=ANY".to_string()]).unwrap().gpu.as_deref(),
            Some("any")
        );
        assert_eq!(
            parse_need(&["vram=16g".to_string()]).unwrap().vram_mb,
            Some(16384)
        );
        let gpu_vram = parse_need(&["gpu=nvidia,vram=16g".to_string()]).unwrap();
        assert_eq!(gpu_vram.gpu.as_deref(), Some("nvidia"));
        assert_eq!(gpu_vram.vram_mb, Some(16384));

        let same_gpu_repeat = parse_need(&[
            "gpu=NVIDIA,vram=16g".to_string(),
            "gpu=nvidia,vram=16384m".to_string(),
        ])
        .unwrap();
        assert_eq!(same_gpu_repeat.gpu.as_deref(), Some("nvidia"));
        assert_eq!(same_gpu_repeat.vram_mb, Some(16384));

        let bad_cases = [
            (vec!["".to_string()], "bad --need item '' (use KEY=VALUE)"),
            (
                vec!["os=linux,".to_string()],
                "bad --need item '' (use KEY=VALUE)",
            ),
            (
                vec!["linux".to_string()],
                "bad --need item 'linux' (use KEY=VALUE)",
            ),
            (
                vec!["disk=1".to_string()],
                "bad --need key 'disk' (use os, arch, mem, threads, gpu, or vram)",
            ),
            (
                vec!["os=bsd".to_string()],
                "bad --need value 'os=bsd' (use linux or darwin)",
            ),
            (
                vec!["arch=riscv".to_string()],
                "bad --need value 'arch=riscv' (use x86_64 or arm64)",
            ),
            (
                vec!["mem=0".to_string()],
                "bad --need value 'mem=0' (for example 20g or 512m)",
            ),
            (
                vec!["mem=-4g".to_string()],
                "bad --need value 'mem=-4g' (for example 20g or 512m)",
            ),
            (
                vec!["mem=1.5g".to_string()],
                "bad --need value 'mem=1.5g' (for example 20g or 512m)",
            ),
            (
                vec!["mem=20tb".to_string()],
                "bad --need value 'mem=20tb' (for example 20g or 512m)",
            ),
            (
                vec!["mem=18446744073709551615g".to_string()],
                "bad --need value 'mem=18446744073709551615g' (for example 20g or 512m)",
            ),
            (
                vec!["threads=0".to_string()],
                "bad --need value 'threads=0'",
            ),
            (
                vec!["threads=abc".to_string()],
                "bad --need value 'threads=abc'",
            ),
            (
                vec!["gpu=voodoo".to_string()],
                "bad --need value 'gpu=voodoo' (use any, amd, nvidia, intel, or apple)",
            ),
            (
                vec!["vram=big".to_string()],
                "bad --need value 'vram=big' (for example 16g)",
            ),
            (
                vec!["vram=0".to_string()],
                "bad --need value 'vram=0' (for example 16g)",
            ),
            (
                vec!["os=linux".to_string(), "os=darwin".to_string()],
                "--need gives 'os' two times",
            ),
            (
                vec!["arch=x86_64".to_string(), "arch=arm64".to_string()],
                "--need gives 'arch' two times",
            ),
            (
                vec!["mem=4g".to_string(), "mem=8g".to_string()],
                "--need gives 'mem' two times",
            ),
            (
                vec!["threads=4".to_string(), "threads=8".to_string()],
                "--need gives 'threads' two times",
            ),
            (
                vec!["gpu=amd".to_string(), "gpu=nvidia".to_string()],
                "--need gives 'gpu' two times",
            ),
            (
                vec!["vram=8g".to_string(), "vram=16g".to_string()],
                "--need gives 'vram' two times",
            ),
        ];
        for (specs, want_msg) in bad_cases {
            let err = parse_need(&specs).unwrap_err();
            assert_eq!(err.code, EX_USAGE, "specs={specs:?}");
            assert_eq!(err.message, want_msg, "specs={specs:?}");
        }
    }

    #[test]
    fn test_job_capacity() {
        let mut cfg = BoxConfig::default_for("worker-01");
        cfg.slots = 4;
        cfg.threads = Some(32);
        cfg.mem_gb = Some(64);
        cfg.slot_threads = Some(8);
        cfg.slot_mem_gb = Some(16);

        assert_eq!(job_capacity(&cfg, "shared", 1), (Some(8), Some(16 * 1024)));
        assert_eq!(job_capacity(&cfg, "shared", 2), (Some(16), Some(32 * 1024)));
        assert_eq!(job_capacity(&cfg, "shared", 6), (Some(32), Some(64 * 1024)));
        assert_eq!(
            job_capacity(&cfg, "exclusive", 1),
            (Some(32), Some(64 * 1024))
        );

        let empty = BoxConfig::default_for("worker-02");
        assert_eq!(job_capacity(&empty, "shared", 1), (None, None));
        assert_eq!(job_capacity(&empty, "exclusive", 1), (None, None));
    }

    #[test]
    fn test_need_miss() {
        let mut worker = BoxConfig::default_for("worker-01");
        worker.os = "linux".to_string();
        worker.arch = "x86_64".to_string();
        worker.slots = 2;
        worker.threads = Some(16);
        worker.mem_gb = Some(32);
        worker.slot_threads = Some(8);
        worker.slot_mem_gb = Some(16);

        let mut bare = BoxConfig::default_for("macos-01");
        bare.os = "darwin".to_string();
        bare.arch = String::new();

        // 1. os mismatch
        let n_os = Need {
            os: Some("darwin".to_string()),
            ..Need::default()
        };
        assert_eq!(
            need_miss(&n_os, &worker, "shared", 1).as_deref(),
            Some("worker-01: os is linux (need darwin)")
        );

        // 2. arch unknown
        let n_arch = Need {
            arch: Some("arm64".to_string()),
            ..Need::default()
        };
        assert_eq!(
            need_miss(&n_arch, &bare, "shared", 1).as_deref(),
            Some("macos-01: arch is not known (need arm64)")
        );

        // 3. arch mismatch
        assert_eq!(
            need_miss(&n_arch, &worker, "shared", 1).as_deref(),
            Some("worker-01: arch is x86_64 (need arm64)")
        );

        // 4. memory unknown
        let n_mem = Need {
            mem_mb: Some(20 * 1024),
            ..Need::default()
        };
        assert_eq!(
            need_miss(&n_mem, &bare, "shared", 1).as_deref(),
            Some("macos-01: memory is not known (need 20g)")
        );

        // 5. memory too small
        assert_eq!(
            need_miss(&n_mem, &worker, "shared", 1).as_deref(),
            Some("worker-01: gives 16g memory to this job (need 20g)")
        );

        // 6. threads unknown
        let n_threads = Need {
            threads: Some(12),
            ..Need::default()
        };
        assert_eq!(
            need_miss(&n_threads, &bare, "shared", 1).as_deref(),
            Some("macos-01: threads are not known (need 12)")
        );

        // 7. threads too small
        assert_eq!(
            need_miss(&n_threads, &worker, "shared", 1).as_deref(),
            Some("worker-01: gives 8 threads to this job (need 12)")
        );

        // Box satisfies all keys.
        let n_ok = Need {
            os: Some("linux".to_string()),
            arch: Some("x86_64".to_string()),
            mem_mb: Some(16 * 1024),
            threads: Some(8),
            ..Need::default()
        };
        assert_eq!(need_miss(&n_ok, &worker, "shared", 1), None);

        // Empty need on a box with no facts.
        assert_eq!(need_miss(&Need::default(), &bare, "shared", 1), None);
    }

    #[test]
    fn test_parse_size_mb_and_size_text() {
        assert_eq!(parse_size_mb("20g"), Ok(20 * 1024));
        assert_eq!(parse_size_mb("20GB"), Ok(20 * 1024));
        assert_eq!(parse_size_mb("512m"), Ok(512));
        assert_eq!(parse_size_mb("512MB"), Ok(512));
        assert_eq!(parse_size_mb("4"), Ok(4 * 1024));
        assert_eq!(parse_size_mb(" 16G "), Ok(16 * 1024));

        assert!(parse_size_mb("0").is_err());
        assert!(parse_size_mb("abc").is_err());
        assert!(parse_size_mb("1.5g").is_err());
        assert!(parse_size_mb("").is_err());

        assert_eq!(size_text(20 * 1024), "20g");
        assert_eq!(size_text(512), "512m");
        assert_eq!(size_text(1536), "1536m");
    }

    #[test]
    fn test_parse_gpus() {
        assert_eq!(
            parse_gpus("nvidia:24g").unwrap(),
            vec![GpuInfo {
                kind: "nvidia".to_string(),
                mem_mb: Some(24 * 1024),
            }]
        );
        assert_eq!(
            parse_gpus("AMD:16g, nvidia:24g").unwrap(),
            vec![
                GpuInfo {
                    kind: "amd".to_string(),
                    mem_mb: Some(16 * 1024),
                },
                GpuInfo {
                    kind: "nvidia".to_string(),
                    mem_mb: Some(24 * 1024),
                },
            ]
        );
        assert_eq!(parse_gpus("none").unwrap(), Vec::<GpuInfo>::new());
        assert_eq!(parse_gpus("NONE").unwrap(), Vec::<GpuInfo>::new());
        assert_eq!(
            parse_gpus("intel").unwrap(),
            vec![GpuInfo {
                kind: "intel".to_string(),
                mem_mb: None,
            }]
        );
        assert_eq!(
            parse_gpus("nvidia:12g,nvidia:12g").unwrap().len(),
            2
        );

        let err_type = parse_gpus("voodoo:4g").unwrap_err();
        assert_eq!(
            err_type,
            "unknown GPU type 'voodoo' (use amd, nvidia, intel, or apple)"
        );
        let err_size = parse_gpus("nvidia:big").unwrap_err();
        assert_eq!(err_size, "bad GPU size 'big' (for example 16g)");
        assert!(parse_gpus("none,amd").is_err());
        assert!(parse_gpus("amd,").is_err());
        assert!(parse_gpus("").is_err());
    }

    #[test]
    fn test_load_one_box_gpus() {
        let dir = temp_dir("box-gpus");
        fs::write(
            dir.join("worker-01.conf"),
            "ssh=worker-01\nhosts=worker-01\nmode=shared\nslots=2\ngpus=amd:16g,nvidia:24g\n",
        )
        .unwrap();
        fs::write(
            dir.join("worker-02.conf"),
            "ssh=worker-02\nhosts=worker-02\nmode=shared\nslots=2\ngpus=none\n",
        )
        .unwrap();
        fs::write(
            dir.join("workstation.conf"),
            "ssh=workstation\nhosts=workstation\nmode=shared\nslots=2\n",
        )
        .unwrap();
        fs::write(
            dir.join("macos-01.conf"),
            "ssh=macos-01\nhosts=macos-01\nmode=shared\nslots=2\ngpus=voodoo:4g\n",
        )
        .unwrap();

        let boxes = load_boxes(&dir);

        let w1 = &boxes["worker-01"];
        assert_eq!(
            w1.gpus,
            Some(vec![
                GpuInfo {
                    kind: "amd".to_string(),
                    mem_mb: Some(16 * 1024),
                },
                GpuInfo {
                    kind: "nvidia".to_string(),
                    mem_mb: Some(24 * 1024),
                },
            ])
        );
        assert!(w1.problems.is_empty());
        assert!(w1.extra.is_empty());

        let w2 = &boxes["worker-02"];
        assert_eq!(w2.gpus, Some(Vec::new()));
        assert!(w2.problems.is_empty());

        let ws = &boxes["workstation"];
        assert_eq!(ws.gpus, None);
        assert!(ws.problems.is_empty());

        let bad = &boxes["macos-01"];
        assert_eq!(bad.gpus, None);
        assert!(bad.problems.iter().any(|p| p.contains("macos-01: bad gpus value 'voodoo:4g':")));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_gpus_text_and_facts_text() {
        let mut with_list = BoxConfig::default_for("worker-01");
        with_list.arch = "x86_64".to_string();
        with_list.gpus = Some(parse_gpus("amd:16g,nvidia:24g").unwrap());
        assert_eq!(
            with_list.gpus_text().as_deref(),
            Some("amd:16g,nvidia:24g")
        );
        assert_eq!(
            with_list.facts_text(),
            "os=linux arch=x86_64 gpus=amd:16g,nvidia:24g"
        );

        let mut no_size = BoxConfig::default_for("worker-02");
        no_size.gpus = Some(parse_gpus("intel").unwrap());
        assert_eq!(no_size.gpus_text().as_deref(), Some("intel"));
        assert_eq!(no_size.facts_text(), "os=linux gpus=intel");

        let mut none_gpu = BoxConfig::default_for("workstation");
        none_gpu.gpus = Some(Vec::new());
        assert_eq!(none_gpu.gpus_text().as_deref(), Some("none"));
        assert_eq!(none_gpu.facts_text(), "os=linux");

        let unknown = BoxConfig::default_for("macos-01");
        assert_eq!(unknown.gpus_text(), None);
        assert_eq!(unknown.facts_text(), "os=linux");
    }

    #[test]
    fn test_need_miss_with_gpus() {
        let mut unknown = BoxConfig::default_for("workstation");
        unknown.gpus = None;

        let mut no_gpu = BoxConfig::default_for("worker-02");
        no_gpu.gpus = Some(Vec::new());

        let mut mixed = BoxConfig::default_for("worker-01");
        mixed.slots = 4;
        mixed.gpus = Some(parse_gpus("amd:24g,nvidia:8g").unwrap());

        let mut pair_12g = BoxConfig::default_for("worker-01");
        pair_12g.gpus = Some(parse_gpus("nvidia:12g,nvidia:12g").unwrap());

        let mut intel_only = BoxConfig::default_for("macos-01");
        intel_only.gpus = Some(parse_gpus("intel").unwrap());

        // 1. Box has unknown GPUs.
        let n_any = Need {
            gpu: Some("any".to_string()),
            ..Need::default()
        };
        assert_eq!(
            need_miss(&n_any, &unknown, "shared", 1).as_deref(),
            Some("workstation: GPUs are not known (need gpu=any)")
        );

        // 2. Box has gpus=none.
        let n_nv = Need {
            gpu: Some("nvidia".to_string()),
            ..Need::default()
        };
        assert_eq!(
            need_miss(&n_nv, &no_gpu, "shared", 1).as_deref(),
            Some("worker-02: has no GPU (need gpu=nvidia)")
        );

        // 3. gpu=any passes on any box with at least one GPU.
        assert_eq!(need_miss(&n_any, &mixed, "shared", 1), None);
        assert_eq!(need_miss(&n_any, &intel_only, "shared", 1), None);

        // 4. Single GPU must satisfy both type and vram; do not sum two GPUs or scale by slots.
        let n_nv_16 = Need {
            gpu: Some("nvidia".to_string()),
            vram_mb: Some(16 * 1024),
            ..Need::default()
        };
        assert_eq!(
            need_miss(&n_nv_16, &mixed, "shared", 1).as_deref(),
            Some(
                "worker-01: no GPU satisfies the need (need gpu=nvidia,vram=16g; has amd:24g,nvidia:8g)"
            )
        );
        assert_eq!(
            need_miss(&n_nv_16, &mixed, "exclusive", 0).as_deref(),
            Some(
                "worker-01: no GPU satisfies the need (need gpu=nvidia,vram=16g; has amd:24g,nvidia:8g)"
            )
        );
        let n_vram_16 = Need {
            vram_mb: Some(16 * 1024),
            ..Need::default()
        };
        assert_eq!(
            need_miss(&n_vram_16, &pair_12g, "shared", 2).as_deref(),
            Some(
                "worker-01: no GPU satisfies the need (need vram=16g; has nvidia:12g,nvidia:12g)"
            )
        );
        let n_amd_24 = Need {
            gpu: Some("amd".to_string()),
            vram_mb: Some(24 * 1024),
            ..Need::default()
        };
        assert_eq!(need_miss(&n_amd_24, &mixed, "shared", 1), None);
        assert_eq!(need_miss(&n_amd_24, &mixed, "exclusive", 0), None);

        // 5. GPU memory is not known when a GPU of the needed type has no size.
        assert_eq!(
            need_miss(&n_vram_16, &intel_only, "shared", 1).as_deref(),
            Some("macos-01: GPU memory is not known (need vram=16g; has intel)")
        );

        // 6. Wrong GPU type gives no-GPU-satisfies message.
        let n_apple = Need {
            gpu: Some("apple".to_string()),
            ..Need::default()
        };
        assert_eq!(
            need_miss(&n_apple, &mixed, "shared", 1).as_deref(),
            Some("worker-01: no GPU satisfies the need (need gpu=apple; has amd:24g,nvidia:8g)")
        );
    }

    fn pool_boxes() -> BTreeMap<String, BoxConfig> {
        let mut w1 = BoxConfig::default_for("worker-01");
        w1.cls = "worker".to_string();
        w1.mode = "shared".to_string();
        w1.os = "linux".to_string();
        w1.arch = "x86_64".to_string();
        w1.mem_gb = Some(64);
        w1.slots = 2;

        let mut w2 = BoxConfig::default_for("worker-02");
        w2.cls = "worker".to_string();
        w2.mode = "shared".to_string();
        w2.os = "linux".to_string();
        w2.arch = "x86_64".to_string();
        w2.mem_gb = Some(30);
        w2.slots = 2;

        let mut mac = BoxConfig::default_for("macos-01");
        mac.cls = "mac".to_string();
        mac.mode = "shared".to_string();
        mac.os = "darwin".to_string();
        mac.arch = "arm64".to_string();
        mac.mem_gb = Some(32);
        mac.slots = 2;

        let mut boxes = BTreeMap::new();
        boxes.insert("worker-01".to_string(), w1);
        boxes.insert("worker-02".to_string(), w2);
        boxes.insert("macos-01".to_string(), mac);
        boxes
    }

    #[test]
    fn test_resolve_target_need() {
        let boxes = pool_boxes();

        let only_need = Need {
            os: Some("linux".to_string()),
            ..Need::default()
        };
        let t1 = resolve_target_need(None, None, &[], &only_need, &boxes).unwrap();
        assert_eq!(t1.boxes, None);
        assert_eq!(t1.cls, None);
        assert!(t1.tags.is_empty());
        assert_eq!(t1.need, only_need);

        let cls_need = Need {
            arch: Some("x86_64".to_string()),
            ..Need::default()
        };
        let t2 = resolve_target_need(Some("@worker"), None, &[], &cls_need, &boxes).unwrap();
        assert_eq!(t2.boxes, None);
        assert_eq!(t2.cls.as_deref(), Some("worker"));
        assert_eq!(t2.need, cls_need);

        let err = resolve_target_need(None, None, &[], &Need::default(), &boxes).unwrap_err();
        assert_eq!(err.code, EX_USAGE);
        assert_eq!(
            err.message,
            "no target: give a box, @class, --any, --tag, or --need"
        );
    }

    #[test]
    fn test_request_candidates() {
        let boxes = pool_boxes();

        let t_arch = Target {
            need: Need {
                arch: Some("x86_64".to_string()),
                ..Need::default()
            },
            ..Target::default()
        };
        assert_eq!(
            request_candidates(&t_arch, "shared", 1, &boxes),
            vec!["worker-01".to_string(), "worker-02".to_string()]
        );

        let t_mem_worker = Target {
            need: Need {
                arch: Some("x86_64".to_string()),
                mem_mb: Some(20 * 1024),
                ..Need::default()
            },
            ..Target::default()
        };
        assert_eq!(
            request_candidates(&t_mem_worker, "shared", 1, &boxes),
            vec!["worker-01".to_string()]
        );
        assert_eq!(
            request_candidates(&t_mem_worker, "shared", 2, &boxes),
            vec!["worker-01".to_string(), "worker-02".to_string()]
        );

        let t_mem = Target {
            need: Need {
                mem_mb: Some(20 * 1024),
                ..Need::default()
            },
            ..Target::default()
        };
        assert_eq!(
            request_candidates(&t_mem, "shared", 1, &boxes),
            vec!["worker-01".to_string()]
        );
        assert_eq!(
            request_candidates(&t_mem, "shared", 2, &boxes),
            vec![
                "macos-01".to_string(),
                "worker-01".to_string(),
                "worker-02".to_string(),
            ]
        );

        let t_excl = Target {
            need: Need {
                mem_mb: Some(30 * 1024),
                ..Need::default()
            },
            ..Target::default()
        };
        assert_eq!(
            request_candidates(&t_excl, "exclusive", 0, &boxes),
            vec![
                "macos-01".to_string(),
                "worker-01".to_string(),
                "worker-02".to_string(),
            ]
        );
    }

    #[test]
    fn test_need_refusal() {
        let boxes = pool_boxes();

        let t_ok = Target {
            need: Need {
                mem_mb: Some(20 * 1024),
                ..Need::default()
            },
            ..Target::default()
        };
        assert_eq!(need_refusal(&t_ok, "shared", 1, &boxes), None);

        let t_fail = Target {
            cls: Some("worker".to_string()),
            need: Need {
                mem_mb: Some(40 * 1024),
                ..Need::default()
            },
            ..Target::default()
        };
        assert_eq!(
            need_refusal(&t_fail, "shared", 1, &boxes).as_deref(),
            Some(
                "no box satisfies --need mem=40g: \
                 worker-01: gives 32g memory to this job (need 40g); \
                 worker-02: gives 15g memory to this job (need 40g)"
            )
        );
    }

    #[test]
    fn test_drain_refusal_with_need() {
        let mut boxes = pool_boxes();
        let t_arm = Target {
            need: Need {
                arch: Some("arm64".to_string()),
                ..Need::default()
            },
            ..Target::default()
        };

        // Only the box that satisfies the need is in drain mode.
        boxes.get_mut("macos-01").unwrap().mode = "drain".to_string();
        let msg = drain_refusal(&t_arm, "shared", 1, &boxes);
        assert!(msg.as_deref().is_some_and(|m| m.contains("macos-01")));

        // Only the boxes that do not satisfy the need are in drain mode.
        boxes.get_mut("macos-01").unwrap().mode = "shared".to_string();
        boxes.get_mut("worker-01").unwrap().mode = "drain".to_string();
        boxes.get_mut("worker-02").unwrap().mode = "drain".to_string();
        assert_eq!(drain_refusal(&t_arm, "shared", 1, &boxes), None);
    }

    #[test]
    fn test_load_queue_config_pin_hint() {
        let dir = temp_dir("pin-hint-qconf");

        // Absent queue.conf gives the defaults.
        let def_cfg = load_queue_config(&dir);
        assert!(def_cfg.pin_hint);
        assert_eq!(def_cfg.pin_hint_min, 300);
        assert!(def_cfg.extra.is_empty());

        // Valid pin_hint=off and pin_hint_min=10m values.
        fs::write(dir.join("queue.conf"), "pin_hint=off\npin_hint_min=10m\n").unwrap();
        let off_cfg = load_queue_config(&dir);
        assert!(!off_cfg.pin_hint);
        assert_eq!(off_cfg.pin_hint_min, 600);
        assert!(off_cfg.extra.is_empty());

        // Bad pin_hint value keeps the default true.
        fs::write(dir.join("queue.conf"), "pin_hint=maybe\n").unwrap();
        let bad_cfg = load_queue_config(&dir);
        assert!(bad_cfg.pin_hint);
        assert_eq!(bad_cfg.pin_hint_min, 300);
        assert!(bad_cfg.extra.is_empty());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_load_queue_config_est_hint_low() {
        let dir = temp_dir("est-hint-low-qconf");

        // Absent queue.conf gives the default 0.5.
        let def_cfg = load_queue_config(&dir);
        assert!((def_cfg.est_hint_low - 0.5).abs() < 1e-9);
        assert!(def_cfg.extra.is_empty());

        // Valid fractional value.
        fs::write(dir.join("queue.conf"), "est_hint_low=0.3\n").unwrap();
        let low_cfg = load_queue_config(&dir);
        assert!((low_cfg.est_hint_low - 0.3).abs() < 1e-9);
        assert!(low_cfg.extra.is_empty());

        // Zero turns the low hint off.
        fs::write(dir.join("queue.conf"), "est_hint_low=0\n").unwrap();
        let zero_cfg = load_queue_config(&dir);
        assert!(zero_cfg.est_hint_low.abs() < 1e-9);
        assert!(zero_cfg.extra.is_empty());

        // Bad values keep the default 0.5.
        for bad in ["1", "-0.1", "abc"] {
            fs::write(dir.join("queue.conf"), format!("est_hint_low={bad}\n")).unwrap();
            let bad_cfg = load_queue_config(&dir);
            assert!(
                (bad_cfg.est_hint_low - 0.5).abs() < 1e-9,
                "bad value '{bad}' must keep default"
            );
            assert!(bad_cfg.extra.is_empty());
        }

        let _ = fs::remove_dir_all(&dir);
    }
}
