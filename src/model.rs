//! Data model for the box queue state and schedule.

use std::collections::BTreeMap;

use serde_json::{Map, Value};

use crate::clock::{iso, parse_iso};

fn require_object<'a>(value: &'a Value, name: &str) -> Result<&'a Map<String, Value>, String> {
    value
        .as_object()
        .ok_or_else(|| format!("{name} must be a dict"))
}

fn req_key<'a>(data: &'a Map<String, Value>, key: &str) -> Result<&'a Value, String> {
    data.get(key)
        .ok_or_else(|| format!("key '{key}' is absent"))
}

fn as_str(value: &Value, key: &str) -> Result<String, String> {
    value
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| format!("key '{key}' must be a string"))
}

fn as_opt_str(value: Option<&Value>, key: &str) -> Result<Option<String>, String> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(v) => Ok(Some(as_str(v, key)?)),
    }
}

fn as_i64(value: &Value, key: &str) -> Result<i64, String> {
    if value.is_boolean() {
        return Err(format!("key '{key}' must be an int"));
    }
    value
        .as_i64()
        .ok_or_else(|| format!("key '{key}' must be an int"))
}

fn as_u64(value: &Value, key: &str) -> Result<u64, String> {
    if value.is_boolean() {
        return Err(format!("key '{key}' must be an int"));
    }
    value
        .as_u64()
        .ok_or_else(|| format!("key '{key}' must be an int"))
}

fn as_bool(value: &Value, key: &str) -> Result<bool, String> {
    value
        .as_bool()
        .ok_or_else(|| format!("key '{key}' must be a bool"))
}

fn as_str_list(value: &Value, key: &str) -> Result<Vec<String>, String> {
    let arr = value
        .as_array()
        .ok_or_else(|| format!("key '{key}' must be a list of strings"))?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item
            .as_str()
            .ok_or_else(|| format!("key '{key}' must be a list of strings"))?;
        out.push(s.to_string());
    }
    Ok(out)
}

fn as_opt_str_list(value: Option<&Value>, key: &str) -> Result<Option<Vec<String>>, String> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(v) => Ok(Some(as_str_list(v, key)?)),
    }
}

fn as_time(value: &Value, key: &str) -> Result<f64, String> {
    let text = as_str(value, key)?;
    parse_iso(&text)
}

fn as_opt_time(value: Option<&Value>, key: &str) -> Result<Option<f64>, String> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(v) => Ok(Some(as_time(v, key)?)),
    }
}

fn to_opt_iso(value: Option<f64>) -> Value {
    match value {
        None => Value::Null,
        Some(t) => Value::String(iso(t)),
    }
}

fn merge_extra(out: &mut Map<String, Value>, extra: &Map<String, Value>) {
    for (k, v) in extra {
        if !out.contains_key(k) {
            out.insert(k.clone(), v.clone());
        }
    }
}

fn collect_extra(data: &Map<String, Value>, known: &[&str]) -> Map<String, Value> {
    let mut extra = Map::new();
    for (k, v) in data {
        if !known.contains(&k.as_str()) {
            extra.insert(k.clone(), v.clone());
        }
    }
    extra
}

/// Return the short text of a size: "<N>g" for a multiple of 1024 MB, else "<N>m".
pub fn size_text(mb: u64) -> String {
    if mb.is_multiple_of(1024) {
        format!("{}g", mb / 1024)
    } else {
        format!("{mb}m")
    }
}

/// Needs of a job that a candidate box must satisfy.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Need {
    pub os: Option<String>,
    pub arch: Option<String>,
    pub mem_mb: Option<u64>,
    pub threads: Option<usize>,
    pub gpu: Option<String>,
    pub vram_mb: Option<u64>,
}

impl Need {
    pub fn is_empty(&self) -> bool {
        self.os.is_none()
            && self.arch.is_none()
            && self.mem_mb.is_none()
            && self.threads.is_none()
            && self.gpu.is_none()
            && self.vram_mb.is_none()
    }

    pub fn text(&self) -> String {
        let mut parts = Vec::new();
        if let Some(ref os) = self.os {
            parts.push(format!("os={os}"));
        }
        if let Some(ref arch) = self.arch {
            parts.push(format!("arch={arch}"));
        }
        if let Some(mem_mb) = self.mem_mb {
            parts.push(format!("mem={}", size_text(mem_mb)));
        }
        if let Some(threads) = self.threads {
            parts.push(format!("threads={threads}"));
        }
        if let Some(ref gpu) = self.gpu {
            parts.push(format!("gpu={gpu}"));
        }
        if let Some(vram_mb) = self.vram_mb {
            parts.push(format!("vram={}", size_text(vram_mb)));
        }
        parts.join(",")
    }

    pub fn to_json(&self) -> Value {
        let mut out = Map::new();
        if let Some(ref os) = self.os {
            out.insert("os".to_string(), Value::String(os.clone()));
        }
        if let Some(ref arch) = self.arch {
            out.insert("arch".to_string(), Value::String(arch.clone()));
        }
        if let Some(mem_mb) = self.mem_mb {
            out.insert("mem_mb".to_string(), Value::from(mem_mb));
        }
        if let Some(threads) = self.threads {
            out.insert("threads".to_string(), Value::from(threads as u64));
        }
        if let Some(ref gpu) = self.gpu {
            out.insert("gpu".to_string(), Value::String(gpu.clone()));
        }
        if let Some(vram_mb) = self.vram_mb {
            out.insert("vram_mb".to_string(), Value::from(vram_mb));
        }
        Value::Object(out)
    }

    pub fn from_json(value: &Value) -> Result<Self, String> {
        let data = require_object(value, "need")?;
        let os = as_opt_str(data.get("os"), "os")?;
        let arch = as_opt_str(data.get("arch"), "arch")?;
        let mem_mb = match data.get("mem_mb") {
            None | Some(Value::Null) => None,
            Some(v) => Some(as_u64(v, "mem_mb")?),
        };
        let threads = match data.get("threads") {
            None | Some(Value::Null) => None,
            Some(v) => Some(
                usize::try_from(as_u64(v, "threads")?)
                    .map_err(|_| "key 'threads' out of range".to_string())?,
            ),
        };
        let gpu = as_opt_str(data.get("gpu"), "gpu")?;
        let vram_mb = match data.get("vram_mb") {
            None | Some(Value::Null) => None,
            Some(v) => Some(as_u64(v, "vram_mb")?),
        };
        Ok(Self {
            os,
            arch,
            mem_mb,
            threads,
            gpu,
            vram_mb,
        })
    }
}

/// Box selection target of a request.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Target {
    pub boxes: Option<Vec<String>>,
    pub cls: Option<String>,
    pub tags: Vec<String>,
    pub need: Need,
    pub extra: Map<String, Value>,
}

impl Target {
    pub fn pinned(&self) -> bool {
        matches!(&self.boxes, Some(b) if b.len() == 1) && self.cls.is_none()
    }

    pub fn text(&self) -> String {
        let mut parts = Vec::new();
        if let Some(ref b) = self.boxes {
            if b.len() == 1 {
                parts.push(b[0].clone());
            } else if !b.is_empty() {
                parts.push(format!("any({})", b.join(",")));
            }
        }
        if let Some(ref c) = self.cls {
            parts.push(format!("@{c}"));
        }
        for tag in &self.tags {
            parts.push(format!("+{tag}"));
        }
        if !self.need.is_empty() {
            parts.push(format!("need({})", self.need.text()));
        }
        parts.join(" ")
    }

    pub fn to_json(&self) -> Value {
        let mut out = Map::new();
        out.insert(
            "boxes".to_string(),
            match &self.boxes {
                None => Value::Null,
                Some(b) => Value::Array(b.iter().cloned().map(Value::String).collect()),
            },
        );
        out.insert(
            "class".to_string(),
            match &self.cls {
                None => Value::Null,
                Some(c) => Value::String(c.clone()),
            },
        );
        out.insert(
            "tags".to_string(),
            Value::Array(self.tags.iter().cloned().map(Value::String).collect()),
        );
        if !self.need.is_empty() {
            out.insert("need".to_string(), self.need.to_json());
        }
        merge_extra(&mut out, &self.extra);
        Value::Object(out)
    }

    pub fn from_json(value: &Value) -> Result<Self, String> {
        let data = require_object(value, "target")?;
        let boxes = as_opt_str_list(data.get("boxes"), "boxes")?;
        let cls = as_opt_str(data.get("class"), "class")?;
        let tags = match data.get("tags") {
            None => Vec::new(),
            Some(v) => as_str_list(v, "tags")?,
        };
        let need = match data.get("need") {
            None | Some(Value::Null) => Need::default(),
            Some(v) => Need::from_json(v)?,
        };
        let extra = collect_extra(data, &["boxes", "class", "tags", "need"]);
        Ok(Self {
            boxes,
            cls,
            tags,
            need,
            extra,
        })
    }
}

/// Queued or active job request stored in queue.json.
#[derive(Debug, Clone, PartialEq)]
pub struct Request {
    pub id: String,
    pub seq: i64,
    pub agent: String,
    pub project: String,
    pub label: String,
    pub kind: String,
    pub slots: usize,
    pub est_s: i64,
    pub hard_s: i64,
    pub target: Target,
    pub prefer: Option<String>,
    pub allow_io: bool,
    pub limit_free: bool,
    pub settle_s: i64,
    pub pid: i32,
    pub pid_start: u64,
    pub cwd: String,
    pub cmd: String,
    pub submitted: f64,
    pub wait_until: Option<f64>,
    pub heartbeat: f64,
    pub priority: i64,
    pub round: i64,
    pub frozen: bool,
    pub sub: i64,
    pub reserved_box: Option<String>,
    pub state: String,
    pub box_name: Option<String>,
    pub started: Option<f64>,
    pub extra: Map<String, Value>,
}

const REQUEST_KEYS: &[&str] = &[
    "id",
    "seq",
    "agent",
    "project",
    "label",
    "kind",
    "slots",
    "est_s",
    "hard_s",
    "target",
    "prefer",
    "allow_io",
    "limit_free",
    "settle_s",
    "pid",
    "pid_start",
    "cwd",
    "cmd",
    "submitted",
    "wait_until",
    "heartbeat",
    "priority",
    "round",
    "frozen",
    "sub",
    "reserved_box",
    "state",
    "box",
    "started",
];

impl Request {
    pub fn to_json(&self) -> Value {
        let mut out = Map::new();
        out.insert("id".to_string(), Value::String(self.id.clone()));
        out.insert("seq".to_string(), Value::from(self.seq));
        out.insert("agent".to_string(), Value::String(self.agent.clone()));
        out.insert("project".to_string(), Value::String(self.project.clone()));
        out.insert("label".to_string(), Value::String(self.label.clone()));
        out.insert("kind".to_string(), Value::String(self.kind.clone()));
        out.insert("slots".to_string(), Value::from(self.slots as u64));
        out.insert("est_s".to_string(), Value::from(self.est_s));
        out.insert("hard_s".to_string(), Value::from(self.hard_s));
        out.insert("target".to_string(), self.target.to_json());
        out.insert(
            "prefer".to_string(),
            self.prefer
                .as_ref()
                .map(|s| Value::String(s.clone()))
                .unwrap_or(Value::Null),
        );
        out.insert("allow_io".to_string(), Value::Bool(self.allow_io));
        out.insert("limit_free".to_string(), Value::Bool(self.limit_free));
        out.insert("settle_s".to_string(), Value::from(self.settle_s));
        out.insert("pid".to_string(), Value::from(self.pid));
        out.insert("pid_start".to_string(), Value::from(self.pid_start));
        out.insert("cwd".to_string(), Value::String(self.cwd.clone()));
        out.insert("cmd".to_string(), Value::String(self.cmd.clone()));
        out.insert("submitted".to_string(), Value::String(iso(self.submitted)));
        out.insert("wait_until".to_string(), to_opt_iso(self.wait_until));
        out.insert("heartbeat".to_string(), Value::String(iso(self.heartbeat)));
        out.insert("priority".to_string(), Value::from(self.priority));
        out.insert("round".to_string(), Value::from(self.round));
        out.insert("frozen".to_string(), Value::Bool(self.frozen));
        out.insert("sub".to_string(), Value::from(self.sub));
        out.insert(
            "reserved_box".to_string(),
            self.reserved_box
                .as_ref()
                .map(|s| Value::String(s.clone()))
                .unwrap_or(Value::Null),
        );
        out.insert("state".to_string(), Value::String(self.state.clone()));
        out.insert(
            "box".to_string(),
            self.box_name
                .as_ref()
                .map(|s| Value::String(s.clone()))
                .unwrap_or(Value::Null),
        );
        out.insert("started".to_string(), to_opt_iso(self.started));
        merge_extra(&mut out, &self.extra);
        Value::Object(out)
    }

    pub fn from_json(value: &Value) -> Result<Self, String> {
        let data = require_object(value, "request")?;
        let kind = as_str(req_key(data, "kind")?, "kind")?;
        if kind != "shared" && kind != "exclusive" {
            return Err(format!("invalid request kind: '{kind}'"));
        }
        let state = match data.get("state") {
            None => "waiting".to_string(),
            Some(v) => as_str(v, "state")?,
        };
        if state != "waiting" && state != "running" {
            return Err(format!("invalid request state: '{state}'"));
        }

        let slots_raw = as_i64(req_key(data, "slots")?, "slots")?;
        let slots = usize::try_from(slots_raw).map_err(|_| "key 'slots' must be non-negative")?;
        let pid_raw = as_i64(req_key(data, "pid")?, "pid")?;
        let pid = i32::try_from(pid_raw).map_err(|_| "key 'pid' out of range")?;

        let extra = collect_extra(data, REQUEST_KEYS);
        Ok(Self {
            id: as_str(req_key(data, "id")?, "id")?,
            seq: as_i64(req_key(data, "seq")?, "seq")?,
            agent: as_str(req_key(data, "agent")?, "agent")?,
            project: as_opt_str(data.get("project"), "project")?.unwrap_or_default(),
            label: as_str(req_key(data, "label")?, "label")?,
            kind,
            slots,
            est_s: as_i64(req_key(data, "est_s")?, "est_s")?,
            hard_s: as_i64(req_key(data, "hard_s")?, "hard_s")?,
            target: Target::from_json(req_key(data, "target")?)?,
            prefer: as_opt_str(data.get("prefer"), "prefer")?,
            allow_io: match data.get("allow_io") {
                None => false,
                Some(v) => as_bool(v, "allow_io")?,
            },
            limit_free: match data.get("limit_free") {
                None => false,
                Some(v) => as_bool(v, "limit_free")?,
            },
            settle_s: match data.get("settle_s") {
                None => 0,
                Some(v) => as_i64(v, "settle_s")?,
            },
            pid,
            pid_start: as_u64(req_key(data, "pid_start")?, "pid_start")?,
            cwd: as_str(req_key(data, "cwd")?, "cwd")?,
            cmd: as_str(req_key(data, "cmd")?, "cmd")?,
            submitted: as_time(req_key(data, "submitted")?, "submitted")?,
            wait_until: as_opt_time(data.get("wait_until"), "wait_until")?,
            heartbeat: as_time(req_key(data, "heartbeat")?, "heartbeat")?,
            priority: match data.get("priority") {
                None => 0,
                Some(v) => as_i64(v, "priority")?,
            },
            round: match data.get("round") {
                None => 0,
                Some(v) => as_i64(v, "round")?,
            },
            frozen: match data.get("frozen") {
                None => false,
                Some(v) => as_bool(v, "frozen")?,
            },
            sub: match data.get("sub") {
                None => 0,
                Some(v) => as_i64(v, "sub")?,
            },
            reserved_box: as_opt_str(data.get("reserved_box"), "reserved_box")?,
            state,
            box_name: as_opt_str(data.get("box"), "box")?,
            started: as_opt_time(data.get("started"), "started")?,
            extra,
        })
    }
}

/// Scheduler view of an active job on a box.
#[derive(Debug, Clone, PartialEq)]
pub struct RunningJob {
    pub id: Option<String>,
    pub agent: Option<String>,
    pub project: String,
    pub kind: String,
    pub label: String,
    pub box_name: String,
    pub slots: usize,
    pub start: f64,
    pub est_s: i64,
    pub hard_s: i64,
    pub allow_io: bool,
    pub foreign: bool,
    pub approximate: bool,
}

/// Record of a cancelled or removed request.
#[derive(Debug, Clone, PartialEq)]
pub struct Tombstone {
    pub id: String,
    pub reason: String,
    pub at: f64,
    pub code: i32,
    pub extra: Map<String, Value>,
}

impl Tombstone {
    pub fn new(id: impl Into<String>, reason: impl Into<String>, at: f64, code: i32) -> Self {
        Self {
            id: id.into(),
            reason: reason.into(),
            at,
            code,
            extra: Map::new(),
        }
    }

    pub fn to_json(&self) -> Value {
        let mut out = Map::new();
        out.insert("id".to_string(), Value::String(self.id.clone()));
        out.insert("reason".to_string(), Value::String(self.reason.clone()));
        out.insert("at".to_string(), Value::String(iso(self.at)));
        out.insert("code".to_string(), Value::from(self.code));
        merge_extra(&mut out, &self.extra);
        Value::Object(out)
    }

    pub fn from_json(value: &Value) -> Result<Self, String> {
        let data = require_object(value, "tombstone")?;
        let code_raw = match data.get("code") {
            None => 75,
            Some(v) => as_i64(v, "code")?,
        };
        let code = i32::try_from(code_raw).map_err(|_| "key 'code' out of range")?;
        let extra = collect_extra(data, &["id", "reason", "at", "code"]);
        Ok(Self {
            id: as_str(req_key(data, "id")?, "id")?,
            reason: as_str(req_key(data, "reason")?, "reason")?,
            at: as_time(req_key(data, "at")?, "at")?,
            code,
            extra,
        })
    }
}

/// Scheduled forecast for one queued request.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PlanEntry {
    pub id: Option<String>,
    pub box_name: Option<String>,
    pub eta: Option<f64>,
    pub eta_end: Option<f64>,
    pub eta_latest: Option<f64>,
    pub position: usize,
    pub position_on_box: usize,
    pub reason: Option<String>,
    pub approximate: bool,
}

/// Full schedule computed by a scheduler pass.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Plan {
    pub entries: BTreeMap<String, PlanEntry>,
    pub order: Vec<String>,
    pub freeze: BTreeMap<String, String>,
}

/// Parsed command-line options for box-run.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RunArgs {
    pub positional: Option<String>,
    pub any_list: Option<Vec<String>>,
    pub tags: Vec<String>,
    pub need: Vec<String>,
    pub kind: String,
    pub slots: Option<usize>,
    pub est_text: Option<String>,
    pub wait_text: Option<String>,
    pub project: Option<String>,
    pub label: String,
    pub prefer: Option<String>,
    pub allow_io: bool,
    pub settle_text: Option<String>,
    pub agent: Option<String>,
    pub push: Vec<String>,
    pub pull: Vec<String>,
    pub cmd: String,
    pub cwd: Option<String>,
    pub quiet: bool,
}

/// Persistent state stored in queue.json.
#[derive(Debug, Clone, PartialEq)]
pub struct QueueState {
    pub version: i64,
    pub next_seq: i64,
    pub reset_epoch: i64,
    pub requests: Vec<Request>,
    pub tombstones: Vec<Tombstone>,
    pub extra: Map<String, Value>,
}

impl Default for QueueState {
    fn default() -> Self {
        Self {
            version: 1,
            next_seq: 1,
            reset_epoch: 0,
            requests: Vec::new(),
            tombstones: Vec::new(),
            extra: Map::new(),
        }
    }
}

impl QueueState {
    pub fn find(&self, req_id: &str) -> Option<&Request> {
        self.requests.iter().find(|r| r.id == req_id)
    }

    pub fn find_mut(&mut self, req_id: &str) -> Option<&mut Request> {
        self.requests.iter_mut().find(|r| r.id == req_id)
    }

    pub fn waiting(&self) -> Vec<Request> {
        self.requests
            .iter()
            .filter(|r| r.state == "waiting")
            .cloned()
            .collect()
    }

    pub fn running(&self) -> Vec<Request> {
        self.requests
            .iter()
            .filter(|r| r.state == "running")
            .cloned()
            .collect()
    }

    pub fn new_id(&mut self) -> (String, i64) {
        let seq = self.next_seq;
        self.next_seq += 1;
        (format!("q{seq}"), seq)
    }

    pub fn to_json(&self) -> Value {
        let mut out = Map::new();
        out.insert("version".to_string(), Value::from(self.version));
        out.insert("next_seq".to_string(), Value::from(self.next_seq));
        out.insert("reset_epoch".to_string(), Value::from(self.reset_epoch));
        out.insert(
            "requests".to_string(),
            Value::Array(self.requests.iter().map(Request::to_json).collect()),
        );
        out.insert(
            "tombstones".to_string(),
            Value::Array(self.tombstones.iter().map(Tombstone::to_json).collect()),
        );
        merge_extra(&mut out, &self.extra);
        Value::Object(out)
    }

    pub fn from_json(value: &Value) -> Result<Self, String> {
        let data = require_object(value, "queue_state")?;
        let version = as_i64(req_key(data, "version")?, "version")?;
        if version != 1 {
            return Err(format!("unsupported queue state version: {version}"));
        }
        let next_seq = as_i64(req_key(data, "next_seq")?, "next_seq")?;
        let reset_epoch = as_i64(req_key(data, "reset_epoch")?, "reset_epoch")?;

        let raw_requests = req_key(data, "requests")?
            .as_array()
            .ok_or_else(|| "key 'requests' must be a list".to_string())?;
        let mut requests = Vec::with_capacity(raw_requests.len());
        for item in raw_requests {
            requests.push(Request::from_json(item)?);
        }

        let raw_tombstones = req_key(data, "tombstones")?
            .as_array()
            .ok_or_else(|| "key 'tombstones' must be a list".to_string())?;
        let mut tombstones = Vec::with_capacity(raw_tombstones.len());
        for item in raw_tombstones {
            tombstones.push(Tombstone::from_json(item)?);
        }

        let extra = collect_extra(
            data,
            &[
                "version",
                "next_seq",
                "reset_epoch",
                "requests",
                "tombstones",
            ],
        );
        Ok(Self {
            version,
            next_seq,
            reset_epoch,
            requests,
            tombstones,
            extra,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_target_text_and_pinned() {
        let pinned = Target {
            boxes: Some(vec!["worker-01".to_string()]),
            cls: None,
            tags: vec![],
            need: Need::default(),
            extra: Map::new(),
        };
        assert!(pinned.pinned());
        assert_eq!(pinned.text(), "worker-01");

        let cls_tag = Target {
            boxes: None,
            cls: Some("worker".to_string()),
            tags: vec!["gpu".to_string()],
            need: Need::default(),
            extra: Map::new(),
        };
        assert!(!cls_tag.pinned());
        assert_eq!(cls_tag.text(), "@worker +gpu");

        let any = Target {
            boxes: Some(vec!["a".to_string(), "b".to_string()]),
            cls: None,
            tags: vec![],
            need: Need::default(),
            extra: Map::new(),
        };
        assert!(!any.pinned());
        assert_eq!(any.text(), "any(a,b)");
    }

    #[test]
    fn test_need_text_and_is_empty() {
        let empty = Need::default();
        assert!(empty.is_empty());
        assert_eq!(empty.text(), "");

        let only_os = Need {
            os: Some("linux".to_string()),
            ..Need::default()
        };
        assert!(!only_os.is_empty());
        assert_eq!(only_os.text(), "os=linux");

        let only_arch = Need {
            arch: Some("x86_64".to_string()),
            ..Need::default()
        };
        assert!(!only_arch.is_empty());
        assert_eq!(only_arch.text(), "arch=x86_64");

        let mem_m = Need {
            mem_mb: Some(512),
            ..Need::default()
        };
        assert!(!mem_m.is_empty());
        assert_eq!(mem_m.text(), "mem=512m");

        let mem_g = Need {
            mem_mb: Some(20480),
            ..Need::default()
        };
        assert!(!mem_g.is_empty());
        assert_eq!(mem_g.text(), "mem=20g");

        let only_threads = Need {
            threads: Some(8),
            ..Need::default()
        };
        assert!(!only_threads.is_empty());
        assert_eq!(only_threads.text(), "threads=8");

        let only_gpu = Need {
            gpu: Some("nvidia".to_string()),
            ..Need::default()
        };
        assert!(!only_gpu.is_empty());
        assert_eq!(only_gpu.text(), "gpu=nvidia");

        let only_vram = Need {
            vram_mb: Some(16384),
            ..Need::default()
        };
        assert!(!only_vram.is_empty());
        assert_eq!(only_vram.text(), "vram=16g");

        let all = Need {
            os: Some("darwin".to_string()),
            arch: Some("arm64".to_string()),
            mem_mb: Some(20480),
            threads: Some(4),
            gpu: Some("apple".to_string()),
            vram_mb: Some(512),
        };
        assert!(!all.is_empty());
        assert_eq!(
            all.text(),
            "os=darwin,arch=arm64,mem=20g,threads=4,gpu=apple,vram=512m"
        );
    }

    #[test]
    fn test_need_json_round_trip_and_errors() {
        let full = Need {
            os: Some("linux".to_string()),
            arch: Some("x86_64".to_string()),
            mem_mb: Some(20480),
            threads: Some(8),
            ..Need::default()
        };
        let encoded = full.to_json();
        assert_eq!(
            encoded,
            json!({
                "os": "linux",
                "arch": "x86_64",
                "mem_mb": 20480,
                "threads": 8
            })
        );
        assert_eq!(Need::from_json(&encoded).unwrap(), full);

        let partial = Need {
            mem_mb: Some(512),
            ..Need::default()
        };
        let partial_json = partial.to_json();
        assert_eq!(partial_json, json!({"mem_mb": 512}));
        assert_eq!(Need::from_json(&partial_json).unwrap(), partial);

        assert_eq!(Need::from_json(&json!({})).unwrap(), Need::default());
        assert!(Need::from_json(&json!("bad")).is_err());
        assert!(Need::from_json(&json!({"os": 1})).is_err());
        assert!(Need::from_json(&json!({"mem_mb": "20g"})).is_err());
        assert!(Need::from_json(&json!({"mem_mb": -1})).is_err());
        assert!(Need::from_json(&json!({"threads": true})).is_err());
        assert!(Need::from_json(&json!({"threads": -2})).is_err());
        assert!(Need::from_json(&json!({"gpu": 1})).is_err());
        assert!(Need::from_json(&json!({"vram_mb": "16g"})).is_err());
        assert!(Need::from_json(&json!({"vram_mb": true})).is_err());
        assert!(Need::from_json(&json!({"vram_mb": -1})).is_err());
    }

    #[test]
    fn test_need_and_target_gpu_json_round_trip_and_compat() {
        let with_gpu = Need {
            os: Some("linux".to_string()),
            gpu: Some("nvidia".to_string()),
            vram_mb: Some(16384),
            ..Need::default()
        };
        let need_json = with_gpu.to_json();
        assert_eq!(
            need_json,
            json!({"os": "linux", "gpu": "nvidia", "vram_mb": 16384})
        );
        assert_eq!(Need::from_json(&need_json).unwrap(), with_gpu);

        let target = Target {
            boxes: None,
            cls: Some("worker".to_string()),
            tags: vec![],
            need: with_gpu.clone(),
            extra: Map::new(),
        };
        let target_json = target.to_json();
        assert_eq!(
            target_json["need"],
            json!({"os": "linux", "gpu": "nvidia", "vram_mb": 16384})
        );
        assert_eq!(Target::from_json(&target_json).unwrap(), target);
        assert_eq!(
            target.text(),
            "@worker need(os=linux,gpu=nvidia,vram=16g)"
        );

        // Old Need JSON with no gpu or vram_mb key loads with None.
        let old_need = Need::from_json(&json!({"arch": "x86_64", "mem_mb": 20480})).unwrap();
        assert_eq!(old_need.arch.as_deref(), Some("x86_64"));
        assert_eq!(old_need.mem_mb, Some(20480));
        assert_eq!(old_need.gpu, None);
        assert_eq!(old_need.vram_mb, None);

        // Old Target JSON with no need key loads with empty Need.
        let old_target =
            Target::from_json(&json!({"boxes": ["worker-01"], "class": null, "tags": []}))
                .unwrap();
        assert!(old_target.need.is_empty());

        // Full QueueState JSON from before this task loads with no error.
        let old_state_json = json!({
            "version": 1,
            "next_seq": 3,
            "reset_epoch": 0,
            "requests": [
                {
                    "id": "q1",
                    "seq": 1,
                    "agent": "a1",
                    "label": "build",
                    "kind": "shared",
                    "slots": 1,
                    "est_s": 600,
                    "hard_s": 1200,
                    "target": {
                        "boxes": null,
                        "class": "worker",
                        "tags": [],
                        "need": {"arch": "x86_64", "mem_mb": 20480}
                    },
                    "pid": 100,
                    "pid_start": 10,
                    "cwd": "/tmp",
                    "cmd": "true",
                    "submitted": "2026-12-14T10:00:00+00:00",
                    "heartbeat": "2026-12-14T10:00:05+00:00"
                },
                {
                    "id": "q2",
                    "seq": 2,
                    "agent": "a2",
                    "label": "test",
                    "kind": "shared",
                    "slots": 1,
                    "est_s": 300,
                    "hard_s": 900,
                    "target": {"boxes": ["worker-02"], "class": null, "tags": []},
                    "pid": 101,
                    "pid_start": 11,
                    "cwd": "/tmp",
                    "cmd": "true",
                    "submitted": "2026-12-14T10:01:00+00:00",
                    "heartbeat": "2026-12-14T10:01:05+00:00"
                }
            ],
            "tombstones": []
        });
        let loaded = QueueState::from_json(&old_state_json).unwrap();
        assert_eq!(loaded.requests.len(), 2);
        assert_eq!(loaded.requests[0].target.need.gpu, None);
        assert_eq!(loaded.requests[0].target.need.vram_mb, None);
        assert!(loaded.requests[1].target.need.is_empty());
    }

    #[test]
    fn test_target_need_json() {
        let plain = Target {
            boxes: Some(vec!["worker-01".to_string()]),
            cls: None,
            tags: vec![],
            need: Need::default(),
            extra: Map::new(),
        };
        let plain_json = plain.to_json();
        assert!(plain_json.get("need").is_none());

        let with_need = Target {
            boxes: None,
            cls: Some("worker".to_string()),
            tags: vec![],
            need: Need {
                arch: Some("x86_64".to_string()),
                mem_mb: Some(20480),
                ..Need::default()
            },
            extra: Map::new(),
        };
        let encoded = with_need.to_json();
        assert_eq!(encoded["need"], json!({"arch": "x86_64", "mem_mb": 20480}));
        let decoded = Target::from_json(&encoded).unwrap();
        assert_eq!(decoded, with_need);
        assert!(decoded.extra.is_empty());

        let old_json = json!({"boxes": ["workstation"], "class": null, "tags": []});
        let loaded = Target::from_json(&old_json).unwrap();
        assert!(loaded.need.is_empty());
        assert!(loaded.extra.is_empty());
    }

    #[test]
    fn test_target_text_with_need() {
        let with_cls = Target {
            boxes: None,
            cls: Some("worker".to_string()),
            tags: vec![],
            need: Need {
                mem_mb: Some(20480),
                ..Need::default()
            },
            extra: Map::new(),
        };
        assert_eq!(with_cls.text(), "@worker need(mem=20g)");

        let only_need = Target {
            boxes: None,
            cls: None,
            tags: vec![],
            need: Need {
                arch: Some("x86_64".to_string()),
                ..Need::default()
            },
            extra: Map::new(),
        };
        assert_eq!(only_need.text(), "need(arch=x86_64)");
    }

    #[test]
    fn test_queue_state_round_trip_preserves_extra() {
        let raw = json!({
            "version": 1,
            "next_seq": 5,
            "reset_epoch": 2,
            "future_top": "keep",
            "requests": [{
                "id": "q4",
                "seq": 4,
                "agent": "a1",
                "label": "lbl",
                "kind": "shared",
                "slots": 1,
                "est_s": 600,
                "hard_s": 1200,
                "target": {"boxes": ["workstation"], "class": null, "tags": [], "x": 1},
                "pid": 42,
                "pid_start": 999,
                "cwd": "/tmp",
                "cmd": "true",
                "submitted": "2026-12-14T10:00:00+00:00",
                "heartbeat": "2026-12-14T10:00:05+00:00",
                "future_req": true
            }],
            "tombstones": [{
                "id": "q3",
                "reason": "done",
                "at": "2026-12-14T09:50:00+00:00",
                "future_tomb": 7
            }]
        });

        let state = QueueState::from_json(&raw).unwrap();
        assert_eq!(state.requests.len(), 1);
        assert_eq!(state.tombstones[0].code, 75);
        let serialized = state.to_json();
        assert_eq!(serialized["future_top"], "keep");
        assert_eq!(serialized["requests"][0]["future_req"], true);
        assert_eq!(serialized["requests"][0]["target"]["x"], 1);
        assert_eq!(serialized["tombstones"][0]["future_tomb"], 7);
    }
}
