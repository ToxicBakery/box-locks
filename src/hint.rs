//! Hints for a pinned request when a different box can start it earlier.

use std::collections::BTreeMap;

use serde_json::{Map, Value};

use crate::clock::{hhmm, iso};
use crate::config::{self, BoxConfig, QueueConfig};
use crate::model::{Request, RunningJob};
use crate::schedule;
use crate::views;

/// A different box that can start a pinned request earlier.
#[derive(Debug, Clone, PartialEq)]
pub struct PinHint {
    pub pinned_box: String,
    pub pinned_eta: Option<f64>,
    pub other_box: String,
    pub other_eta: f64,
    pub any_list: Vec<String>,
    pub local_folder: bool,
}

impl PinHint {
    /// Return the JSON object for this hint.
    pub fn to_json(&self) -> Value {
        let mut out = Map::new();
        out.insert("box".to_string(), Value::String(self.other_box.clone()));
        out.insert("eta".to_string(), Value::String(iso(self.other_eta)));
        out.insert(
            "any".to_string(),
            Value::Array(self.any_list.iter().cloned().map(Value::String).collect()),
        );
        out.insert("local_folder".to_string(), Value::Bool(self.local_folder));
        Value::Object(out)
    }
}

fn with_req(waiting: &[Request], req: &Request) -> Vec<Request> {
    let mut out = waiting.to_vec();
    if let Some(pos) = out.iter().position(|r| r.id == req.id) {
        out[pos] = req.clone();
    } else {
        out.push(req.clone());
    }
    out
}

/// Return a hint when a different box can start a pinned shared request earlier.
pub fn pin_hint(
    now: f64,
    boxes: &BTreeMap<String, BoxConfig>,
    running: &[RunningJob],
    waiting: &[Request],
    req: &Request,
    qconf: &QueueConfig,
) -> Option<PinHint> {
    if !qconf.pin_hint || req.kind != "shared" || !req.target.pinned() {
        return None;
    }
    let pinned_name = req.target.boxes.as_ref()?.first()?.as_str();
    let pinned_cfg = boxes.get(pinned_name)?;

    let mut others: Vec<String> = Vec::new();
    for (name, box_cfg) in boxes {
        if name == pinned_name {
            continue;
        }
        if !req
            .target
            .tags
            .iter()
            .all(|tag| box_cfg.tags.iter().any(|bt| bt == tag))
        {
            continue;
        }
        let ok = if !req.target.need.is_empty() {
            config::need_miss(&req.target.need, box_cfg, &req.kind, req.slots).is_none()
        } else {
            !pinned_cfg.arch.is_empty()
                && box_cfg.os == pinned_cfg.os
                && box_cfg.arch == pinned_cfg.arch
        };
        if ok {
            others.push(name.clone());
        }
    }
    if others.is_empty() {
        return None;
    }

    let wa = with_req(waiting, req);
    let plan_a = schedule::plan(now, boxes, running, &wa, qconf);
    let entry_a = plan_a.entries.get(&req.id)?;
    if entry_a.box_name.is_some() && schedule::starts_now(&plan_a, &req.id, now) {
        return None;
    }
    let pinned_eta = entry_a.eta;

    let mut req_b = req.clone();
    let mut box_list = Vec::with_capacity(1 + others.len());
    box_list.push(pinned_name.to_string());
    box_list.extend(others);
    req_b.target.boxes = Some(box_list);
    req_b.reserved_box = None;
    req_b.frozen = false;

    let wb = with_req(waiting, &req_b);
    let plan_b = schedule::plan(now, boxes, running, &wb, qconf);
    let entry_b = plan_b.entries.get(&req.id)?;

    let other_box = entry_b.box_name.as_ref()?;
    if other_box == pinned_name {
        return None;
    }
    let other_eta = entry_b.eta?;
    if !pinned_eta.is_none_or(|ta| ta - other_eta >= qconf.pin_hint_min as f64) {
        return None;
    }

    let pinned_box = pinned_name.to_string();
    let other_box = other_box.clone();
    let any_list = vec![pinned_box.clone(), other_box.clone()];
    let local_folder = pinned_cfg.preserve_cwd || pinned_cfg.transport == "local";

    Some(PinHint {
        pinned_box,
        pinned_eta,
        other_box,
        other_eta,
        any_list,
        local_folder,
    })
}

/// Format two hint lines with no prefix and no final period.
pub fn pin_hint_lines(
    hint: &PinHint,
    subject: &str,
    boxes: &BTreeMap<String, BoxConfig>,
    now: f64,
) -> Vec<String> {
    let pinned_eta_part = match hint.pinned_eta {
        Some(eta) => format!("ETA {}, in {}", hhmm(eta), views::rel_duration(eta, now)),
        None => "ETA unknown".to_string(),
    };
    let other_eta_part = if (hint.other_eta - now).abs() <= 1.0 {
        "now".to_string()
    } else {
        format!("at {}", hhmm(hint.other_eta))
    };
    let other_facts = boxes
        .get(&hint.other_box)
        .map(BoxConfig::facts_text)
        .unwrap_or_default();

    let line1 = format!(
        "{subject} is pinned to {} ({pinned_eta_part}); {} ({other_facts}) can start it {other_eta_part}",
        hint.pinned_box, hint.other_box
    );
    let any_text = hint.any_list.join(",");
    let line2 = if hint.local_folder {
        format!(
            "{} does not have the local work folder of {}; \
             if the job can run there, use --any {any_text} \
             with --push LOCAL:REMOTE for its files and --pull REMOTE:LOCAL for its results",
            hint.other_box, hint.pinned_box
        )
    } else {
        format!(
            "if the job does not need {}, use --any {any_text}",
            hint.pinned_box
        )
    };
    vec![line1, line2]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Need, Target};

    const NOW: f64 = 1_800_000_000.0;

    fn make_box(name: &str, os: &str, arch: &str, slots: usize) -> BoxConfig {
        let mut cfg = BoxConfig::default_for(name);
        cfg.mode = "shared".to_string();
        cfg.os = os.to_string();
        cfg.arch = arch.to_string();
        cfg.slots = slots;
        cfg.transport = "ssh".to_string();
        cfg.preserve_cwd = false;
        cfg
    }

    fn make_req(id: &str, pinned_box: &str) -> Request {
        Request {
            id: id.to_string(),
            seq: 1,
            agent: "agent-a".to_string(),
            project: String::new(),
            label: String::new(),
            kind: "shared".to_string(),
            slots: 1,
            est_s: 1800,
            hard_s: 2400,
            target: Target {
                boxes: Some(vec![pinned_box.to_string()]),
                cls: None,
                tags: Vec::new(),
                need: Need::default(),
                extra: Map::new(),
            },
            prefer: None,
            allow_io: false,
            limit_free: false,
            settle_s: 0,
            pid: 100,
            pid_start: 1,
            cwd: "/work".to_string(),
            cmd: "true".to_string(),
            submitted: NOW,
            wait_until: None,
            heartbeat: NOW,
            priority: 0,
            round: 0,
            frozen: false,
            sub: 0,
            reserved_box: None,
            state: "waiting".to_string(),
            box_name: None,
            started: None,
            extra: Map::new(),
        }
    }

    fn make_job(box_name: &str, est_s: i64) -> RunningJob {
        RunningJob {
            id: Some("j1".to_string()),
            agent: Some("other-agent".to_string()),
            project: String::new(),
            kind: "shared".to_string(),
            label: String::new(),
            box_name: box_name.to_string(),
            slots: 1,
            start: NOW,
            est_s,
            hard_s: est_s + 600,
            allow_io: false,
            foreign: false,
            approximate: false,
        }
    }

    fn two_linux_boxes() -> BTreeMap<String, BoxConfig> {
        let mut boxes = BTreeMap::new();
        boxes.insert(
            "worker-01".to_string(),
            make_box("worker-01", "linux", "x86_64", 2),
        );
        boxes.insert(
            "worker-02".to_string(),
            make_box("worker-02", "linux", "x86_64", 2),
        );
        boxes
    }

    #[test]
    fn test_pin_hint_busy_pinned_free_other() {
        let boxes = two_linux_boxes();
        let running = vec![make_job("worker-01", 3600), make_job("worker-01", 3600)];
        let req = make_req("q1", "worker-01");
        let qconf = QueueConfig::default();

        let hint = pin_hint(NOW, &boxes, &running, &[], &req, &qconf).expect("hint");
        assert_eq!(hint.pinned_box, "worker-01");
        assert_eq!(hint.pinned_eta, Some(NOW + 3600.0));
        assert_eq!(hint.other_box, "worker-02");
        assert_eq!(hint.other_eta, NOW);
        assert_eq!(
            hint.any_list,
            vec!["worker-01".to_string(), "worker-02".to_string()]
        );
        assert!(!hint.local_folder);

        let jv = hint.to_json();
        assert_eq!(jv["box"], "worker-02");
        assert_eq!(jv["eta"], iso(NOW));
        assert_eq!(jv["any"], serde_json::json!(["worker-01", "worker-02"]));
        assert_eq!(jv["local_folder"], Value::Bool(false));
    }

    #[test]
    fn test_pin_hint_free_pinned_none() {
        let boxes = two_linux_boxes();
        let req = make_req("q1", "worker-01");
        let qconf = QueueConfig::default();

        assert_eq!(pin_hint(NOW, &boxes, &[], &[], &req, &qconf), None);
    }

    #[test]
    fn test_pin_hint_arch_checks() {
        let running = vec![make_job("worker-01", 3600), make_job("worker-01", 3600)];
        let req = make_req("q1", "worker-01");
        let qconf = QueueConfig::default();

        // Other box has arm64 arch.
        let mut boxes_arm = two_linux_boxes();
        boxes_arm.get_mut("worker-02").unwrap().arch = "arm64".to_string();
        assert_eq!(pin_hint(NOW, &boxes_arm, &running, &[], &req, &qconf), None);

        // Other box has empty arch.
        let mut boxes_empty_other = two_linux_boxes();
        boxes_empty_other.get_mut("worker-02").unwrap().arch.clear();
        assert_eq!(
            pin_hint(NOW, &boxes_empty_other, &running, &[], &req, &qconf),
            None
        );

        // Pinned box has empty arch.
        let mut boxes_empty_pinned = two_linux_boxes();
        boxes_empty_pinned.get_mut("worker-01").unwrap().arch.clear();
        assert_eq!(
            pin_hint(NOW, &boxes_empty_pinned, &running, &[], &req, &qconf),
            None
        );
    }

    #[test]
    fn test_pin_hint_with_need() {
        let running = vec![make_job("worker-01", 3600), make_job("worker-01", 3600)];
        let qconf = QueueConfig::default();

        let mut req = make_req("q1", "worker-01");
        req.target.need = Need {
            mem_mb: Some(20 * 1024),
            ..Need::default()
        };

        // worker-02 gives 15 GB per slot, below 20 GB.
        let mut boxes = two_linux_boxes();
        boxes.get_mut("worker-01").unwrap().mem_gb = Some(64);
        boxes.get_mut("worker-02").unwrap().mem_gb = Some(30);
        assert_eq!(pin_hint(NOW, &boxes, &running, &[], &req, &qconf), None);

        // worker-02 gives 32 GB per slot, enough for 20 GB.
        boxes.get_mut("worker-02").unwrap().mem_gb = Some(64);
        let hint = pin_hint(NOW, &boxes, &running, &[], &req, &qconf).expect("hint");
        assert_eq!(hint.other_box, "worker-02");

        // Request need has no arch, so arm64 with 32 GB per slot matches.
        boxes.get_mut("worker-02").unwrap().arch = "arm64".to_string();
        let hint_arm = pin_hint(NOW, &boxes, &running, &[], &req, &qconf).expect("hint");
        assert_eq!(hint_arm.other_box, "worker-02");
    }

    #[test]
    fn test_pin_hint_min_threshold() {
        let boxes = two_linux_boxes();
        let req = make_req("q1", "worker-01");
        let qconf = QueueConfig::default();

        // worker-02 starts 3m earlier, below pin_hint_min of 5m.
        let running_3m = vec![
            make_job("worker-01", 600),
            make_job("worker-01", 600),
            make_job("worker-02", 420),
            make_job("worker-02", 420),
        ];
        assert_eq!(pin_hint(NOW, &boxes, &running_3m, &[], &req, &qconf), None);

        // worker-02 starts 10m earlier, above pin_hint_min of 5m.
        let running_10m = vec![
            make_job("worker-01", 900),
            make_job("worker-01", 900),
            make_job("worker-02", 300),
            make_job("worker-02", 300),
        ];
        let hint = pin_hint(NOW, &boxes, &running_10m, &[], &req, &qconf).expect("hint");
        assert_eq!(hint.other_box, "worker-02");
        assert_eq!(hint.pinned_eta, Some(NOW + 900.0));
        assert_eq!(hint.other_eta, NOW + 300.0);
    }

    #[test]
    fn test_pin_hint_disabled_exclusive_and_any() {
        let boxes = two_linux_boxes();
        let running = vec![make_job("worker-01", 3600), make_job("worker-01", 3600)];
        let req = make_req("q1", "worker-01");

        let qoff = QueueConfig {
            pin_hint: false,
            ..QueueConfig::default()
        };
        assert_eq!(pin_hint(NOW, &boxes, &running, &[], &req, &qoff), None);

        let qconf = QueueConfig::default();
        let mut req_excl = make_req("q2", "worker-01");
        req_excl.kind = "exclusive".to_string();
        req_excl.slots = 0;
        assert_eq!(pin_hint(NOW, &boxes, &running, &[], &req_excl, &qconf), None);

        let mut req_any = make_req("q3", "worker-01");
        req_any.target.boxes = Some(vec!["worker-01".to_string(), "worker-02".to_string()]);
        assert_eq!(pin_hint(NOW, &boxes, &running, &[], &req_any, &qconf), None);
    }

    #[test]
    fn test_pin_hint_pinned_box_off_no_until() {
        let mut boxes = two_linux_boxes();
        boxes.get_mut("worker-01").unwrap().mode = "off".to_string();
        boxes.get_mut("worker-01").unwrap().mode_until = None;
        let req = make_req("q1", "worker-01");
        let qconf = QueueConfig::default();

        let hint = pin_hint(NOW, &boxes, &[], &[], &req, &qconf).expect("hint");
        assert_eq!(hint.pinned_eta, None);
        assert_eq!(hint.other_box, "worker-02");
        assert_eq!(hint.other_eta, NOW);
    }

    #[test]
    fn test_pin_hint_other_box_drain() {
        let mut boxes = two_linux_boxes();
        boxes.get_mut("worker-02").unwrap().mode = "drain".to_string();
        let running = vec![make_job("worker-01", 3600), make_job("worker-01", 3600)];
        let req = make_req("q1", "worker-01");
        let qconf = QueueConfig::default();

        assert_eq!(pin_hint(NOW, &boxes, &running, &[], &req, &qconf), None);
    }

    #[test]
    fn test_pin_hint_missing_tag() {
        let mut boxes = two_linux_boxes();
        boxes
            .get_mut("worker-01")
            .unwrap()
            .tags
            .push("gpu".to_string());
        let running = vec![make_job("worker-01", 3600), make_job("worker-01", 3600)];
        let mut req = make_req("q1", "worker-01");
        req.target.tags.push("gpu".to_string());
        let qconf = QueueConfig::default();

        assert_eq!(pin_hint(NOW, &boxes, &running, &[], &req, &qconf), None);
    }

    #[test]
    fn test_pin_hint_does_not_mutate_waiting() {
        let boxes = two_linux_boxes();
        let running = vec![make_job("worker-01", 3600), make_job("worker-01", 3600)];
        let mut req_other = make_req("q1", "worker-01");
        req_other.seq = 1;
        let mut req = make_req("q2", "worker-01");
        req.seq = 2;
        let waiting = vec![req_other, req.clone()];
        let before = waiting.clone();
        let qconf = QueueConfig::default();

        let hint = pin_hint(NOW, &boxes, &running, &waiting, &req, &qconf);
        assert!(hint.is_some());
        assert_eq!(waiting, before);
    }

    #[test]
    fn test_pin_hint_lines_eta_formats() {
        let mut boxes = two_linux_boxes();
        boxes.get_mut("worker-02").unwrap().mem_gb = Some(30);
        boxes.get_mut("worker-02").unwrap().threads = Some(16);
        let facts = boxes["worker-02"].facts_text();

        // Known ETA and immediate start on other box.
        let h_now = PinHint {
            pinned_box: "worker-01".to_string(),
            pinned_eta: Some(NOW + 3600.0),
            other_box: "worker-02".to_string(),
            other_eta: NOW,
            any_list: vec!["worker-01".to_string(), "worker-02".to_string()],
            local_folder: false,
        };
        let lines_now = pin_hint_lines(&h_now, "q5", &boxes, NOW);
        assert_eq!(lines_now.len(), 2);
        assert_eq!(
            lines_now[0],
            format!(
                "q5 is pinned to worker-01 (ETA {}, in 1h); worker-02 ({facts}) can start it now",
                hhmm(NOW + 3600.0)
            )
        );

        // Known ETA and later start on other box.
        let h_later = PinHint {
            pinned_box: "worker-01".to_string(),
            pinned_eta: Some(NOW + 3600.0),
            other_box: "worker-02".to_string(),
            other_eta: NOW + 600.0,
            any_list: vec!["worker-01".to_string(), "worker-02".to_string()],
            local_folder: false,
        };
        let lines_later = pin_hint_lines(&h_later, "this job", &boxes, NOW);
        assert_eq!(lines_later.len(), 2);
        assert_eq!(
            lines_later[0],
            format!(
                "this job is pinned to worker-01 (ETA {}, in 1h); \
                 worker-02 ({facts}) can start it at {}",
                hhmm(NOW + 3600.0),
                hhmm(NOW + 600.0)
            )
        );

        // Unknown ETA on pinned box.
        let h_unknown = PinHint {
            pinned_box: "worker-01".to_string(),
            pinned_eta: None,
            other_box: "worker-02".to_string(),
            other_eta: NOW,
            any_list: vec!["worker-01".to_string(), "worker-02".to_string()],
            local_folder: false,
        };
        let lines_unknown = pin_hint_lines(&h_unknown, "this job", &boxes, NOW);
        assert_eq!(lines_unknown.len(), 2);
        assert_eq!(
            lines_unknown[0],
            format!(
                "this job is pinned to worker-01 (ETA unknown); \
                 worker-02 ({facts}) can start it now"
            )
        );
    }

    #[test]
    fn test_pin_hint_local_folder_lines() {
        let running = vec![make_job("worker-01", 3600), make_job("worker-01", 3600)];
        let req = make_req("q1", "worker-01");
        let qconf = QueueConfig::default();

        // Case (a1): preserve_cwd is true.
        let mut boxes_cwd = two_linux_boxes();
        boxes_cwd.get_mut("worker-01").unwrap().preserve_cwd = true;
        let h_cwd = pin_hint(NOW, &boxes_cwd, &running, &[], &req, &qconf).expect("hint");
        assert!(h_cwd.local_folder);
        let lines_cwd = pin_hint_lines(&h_cwd, "q1", &boxes_cwd, NOW);
        assert_eq!(lines_cwd.len(), 2);
        assert_eq!(
            lines_cwd[1],
            "worker-02 does not have the local work folder of worker-01; \
             if the job can run there, use --any worker-01,worker-02 \
             with --push LOCAL:REMOTE for its files and --pull REMOTE:LOCAL for its results"
        );

        // Case (a2): transport is local.
        let mut boxes_local = two_linux_boxes();
        boxes_local.get_mut("worker-01").unwrap().transport = "local".to_string();
        let h_local = pin_hint(NOW, &boxes_local, &running, &[], &req, &qconf).expect("hint");
        assert!(h_local.local_folder);
        let lines_local = pin_hint_lines(&h_local, "q1", &boxes_local, NOW);
        assert_eq!(lines_local.len(), 2);
        assert_eq!(lines_local[1], lines_cwd[1]);

        // Case (b): transport is ssh and preserve_cwd is false.
        let boxes_ssh = two_linux_boxes();
        let h_ssh = pin_hint(NOW, &boxes_ssh, &running, &[], &req, &qconf).expect("hint");
        assert!(!h_ssh.local_folder);
        let lines_ssh = pin_hint_lines(&h_ssh, "q1", &boxes_ssh, NOW);
        assert_eq!(lines_ssh.len(), 2);
        assert_eq!(
            lines_ssh[1],
            "if the job does not need worker-01, use --any worker-01,worker-02"
        );
    }
}
