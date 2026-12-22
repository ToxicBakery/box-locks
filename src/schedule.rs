//! Queue order, time helpers, and placement for the scheduler.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};

use crate::config::{candidates as target_candidates, need_miss, BoxConfig, QueueConfig};
use crate::duration::format_duration;
use crate::model::{Plan, PlanEntry, Request, RunningJob};

pub type Interval = (f64, f64, usize);
const NOW_EPS: f64 = 1e-6;

fn order_key(req: &Request) -> (i64, i64, u8, i64, i64) {
    (
        -req.priority,
        req.sub,
        if req.frozen { 0 } else { 1 },
        req.round,
        req.seq,
    )
}

/// Return a new list of queued requests in scheduler order.
pub fn queue_order(waiting: &[Request]) -> Vec<Request> {
    let mut out = waiting.to_vec();
    out.sort_by_key(order_key);
    out
}

fn cmp_f64(a: f64, b: f64) -> Ordering {
    a.partial_cmp(&b).unwrap_or(Ordering::Equal)
}

fn sorted_unique_times(mut vals: Vec<f64>) -> Vec<f64> {
    vals.sort_by(|a, b| cmp_f64(*a, *b));
    vals.dedup_by(|a, b| (*a - *b).abs() == 0.0);
    vals
}

/// Return the largest slot sum that covers a point in [t0, t1).
pub fn max_used(timeline: &[Interval], t0: f64, t1: f64) -> usize {
    let mut points = vec![t0];
    if t1 > t0 {
        for &(start, _end, _used) in timeline {
            if t0 < start && start < t1 {
                points.push(start);
            }
        }
    }
    let points = sorted_unique_times(points);

    let mut peak = 0usize;
    for point in points {
        let used: usize = timeline
            .iter()
            .filter(|&&(start, end, _)| start <= point && point < end)
            .map(|&(_, _, slots)| slots)
            .sum();
        if used > peak {
            peak = used;
        }
    }
    peak
}

/// Return the first time >= t0 with need free slots for length seconds.
pub fn earliest_fit(
    timeline: &[Interval],
    t0: f64,
    length: f64,
    need: usize,
    slots: usize,
) -> Option<f64> {
    if need > slots {
        return None;
    }
    let mut cands = vec![t0];
    for &(_start, end, _used) in timeline {
        if end >= t0 {
            cands.push(end);
        }
    }
    sorted_unique_times(cands)
        .into_iter()
        .find(|&t| max_used(timeline, t, t + length) + need <= slots)
}

/// Return the latest possible end time of an active job.
pub fn latest_end(job: &RunningJob, qconf: &QueueConfig) -> f64 {
    job.start + (job.hard_s as f64) + (qconf.stop_margin as f64)
}

/// Return the planned end time of an active job at now.
pub fn planned_end(job: &RunningJob, now: f64, qconf: &QueueConfig) -> f64 {
    let end = job.start + (job.est_s as f64);
    if now < end {
        return end;
    }
    let step = (qconf.overrun_step * (job.est_s as f64)).max(qconf.overrun_min as f64);
    let k = ((now - end) / step).floor() + 1.0;
    latest_end(job, qconf).min(end + k * step)
}

/// Return the poll interval in seconds for eta at now.
pub fn poll_after(eta: Option<f64>, now: f64) -> i64 {
    let Some(t) = eta else {
        return 600;
    };
    let remaining = t - now;
    if remaining <= 120.0 {
        return 30;
    }
    (remaining / 4.0).clamp(30.0, 900.0) as i64
}

fn is_now(t: f64, now: f64) -> bool {
    t <= now + NOW_EPS
}

fn open_at(box_cfg: &BoxConfig, now: f64) -> Option<f64> {
    if box_cfg.mode == "shared" || box_cfg.mode == "exclusive-only" {
        return Some(now);
    }
    if box_cfg.mode == "drain" {
        return None;
    }
    if let Some(until) = box_cfg.mode_until {
        if until > now {
            return Some(until);
        }
    }
    None
}

fn has_interval(timeline: &[Interval], t0: f64, t1: f64) -> bool {
    timeline
        .iter()
        .any(|&(start, end, slots)| slots > 0 && start < t1 && end > t0)
}

fn fit_time(
    timeline: &[Interval],
    t0: f64,
    length: f64,
    need: usize,
    slots: usize,
    settle_s: i64,
) -> Option<f64> {
    let t = earliest_fit(timeline, t0, length, need, slots)?;
    if settle_s <= 0 {
        return Some(t);
    }
    let settle_f = settle_s as f64;
    let mut cands = vec![t];
    for &(_start, end, _used) in timeline {
        if end >= t {
            cands.push(end);
        }
        let shifted = end + settle_f;
        if shifted >= t {
            cands.push(shifted);
        }
    }
    for cand in sorted_unique_times(cands) {
        if has_interval(timeline, cand - settle_f, cand) {
            continue;
        }
        if max_used(timeline, cand, cand + length) + need <= slots {
            return Some(cand);
        }
    }
    None
}

fn box_skip_reason(
    box_cfg: &BoxConfig,
    req: &Request,
    box_open_at: Option<f64>,
    now: f64,
) -> Option<String> {
    if box_cfg.mode == "drain" {
        return Some(format!("{} is draining (no new jobs)", box_cfg.name));
    }
    if box_cfg.mode == "exclusive-only" && req.kind == "shared" {
        return Some(format!("{} takes only exclusive jobs", box_cfg.name));
    }
    if box_open_at.is_none() {
        if let Some(until) = box_cfg.mode_until {
            if until <= now {
                return Some(format!(
                    "{}: owner time passed (mode {})",
                    box_cfg.name, box_cfg.mode
                ));
            }
        }
        if box_cfg.mode == "hold" {
            return Some(format!("{} is held by the owner", box_cfg.name));
        }
        return Some(format!("{} is off", box_cfg.name));
    }
    let need = need_slots(req, box_cfg);
    if req.kind == "shared" && need > box_cfg.slots {
        return Some(format!(
            "needs {need} slots; {} has {}",
            box_cfg.name, box_cfg.slots
        ));
    }
    let limit = box_cfg.max_est(&req.kind).unwrap_or(0);
    if req.est_s > limit {
        let est_text = format_duration(req.est_s as f64);
        let limit_text = format_duration(limit as f64);
        return Some(format!(
            "est {est_text} is above max_est_{} {limit_text} on {}",
            req.kind, box_cfg.name
        ));
    }
    None
}

fn need_slots(req: &Request, box_cfg: &BoxConfig) -> usize {
    if req.kind == "shared" {
        req.slots.max(1)
    } else {
        box_cfg.slots
    }
}

fn agent_limit_reason(in_use: usize, need: usize, limit: usize) -> String {
    if need <= 1 {
        format!("agent limit: {in_use} slots in use")
    } else if in_use == 0 {
        format!("agent limit: needs {need} slots (max_slots_per_agent={limit})")
    } else {
        format!(
            "agent limit: {in_use} slots in use, needs {need} (max_slots_per_agent={limit})"
        )
    }
}

fn agent_limit_eta(
    ends: &[(f64, usize)],
    in_use: usize,
    need: usize,
    limit: usize,
) -> Option<f64> {
    if need > limit {
        return None;
    }
    let required_free = (in_use + need).saturating_sub(limit);
    if required_free == 0 {
        return None;
    }
    let mut ordered = ends.to_vec();
    ordered.sort_by(|a, b| cmp_f64(a.0, b.0));
    let mut freed = 0usize;
    for (end, slots) in ordered {
        freed += slots;
        if freed >= required_free {
            return Some(end);
        }
    }
    None
}

fn add_reservation(
    timeline: &mut Vec<Interval>,
    now: f64,
    t: f64,
    req: &Request,
    box_cfg: &BoxConfig,
    length: Option<f64>,
) -> Vec<Interval> {
    let mut added = Vec::new();
    if req.settle_s > 0 && !is_now(t, now) {
        let settle_start = now.max(t - (req.settle_s as f64));
        if settle_start < t {
            added.push((settle_start, t, box_cfg.slots));
        }
    }
    let span = length.unwrap_or(req.est_s as f64);
    added.push((t, t + span, need_slots(req, box_cfg)));
    timeline.extend_from_slice(&added);
    added
}

fn remove_intervals(timeline: &mut Vec<Interval>, intervals: &[Interval]) {
    for item in intervals {
        if let Some(pos) = timeline.iter().position(|x| x == item) {
            timeline.remove(pos);
        }
    }
}

#[derive(Debug, Clone)]
struct Choice {
    t: f64,
    prefer_rank: u8,
    reservations: usize,
    box_name: String,
}

impl Choice {
    fn is_better_than(&self, other: &Choice) -> bool {
        match cmp_f64(self.t, other.t) {
            Ordering::Less => true,
            Ordering::Greater => false,
            Ordering::Equal => (self.prefer_rank, self.reservations, &self.box_name)
                < (other.prefer_rank, other.reservations, &other.box_name),
        }
    }
}

/// Calculate a pure placement plan for all queued requests at now.
pub fn plan(
    now: f64,
    boxes: &BTreeMap<String, BoxConfig>,
    running: &[RunningJob],
    waiting: &[Request],
    qconf: &QueueConfig,
) -> Plan {
    let mut timelines: BTreeMap<String, Vec<Interval>> = boxes
        .keys()
        .map(|name| (name.clone(), Vec::new()))
        .collect();
    let mut box_approx: HashMap<String, bool> =
        boxes.keys().map(|name| (name.clone(), false)).collect();
    let open_times: HashMap<String, Option<f64>> = boxes
        .iter()
        .map(|(name, cfg)| (name.clone(), open_at(cfg, now)))
        .collect();

    let mut agent_box_slots: HashMap<(String, String), usize> = HashMap::new();
    let mut agent_box_ends: HashMap<(String, String), Vec<(f64, usize)>> = HashMap::new();
    for job in running {
        if let Some(tl) = timelines.get_mut(&job.box_name) {
            let end = planned_end(job, now, qconf).max(now + 60.0);
            tl.push((job.start, end, job.slots));
            if job.approximate {
                box_approx.insert(job.box_name.clone(), true);
            }
        }
        if job.kind == "shared" && !job.foreign {
            if let Some(ref agent) = job.agent {
                let pair = (agent.clone(), job.box_name.clone());
                *agent_box_slots.entry(pair.clone()).or_insert(0) += job.slots;
                agent_box_ends
                    .entry(pair)
                    .or_default()
                    .push((planned_end(job, now, qconf), job.slots));
            }
        }
    }

    let ordered = queue_order(waiting);
    let order_ids: Vec<String> = ordered.iter().map(|r| r.id.clone()).collect();
    let mut reservations: HashMap<String, usize> =
        boxes.keys().map(|name| (name.clone(), 0)).collect();
    let mut entries: BTreeMap<String, PlanEntry> = BTreeMap::new();
    let mut freeze: BTreeMap<String, String> = BTreeMap::new();
    let mut placed_intervals: HashMap<String, Vec<Interval>> = HashMap::new();
    let mut sticky_items: Vec<(Request, Vec<String>)> = Vec::new();
    let mut freeze_open = true;

    for req in &ordered {
        let cands = target_candidates(&req.target, boxes);
        if cands.is_empty() {
            entries.insert(
                req.id.clone(),
                PlanEntry {
                    id: Some(req.id.clone()),
                    reason: Some("no box matches the target".to_string()),
                    ..PlanEntry::default()
                },
            );
            continue;
        }

        let mut need_cands: Vec<String> = Vec::new();
        let mut need_causes: Vec<String> = Vec::new();
        for name in cands {
            match need_miss(&req.target.need, &boxes[&name], &req.kind, req.slots) {
                None => need_cands.push(name),
                Some(cause) => need_causes.push(cause),
            }
        }
        if need_cands.is_empty() {
            entries.insert(
                req.id.clone(),
                PlanEntry {
                    id: Some(req.id.clone()),
                    reason: Some(format!(
                        "no box satisfies the need: {}",
                        need_causes.join("; ")
                    )),
                    ..PlanEntry::default()
                },
            );
            continue;
        }
        let cands = need_cands;

        // The sticky box rule applies only while the reserved box can take the request.
        let mut sticky_box = req.reserved_box.clone();
        if let Some(ref sb) = sticky_box {
            let still_valid = cands.iter().any(|c| c == sb)
                && boxes
                    .get(sb)
                    .and_then(|b| {
                        let oa = open_times.get(sb).copied().flatten();
                        if box_skip_reason(b, req, oa, now).is_none() {
                            Some(())
                        } else {
                            None
                        }
                    })
                    .is_some();
            if !still_valid {
                sticky_box = None;
            }
        }

        let mut reasons: Vec<String> = Vec::new();
        let mut limit_blocked: Vec<(String, usize, usize, usize)> = Vec::new();
        let mut best: Option<Choice> = None;

        for name in &cands {
            let box_cfg = &boxes[name];
            let oa = open_times.get(name).copied().flatten();
            if let Some(skip_reason) = box_skip_reason(box_cfg, req, oa, now) {
                reasons.push(skip_reason);
                continue;
            }
            if let Some(ref sb) = sticky_box {
                if name != sb {
                    reasons.push(format!("{name} cannot start now (reserved on {sb})"));
                    continue;
                }
            }
            let need = need_slots(req, box_cfg);
            let in_use = *agent_box_slots
                .get(&(req.agent.clone(), name.clone()))
                .unwrap_or(&0);
            let max_slots = box_cfg.effective_max_slots(qconf);
            if req.kind == "shared" && !req.limit_free && in_use + need > max_slots {
                limit_blocked.push((name.clone(), in_use, need, max_slots));
                reasons.push(agent_limit_reason(in_use, need, max_slots));
                continue;
            }
            let box_open = oa.expect("open_at must be Some when not skipped");
            let tl = &timelines[name];
            let Some(t) = fit_time(
                tl,
                now.max(box_open),
                req.hard_s as f64,
                need,
                box_cfg.slots,
                req.settle_s,
            ) else {
                reasons.push(format!("{name} has no free slots"));
                continue;
            };
            let cand_choice = Choice {
                t,
                prefer_rank: if req.prefer.as_deref() == Some(name.as_str()) {
                    0
                } else {
                    1
                },
                reservations: reservations[name],
                box_name: name.clone(),
            };
            if best
                .as_ref()
                .is_none_or(|cur| cand_choice.is_better_than(cur))
            {
                best = Some(cand_choice);
            }
        }

        if let Some(chosen_choice) = best {
            let chosen = chosen_choice.box_name;
            let eta = chosen_choice.t;
            let added = add_reservation(
                timelines.get_mut(&chosen).expect("box timeline"),
                now,
                eta,
                req,
                &boxes[&chosen],
                None,
            );
            placed_intervals.insert(req.id.clone(), added);
            *reservations.get_mut(&chosen).expect("box res") += 1;
            let approx = *box_approx.get(&chosen).unwrap_or(&false) && !is_now(eta, now);
            entries.insert(
                req.id.clone(),
                PlanEntry {
                    id: Some(req.id.clone()),
                    box_name: Some(chosen.clone()),
                    eta: Some(eta),
                    eta_end: Some(eta + (req.est_s as f64)),
                    eta_latest: None,
                    position: 0,
                    position_on_box: 0,
                    reason: None,
                    approximate: approx,
                },
            );
            if req.kind == "shared" && is_now(eta, now) {
                let need = need_slots(req, &boxes[&chosen]);
                let pair = (req.agent.clone(), chosen.clone());
                *agent_box_slots.entry(pair.clone()).or_insert(0) += need;
                agent_box_ends
                    .entry(pair)
                    .or_default()
                    .push((eta + (req.est_s as f64), need));
            }
            let near = eta - now <= (qconf.freeze_window as f64) + NOW_EPS;
            if !req.frozen && near && freeze_open {
                freeze.insert(req.id.clone(), chosen);
            }
            if !(req.frozen || (near && freeze_open)) {
                freeze_open = false;
            }
        } else if !limit_blocked.is_empty() && limit_blocked.len() == reasons.len() {
            let mut eta_cands: Vec<f64> = Vec::new();
            for &(ref bname, in_use, need, max_slots) in &limit_blocked {
                if let Some(list) = agent_box_ends.get(&(req.agent.clone(), bname.clone())) {
                    if let Some(t) = agent_limit_eta(list, in_use, need, max_slots) {
                        eta_cands.push(t);
                    }
                }
            }
            let eta = eta_cands.into_iter().reduce(f64::min);
            let (_, shown_used, shown_need, shown_limit) = limit_blocked[0];
            entries.insert(
                req.id.clone(),
                PlanEntry {
                    id: Some(req.id.clone()),
                    box_name: None,
                    eta,
                    approximate: eta.is_some(),
                    reason: Some(agent_limit_reason(shown_used, shown_need, shown_limit)),
                    ..PlanEntry::default()
                },
            );
        } else {
            entries.insert(
                req.id.clone(),
                PlanEntry {
                    id: Some(req.id.clone()),
                    box_name: None,
                    eta: None,
                    reason: Some(reasons.join("; ")),
                    ..PlanEntry::default()
                },
            );
        }

        if sticky_box.is_some() {
            sticky_items.push((req.clone(), cands));
        }
    }

    // Move a frozen request to a different box only when it starts now.
    for (req, cands) in sticky_items {
        let already_now = entries
            .get(&req.id)
            .and_then(|e| e.box_name.as_ref().zip(e.eta))
            .is_some_and(|(_, eta)| is_now(eta, now));
        if already_now {
            continue;
        }

        let mut best_now: Option<Choice> = None;
        for name in &cands {
            if req.reserved_box.as_deref() == Some(name.as_str()) {
                continue;
            }
            let box_cfg = &boxes[name];
            let oa = open_times.get(name).copied().flatten();
            if box_skip_reason(box_cfg, &req, oa, now).is_some() {
                continue;
            }
            let need = need_slots(&req, box_cfg);
            let in_use = *agent_box_slots
                .get(&(req.agent.clone(), name.clone()))
                .unwrap_or(&0);
            if req.kind == "shared"
                && !req.limit_free
                && in_use + need > box_cfg.effective_max_slots(qconf)
            {
                continue;
            }
            let box_open = oa.expect("open_at must be Some");
            let Some(t) = fit_time(
                &timelines[name],
                now.max(box_open),
                req.hard_s as f64,
                need,
                box_cfg.slots,
                req.settle_s,
            ) else {
                continue;
            };
            if !is_now(t, now) {
                continue;
            }
            let cand_choice = Choice {
                t,
                prefer_rank: if req.prefer.as_deref() == Some(name.as_str()) {
                    0
                } else {
                    1
                },
                reservations: reservations[name],
                box_name: name.clone(),
            };
            if best_now
                .as_ref()
                .is_none_or(|cur| cand_choice.is_better_than(cur))
            {
                best_now = Some(cand_choice);
            }
        }

        let Some(chosen_choice) = best_now else {
            continue;
        };
        let chosen = chosen_choice.box_name;
        let eta = chosen_choice.t;

        if let Some(prev_box) = entries.get(&req.id).and_then(|e| e.box_name.clone()) {
            if let Some(prev_iv) = placed_intervals.get(&req.id) {
                remove_intervals(timelines.get_mut(&prev_box).expect("tl"), prev_iv);
            }
            *reservations.get_mut(&prev_box).expect("res") -= 1;
        }
        let added = add_reservation(
            timelines.get_mut(&chosen).expect("tl"),
            now,
            eta,
            &req,
            &boxes[&chosen],
            None,
        );
        placed_intervals.insert(req.id.clone(), added);
        *reservations.get_mut(&chosen).expect("res") += 1;
        entries.insert(
            req.id.clone(),
            PlanEntry {
                id: Some(req.id.clone()),
                box_name: Some(chosen.clone()),
                eta: Some(eta),
                eta_end: Some(eta + (req.est_s as f64)),
                eta_latest: None,
                position: 0,
                position_on_box: 0,
                reason: None,
                approximate: false,
            },
        );
        if req.kind == "shared" {
            let need = need_slots(&req, &boxes[&chosen]);
            let pair = (req.agent.clone(), chosen.clone());
            *agent_box_slots.entry(pair.clone()).or_insert(0) += need;
            agent_box_ends
                .entry(pair)
                .or_default()
                .push((eta + (req.est_s as f64), need));
        }
        if !req.frozen && eta - now <= (qconf.freeze_window as f64) + NOW_EPS {
            freeze.insert(req.id.clone(), chosen);
        }
    }

    let mut box_pos: HashMap<String, usize> = HashMap::new();
    for (idx, req_id) in order_ids.iter().enumerate() {
        if let Some(entry) = entries.get_mut(req_id) {
            entry.position = idx + 1;
            if let Some(ref bname) = entry.box_name {
                let rank = box_pos.entry(bname.clone()).or_insert(0);
                *rank += 1;
                entry.position_on_box = *rank;
            }
        }
    }

    Plan {
        entries,
        order: order_ids,
        freeze,
    }
}

/// Return true when the plan starts rid at now.
pub fn starts_now(p: &Plan, rid: &str, now: f64) -> bool {
    let Some(entry) = p.entries.get(rid) else {
        return false;
    };
    match (&entry.box_name, entry.eta) {
        (Some(_), Some(eta)) => is_now(eta, now),
        _ => false,
    }
}

/// Return the latest start time for each queued request, with no backfill.
pub fn plan_latest(
    now: f64,
    boxes: &BTreeMap<String, BoxConfig>,
    running: &[RunningJob],
    waiting: &[Request],
    qconf: &QueueConfig,
    main: &Plan,
) -> BTreeMap<String, Option<f64>> {
    let mut timelines: BTreeMap<String, Vec<Interval>> = boxes
        .keys()
        .map(|name| (name.clone(), Vec::new()))
        .collect();
    let open_times: HashMap<String, Option<f64>> = boxes
        .iter()
        .map(|(name, cfg)| (name.clone(), open_at(cfg, now)))
        .collect();

    for job in running {
        if let Some(tl) = timelines.get_mut(&job.box_name) {
            let end = latest_end(job, qconf).max(now + 60.0);
            tl.push((job.start, end, job.slots));
        }
    }

    let req_by_id: HashMap<&str, &Request> = waiting.iter().map(|r| (r.id.as_str(), r)).collect();
    let mut prev_start: HashMap<String, f64> = HashMap::new();
    let mut result: BTreeMap<String, Option<f64>> = BTreeMap::new();

    for req_id in &main.order {
        let Some(entry) = main.entries.get(req_id) else {
            result.insert(req_id.clone(), None);
            continue;
        };
        let Some(ref box_name) = entry.box_name else {
            result.insert(req_id.clone(), None);
            continue;
        };
        let Some(&req) = req_by_id.get(req_id.as_str()) else {
            result.insert(req_id.clone(), None);
            continue;
        };
        let Some(box_cfg) = boxes.get(box_name) else {
            result.insert(req_id.clone(), None);
            continue;
        };
        let Some(box_open) = open_times.get(box_name).copied().flatten() else {
            result.insert(req_id.clone(), None);
            continue;
        };

        let mut t0 = now.max(box_open);
        if let Some(&prev) = prev_start.get(box_name) {
            t0 = t0.max(prev);
        }

        let Some(t) = fit_time(
            &timelines[box_name],
            t0,
            req.hard_s as f64,
            need_slots(req, box_cfg),
            box_cfg.slots,
            req.settle_s,
        ) else {
            result.insert(req_id.clone(), None);
            continue;
        };

        add_reservation(
            timelines.get_mut(box_name).expect("tl"),
            now,
            t,
            req,
            box_cfg,
            Some(req.hard_s as f64),
        );
        prev_start.insert(box_name.clone(), t);
        result.insert(req_id.clone(), Some(t));
    }

    result
}

/// Return the placement plan with eta_latest set on each entry.
pub fn full_plan(
    now: f64,
    boxes: &BTreeMap<String, BoxConfig>,
    running: &[RunningJob],
    waiting: &[Request],
    qconf: &QueueConfig,
) -> Plan {
    let mut main = plan(now, boxes, running, waiting, qconf);
    let latest = plan_latest(now, boxes, running, waiting, qconf, &main);
    for (req_id, entry) in &mut main.entries {
        entry.eta_latest = latest.get(req_id).copied().flatten();
    }
    main
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Target;

    fn make_req(id: &str, seq: i64, agent: &str, kind: &str, est_s: i64, target_box: &str) -> Request {
        let q = QueueConfig::default();
        Request {
            id: id.to_string(),
            seq,
            agent: agent.to_string(),
            project: String::new(),
            label: String::new(),
            kind: kind.to_string(),
            slots: if kind == "shared" { 1 } else { 2 },
            est_s,
            hard_s: q.hard_s(est_s),
            target: Target {
                boxes: Some(vec![target_box.to_string()]),
                cls: None,
                tags: vec![],
                need: crate::model::Need::default(),
                extra: serde_json::Map::new(),
            },
            prefer: None,
            allow_io: false,
            limit_free: false,
            settle_s: 0,
            pid: 100,
            pid_start: 1,
            cwd: "/tmp".to_string(),
            cmd: "true".to_string(),
            submitted: 1000.0,
            wait_until: None,
            heartbeat: 1000.0,
            priority: 0,
            round: 0,
            frozen: false,
            sub: 0,
            reserved_box: None,
            state: "waiting".to_string(),
            box_name: None,
            started: None,
            extra: serde_json::Map::new(),
        }
    }

    #[test]
    fn test_backfill_example_e1() {
        let now = 1000.0;
        let qconf = QueueConfig::default();
        let mut b = BoxConfig::default_for("worker-01");
        b.mode = "shared".to_string();
        b.slots = 2;
        let mut boxes = BTreeMap::new();
        boxes.insert("worker-01".to_string(), b);

        let running = vec![
            RunningJob {
                id: Some("s1".to_string()),
                agent: Some("A".to_string()),
                project: String::new(),
                kind: "shared".to_string(),
                label: String::new(),
                box_name: "worker-01".to_string(),
                slots: 1,
                start: now,
                est_s: 1200,
                hard_s: 1800,
                allow_io: false,
                foreign: false,
                approximate: false,
            },
            RunningJob {
                id: Some("s2".to_string()),
                agent: Some("B".to_string()),
                project: String::new(),
                kind: "shared".to_string(),
                label: String::new(),
                box_name: "worker-01".to_string(),
                slots: 1,
                start: now,
                est_s: 3000,
                hard_s: 3750,
                allow_io: false,
                foreign: false,
                approximate: false,
            },
        ];

        let x1 = make_req("x1", 1, "C", "exclusive", 1800, "worker-01");
        let s3 = make_req("s3", 2, "A", "shared", 900, "worker-01");
        let s4 = make_req("s4", 3, "B", "shared", 3600, "worker-01");
        let p = full_plan(now, &boxes, &running, &[x1, s3, s4], &qconf);

        assert_eq!(p.entries["x1"].eta, Some(now + 3000.0));
        assert_eq!(p.entries["s3"].eta, Some(now + 1200.0)); // backfill
        assert_eq!(p.entries["s4"].eta, Some(now + 4800.0)); // after x1
    }

    #[test]
    fn test_poll_after_rule() {
        let now = 1000.0;
        assert_eq!(poll_after(None, now), 600);
        assert_eq!(poll_after(Some(now + 60.0), now), 30);
        assert_eq!(poll_after(Some(now + 1200.0), now), 300);
        assert_eq!(poll_after(Some(now + 7200.0), now), 900);
    }

    #[test]
    fn test_multi_slot_shared_placement_and_capacity() {
        let now = 1000.0;
        let qconf = QueueConfig {
            max_slots_per_agent: 4,
            ..QueueConfig::default()
        };

        let mut small = BoxConfig::default_for("small");
        small.mode = "shared".to_string();
        small.cls = "pool".to_string();
        small.slots = 2;

        let mut big = BoxConfig::default_for("big");
        big.mode = "shared".to_string();
        big.cls = "pool".to_string();
        big.slots = 4;

        let mut boxes = BTreeMap::new();
        boxes.insert("small".to_string(), small);
        boxes.insert("big".to_string(), big);

        let running = vec![RunningJob {
            id: Some("r1".to_string()),
            agent: Some("A".to_string()),
            project: String::new(),
            kind: "shared".to_string(),
            label: String::new(),
            box_name: "big".to_string(),
            slots: 2,
            start: now,
            est_s: 1200,
            hard_s: 1800,
            allow_io: false,
            foreign: false,
            approximate: false,
        }];

        // Needs 3 slots from @pool: must skip small (2 slots) and wait on big until r1 finishes.
        let mut q1 = make_req("q1", 1, "B", "shared", 600, "big");
        q1.slots = 3;
        q1.target = Target {
            boxes: None,
            cls: Some("pool".to_string()),
            tags: vec![],
            need: crate::model::Need::default(),
            extra: serde_json::Map::new(),
        };

        // Short 2-slot job on big backfills before q1 (hard_s=660 < 1200).
        let mut q2 = make_req("q2", 2, "C", "shared", 60, "big");
        q2.slots = 2;

        let p = full_plan(now, &boxes, &running, &[q1, q2], &qconf);
        assert_eq!(p.entries["q1"].box_name.as_deref(), Some("big"));
        assert_eq!(p.entries["q1"].eta, Some(now + 1200.0));
        assert_eq!(p.entries["q2"].box_name.as_deref(), Some("big"));
        assert_eq!(p.entries["q2"].eta, Some(now));
    }

    #[test]
    fn test_multi_slot_shared_agent_limit_and_eta() {
        let now = 1000.0;
        let qconf = QueueConfig {
            max_slots_per_agent: 3,
            ..QueueConfig::default()
        };

        let mut b = BoxConfig::default_for("big");
        b.mode = "shared".to_string();
        b.slots = 4;
        let mut boxes = BTreeMap::new();
        boxes.insert("big".to_string(), b);

        // Agent A uses 2 slots across two jobs ending at +600 and +1200.
        let running = vec![
            RunningJob {
                id: Some("r1".to_string()),
                agent: Some("A".to_string()),
                project: String::new(),
                kind: "shared".to_string(),
                label: String::new(),
                box_name: "big".to_string(),
                slots: 1,
                start: now,
                est_s: 600,
                hard_s: 1200,
                allow_io: false,
                foreign: false,
                approximate: false,
            },
            RunningJob {
                id: Some("r2".to_string()),
                agent: Some("A".to_string()),
                project: String::new(),
                kind: "shared".to_string(),
                label: String::new(),
                box_name: "big".to_string(),
                slots: 1,
                start: now,
                est_s: 1200,
                hard_s: 1800,
                allow_io: false,
                foreign: false,
                approximate: false,
            },
        ];

        // A requests 2 slots: 2 + 2 > 3, needs 1 slot freed -> ETA is +600.
        let mut q1 = make_req("q1", 1, "A", "shared", 600, "big");
        q1.slots = 2;

        // A requests 3 slots: 2 + 3 > 3, needs 2 slots freed -> ETA is +1200.
        let mut q2 = make_req("q2", 2, "A", "shared", 600, "big");
        q2.slots = 3;

        // A requests 4 slots: 4 > max_slots_per_agent (3) -> ETA unknown unless limit_free.
        let mut q3 = make_req("q3", 3, "A", "shared", 600, "big");
        q3.slots = 4;

        let mut q4 = make_req("q4", 4, "A", "shared", 600, "big");
        q4.slots = 4;
        q4.limit_free = true;

        let p = full_plan(now, &boxes, &running, &[q1, q2, q3, q4], &qconf);
        assert_eq!(p.entries["q1"].box_name, None);
        assert_eq!(p.entries["q1"].eta, Some(now + 600.0));
        assert_eq!(p.entries["q2"].box_name, None);
        assert_eq!(p.entries["q2"].eta, Some(now + 1200.0));
        assert_eq!(p.entries["q3"].box_name, None);
        assert_eq!(p.entries["q3"].eta, None);
        assert_eq!(p.entries["q4"].box_name.as_deref(), Some("big"));
        assert_eq!(p.entries["q4"].eta, Some(now + 1200.0));
    }

    #[test]
    fn test_plan_with_need() {
        let now = 1000.0;
        let qconf = QueueConfig::default();

        let mut w1 = BoxConfig::default_for("worker-01");
        w1.mode = "shared".to_string();
        w1.os = "linux".to_string();
        w1.arch = "x86_64".to_string();
        w1.mem_gb = Some(32);
        w1.slots = 2;

        let mut w2 = BoxConfig::default_for("worker-02");
        w2.mode = "shared".to_string();
        w2.os = "linux".to_string();
        w2.arch = "x86_64".to_string();
        w2.mem_gb = Some(64);
        w2.slots = 2;

        let mut boxes = BTreeMap::new();
        boxes.insert("worker-01".to_string(), w1);
        boxes.insert("worker-02".to_string(), w2);

        // worker-02 is busy until now + 1200 while worker-01 is free at now.
        let running = vec![RunningJob {
            id: Some("r1".to_string()),
            agent: Some("Z".to_string()),
            project: String::new(),
            kind: "shared".to_string(),
            label: String::new(),
            box_name: "worker-02".to_string(),
            slots: 2,
            start: now,
            est_s: 1200,
            hard_s: 1800,
            allow_io: false,
            foreign: false,
            approximate: false,
        }];

        // q1 needs 20g memory: it must go to worker-02 even though worker-01 is free.
        let mut q1 = make_req("q1", 1, "A", "shared", 600, "worker-01");
        q1.target = Target {
            boxes: None,
            cls: None,
            tags: vec![],
            need: crate::model::Need {
                mem_mb: Some(20 * 1024),
                ..crate::model::Need::default()
            },
            extra: serde_json::Map::new(),
        };

        // q2 needs 64g memory in one slot: no box satisfies it.
        let mut q2 = make_req("q2", 2, "B", "shared", 600, "worker-01");
        q2.target = Target {
            boxes: None,
            cls: None,
            tags: vec![],
            need: crate::model::Need {
                mem_mb: Some(64 * 1024),
                ..crate::model::Need::default()
            },
            extra: serde_json::Map::new(),
        };

        // q3 has no need and belongs to a different agent: it starts on worker-01 at now.
        let mut q3 = make_req("q3", 3, "C", "shared", 600, "worker-01");
        q3.target = Target {
            boxes: None,
            cls: None,
            tags: vec![],
            need: crate::model::Need::default(),
            extra: serde_json::Map::new(),
        };

        let p = full_plan(now, &boxes, &running, &[q1, q2, q3], &qconf);
        assert_eq!(p.entries["q1"].box_name.as_deref(), Some("worker-02"));
        assert_eq!(p.entries["q1"].eta, Some(now + 1200.0));

        assert_eq!(p.entries["q2"].box_name, None);
        assert_eq!(p.entries["q2"].eta, None);
        let q2_reason = p.entries["q2"].reason.as_deref().unwrap_or("");
        assert!(q2_reason.starts_with("no box satisfies the need: "), "{q2_reason}");
        assert!(q2_reason.contains("worker-01:"), "{q2_reason}");
        assert!(q2_reason.contains("worker-02:"), "{q2_reason}");

        assert_eq!(p.entries["q3"].box_name.as_deref(), Some("worker-01"));
        assert_eq!(p.entries["q3"].eta, Some(now));
    }
}
