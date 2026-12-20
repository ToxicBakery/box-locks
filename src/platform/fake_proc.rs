//! Parser for Linux /proc/<pid>/stat and /proc/<pid>/comm (also used in tests).

use std::fs;
use std::path::Path;

use crate::platform::ProcInfo;

/// Read process state, start_time, ppid, session, and comm from <proc_root>/<pid>.
pub fn read_proc_info(proc_root: &Path, pid: i32) -> Option<ProcInfo> {
    if pid <= 0 {
        return None;
    }
    let pdir = proc_root.join(pid.to_string());
    let stat_text = fs::read_to_string(pdir.join("stat")).ok()?;
    let rparen = stat_text.rfind(')')?;
    let rest = &stat_text[rparen + 1..];
    let fields: Vec<&str> = rest.split_whitespace().collect();
    if fields.len() < 4 {
        return None;
    }
    let state = fields[0].chars().next()?;
    let ppid: i32 = fields[1].parse().ok()?;
    let session: i32 = fields[3].parse().ok()?;
    let start_time: u64 = if fields.len() > 19 {
        fields[19].parse().ok()?
    } else {
        0
    };
    let comm = fs::read_to_string(pdir.join("comm"))
        .ok()
        .map(|s| s.trim().to_string());

    Some(ProcInfo {
        state,
        start_time,
        ppid,
        session,
        comm,
    })
}

/// Read only (state, start_time) from <proc_root>/<pid>/stat.
pub fn read_stat_pair(proc_root: &Path, pid: i32) -> Option<(char, u64)> {
    if pid <= 0 {
        return None;
    }
    let stat_text = fs::read_to_string(proc_root.join(pid.to_string()).join("stat")).ok()?;
    let rparen = stat_text.rfind(')')?;
    let fields: Vec<&str> = stat_text[rparen + 1..].split_whitespace().collect();
    if fields.len() <= 19 {
        return None;
    }
    let state = fields[0].chars().next()?;
    let start_time: u64 = fields[19].parse().ok()?;
    Some((state, start_time))
}
