//! Linux process inspection via /proc.

use std::path::Path;

use crate::platform::{fake_proc, ProcInfo};

pub fn inspect_process(pid: i32) -> Option<ProcInfo> {
    fake_proc::read_proc_info(Path::new("/proc"), pid)
}
