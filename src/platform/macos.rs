//! macOS process inspection via libproc (PROC_PIDTBSDINFO).

use std::mem;

use crate::platform::ProcInfo;

const SZOMB: u32 = 5;
const SSTOP: u32 = 4;
const SRUN: u32 = 2;

fn map_bsd_status(status: u32) -> char {
    match status {
        SZOMB => 'Z',
        SSTOP => 'T',
        SRUN => 'R',
        _ => 'S',
    }
}

fn c_char_buf_to_string(buf: &[libc::c_char]) -> Option<String> {
    let bytes: Vec<u8> = buf
        .iter()
        .take_while(|&&c| c != 0)
        .map(|&c| c as u8)
        .collect();
    if bytes.is_empty() {
        return None;
    }
    Some(String::from_utf8_lossy(&bytes).into_owned())
}

pub fn inspect_process(pid: i32) -> Option<ProcInfo> {
    let mut info: libc::proc_bsdinfo = unsafe { mem::zeroed() };
    let size = mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    let ret = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast::<libc::c_void>(),
            size,
        )
    };
    if ret != size {
        return None;
    }

    let state = map_bsd_status(info.pbi_status);
    let start_time = info
        .pbi_start_tvsec
        .saturating_mul(1_000_000)
        .saturating_add(info.pbi_start_tvusec);
    let ppid = info.pbi_ppid as i32;
    let sid_raw = unsafe { libc::getsid(pid) };
    let session = if sid_raw >= 0 { sid_raw } else { 0 };
    let comm =
        c_char_buf_to_string(&info.pbi_name).or_else(|| c_char_buf_to_string(&info.pbi_comm));

    Some(ProcInfo {
        state,
        start_time,
        ppid,
        session,
        comm,
    })
}
