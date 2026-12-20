//! Cross-platform process inspection, flock guards, and signals.

pub mod fake_proc;
#[cfg(target_os = "linux")]
pub mod linux;
#[cfg(target_os = "macos")]
pub mod macos;

use std::ffi::CString;
use std::fs;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::io::RawFd;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::Arc;

use signal_hook::SigId;

/// Process metadata returned by Linux /proc or macOS libproc/sysctl.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcInfo {
    pub state: char,
    pub start_time: u64,
    pub ppid: i32,
    pub session: i32,
    pub comm: Option<String>,
}

/// Inspect a live process on the host OS, or from a custom /proc folder in tests.
pub fn inspect_process(pid: i32, proc_override: Option<&Path>) -> Option<ProcInfo> {
    if pid <= 0 {
        return None;
    }
    if let Some(root) = proc_override {
        return fake_proc::read_proc_info(root, pid);
    }
    #[cfg(target_os = "linux")]
    {
        linux::inspect_process(pid)
    }
    #[cfg(target_os = "macos")]
    {
        macos::inspect_process(pid)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = pid;
        None
    }
}

/// RAII wrapper for an open file descriptor holding a BSD flock.
#[derive(Debug)]
pub struct FileLock {
    fd: RawFd,
}

impl FileLock {
    fn open_lock_fd(path: &Path) -> io::Result<RawFd> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let c_path = CString::new(path.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"))?;
        let flags = libc::O_RDWR | libc::O_CREAT | libc::O_CLOEXEC;
        let fd = unsafe { libc::open(c_path.as_ptr(), flags, 0o664 as libc::c_uint) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(fd)
    }

    /// Take an exclusive flock without waiting, or return Ok(None) if busy.
    pub fn try_exclusive(path: &Path) -> io::Result<Option<Self>> {
        let fd = Self::open_lock_fd(path)?;
        let rc = unsafe { libc::flock(fd, libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            return Ok(Some(Self { fd }));
        }
        let err = io::Error::last_os_error();
        unsafe {
            libc::close(fd);
        }
        if err.kind() == io::ErrorKind::WouldBlock
            || err.raw_os_error() == Some(libc::EWOULDBLOCK)
            || err.raw_os_error() == Some(libc::EAGAIN)
        {
            return Ok(None);
        }
        Err(err)
    }

    /// Acquire a blocking exclusive or shared flock.
    pub fn lock(path: &Path, exclusive: bool) -> io::Result<Self> {
        let fd = Self::open_lock_fd(path)?;
        let op = if exclusive {
            libc::LOCK_EX
        } else {
            libc::LOCK_SH
        };
        loop {
            let rc = unsafe { libc::flock(fd, op) };
            if rc == 0 {
                return Ok(Self { fd });
            }
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            unsafe {
                libc::close(fd);
            }
            return Err(err);
        }
    }

    pub fn raw_fd(&self) -> RawFd {
        self.fd
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        unsafe {
            libc::flock(self.fd, libc::LOCK_UN);
            libc::close(self.fd);
        }
    }
}

/// Return true when another open file holds an exclusive flock on path.
pub fn lock_busy(path: &Path) -> bool {
    if !path.exists() {
        return false;
    }
    let Ok(c_path) = CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    let fd = unsafe { libc::open(c_path.as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) };
    if fd < 0 {
        return false;
    }
    let rc = unsafe { libc::flock(fd, libc::LOCK_SH | libc::LOCK_NB) };
    if rc == 0 {
        unsafe {
            libc::flock(fd, libc::LOCK_UN);
            libc::close(fd);
        }
        return false;
    }
    let err = io::Error::last_os_error();
    unsafe {
        libc::close(fd);
    }
    err.kind() == io::ErrorKind::WouldBlock
        || err.raw_os_error() == Some(libc::EWOULDBLOCK)
        || err.raw_os_error() == Some(libc::EAGAIN)
}

/// Sync a directory so atomic rename operations persist on disk.
pub fn fsync_dir(path: &Path) {
    let Ok(c_path) = CString::new(path.as_os_str().as_bytes()) else {
        return;
    };
    let fd = unsafe { libc::open(c_path.as_ptr(), libc::O_RDONLY | libc::O_CLOEXEC) };
    if fd < 0 {
        return;
    }
    unsafe {
        libc::fsync(fd);
        libc::close(fd);
    }
}

/// Send a POSIX signal to pid and return true on success.
pub fn send_signal(pid: i32, sig: i32) -> bool {
    if pid <= 0 {
        return false;
    }
    unsafe { libc::kill(pid, sig) == 0 }
}

/// Send sig to the process group of pid (when pid is group leader), else to pid.
pub fn signal_process_group(pid: i32, sig: i32) {
    if pid <= 0 {
        return;
    }
    let pgid = unsafe { libc::getpgid(pid) };
    if pgid == pid {
        unsafe {
            libc::killpg(pid, sig);
        }
        return;
    }
    unsafe {
        libc::kill(pid, sig);
    }
}

/// RAII handler for SIGINT and SIGTERM that sets an atomic cancel flag.
pub struct SignalGuard {
    pub cancel: Arc<AtomicBool>,
    first_sig: Arc<AtomicI32>,
    ids: Vec<SigId>,
}

impl SignalGuard {
    pub fn install() -> io::Result<Self> {
        let cancel = Arc::new(AtomicBool::new(false));
        let first_sig = Arc::new(AtomicI32::new(0));
        let mut ids = Vec::with_capacity(2);
        for sig in [libc::SIGINT, libc::SIGTERM] {
            let c = Arc::clone(&cancel);
            let f = Arc::clone(&first_sig);
            let id = unsafe {
                signal_hook::low_level::register(sig, move || {
                    let _ = f.compare_exchange(0, sig, Ordering::SeqCst, Ordering::SeqCst);
                    c.store(true, Ordering::SeqCst);
                })?
            };
            ids.push(id);
        }
        Ok(Self {
            cancel,
            first_sig,
            ids,
        })
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel.load(Ordering::SeqCst)
    }

    pub fn first_signal(&self) -> Option<i32> {
        let s = self.first_sig.load(Ordering::SeqCst);
        if s == 0 {
            None
        } else {
            Some(s)
        }
    }

    /// Return 130 for SIGINT or EX_CANCELLED (77) for SIGTERM.
    pub fn exit_code(&self) -> i32 {
        if self.first_signal() == Some(libc::SIGINT) {
            130
        } else {
            crate::errors::EX_CANCELLED
        }
    }
}

impl Drop for SignalGuard {
    fn drop(&mut self) {
        for id in self.ids.drain(..) {
            signal_hook::low_level::unregister(id);
        }
    }
}
