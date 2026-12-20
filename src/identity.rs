//! Agent identity resolution for queue fairness.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use crate::errors::{BoxError, BoxResult};
use crate::platform;

/// Return true when name has 1 to 32 allowed agent name characters.
pub fn valid_agent(name: &str) -> bool {
    if name.is_empty() || name.len() > 32 {
        return false;
    }
    name.bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn first_chars(s: &str, count: usize) -> String {
    s.chars().take(count).collect()
}

/// Determine the default fairness agent key from env and process tree.
pub fn default_agent(
    env: &HashMap<String, String>,
    pid: i32,
    proc_override: Option<&Path>,
) -> BoxResult<String> {
    if let Some(box_agent) = env.get("BOX_AGENT").filter(|s| !s.is_empty()) {
        if !valid_agent(box_agent) {
            return Err(BoxError::usage(format!(
                "BOX_AGENT '{box_agent}' is not valid: use 1 to 32 letters, digits, '.', '_', or '-'"
            )));
        }
        return Ok(box_agent.clone());
    }

    if let Some(cc_session) = env.get("CLAUDE_CODE_SESSION_ID").filter(|s| !s.is_empty()) {
        return Ok(format!("cc-{}", first_chars(cc_session, 8)));
    }

    if let Some(agy_conv) = env.get("AGY_CONVERSATION_ID").filter(|s| !s.is_empty()) {
        return Ok(format!("agy-{}", first_chars(agy_conv, 8)));
    }

    let Some(self_info) = platform::inspect_process(pid, proc_override) else {
        return Ok("user-unknown".to_string());
    };

    let mut cur_pid = self_info.ppid;
    let session = self_info.session;
    let mut seen: HashSet<i32> = HashSet::new();
    seen.insert(pid);

    while cur_pid > 1 && !seen.contains(&cur_pid) {
        seen.insert(cur_pid);
        let Some(parent_info) = platform::inspect_process(cur_pid, proc_override) else {
            break;
        };
        let Some(ref comm) = parent_info.comm else {
            break;
        };
        if comm.eq_ignore_ascii_case("claude") {
            return Ok(format!("cc-p{cur_pid}"));
        }
        if comm == "agy" || comm.eq_ignore_ascii_case("antigravity") {
            return Ok(format!("agy-p{cur_pid}"));
        }
        cur_pid = parent_info.ppid;
    }

    Ok(format!("user-{session}"))
}

/// Resolve the agent key, with an optional --agent CLI override.
pub fn resolve_agent(
    cli_agent: Option<&str>,
    env: &HashMap<String, String>,
    pid: i32,
    proc_override: Option<&Path>,
) -> BoxResult<String> {
    let Some(requested) = cli_agent else {
        return default_agent(env, pid, proc_override);
    };

    if !valid_agent(requested) {
        return Err(BoxError::usage(format!(
            "agent name '{requested}' is not valid: use 1 to 32 letters, digits, '.', '_', or '-'"
        )));
    }

    if env.get("BOX_LEAD_ADMIN").map(String::as_str) == Some("1") {
        return Ok(requested.to_string());
    }

    let default = default_agent(env, pid, proc_override)?;
    if requested == default {
        return Ok(requested.to_string());
    }

    Err(BoxError::usage(format!(
        "--agent NAME needs BOX_LEAD_ADMIN=1 (default agent: {default})"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static SEQ: AtomicU64 = AtomicU64::new(0);

    fn tmp_dir() -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "boxq-test-ident-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        p
    }

    fn add_proc(root: &Path, pid: i32, comm: &str, ppid: i32, session: i32) {
        let pdir = root.join(pid.to_string());
        fs::create_dir_all(&pdir).unwrap();
        fs::write(
            pdir.join("stat"),
            format!("{pid} ({comm}) S {ppid} {session} {session} 0 -1 4194304\n"),
        )
        .unwrap();
        fs::write(pdir.join("comm"), format!("{comm}\n")).unwrap();
    }

    #[test]
    fn test_valid_agent() {
        assert!(valid_agent("bench-1"));
        assert!(valid_agent("a.b_c-0"));
        assert!(!valid_agent(""));
        assert!(!valid_agent(&"a".repeat(33)));
        assert!(!valid_agent("bad space"));
    }

    #[test]
    fn test_env_and_proc_tree() {
        let root = tmp_dir();
        add_proc(&root, 500, "bash", 400, 2222);
        add_proc(&root, 400, "claude", 1, 2222);

        let empty = HashMap::new();
        assert_eq!(default_agent(&empty, 500, Some(&root)).unwrap(), "cc-p400");

        let mut env = HashMap::new();
        env.insert("CLAUDE_CODE_SESSION_ID".to_string(), "52daad76-922a".to_string());
        assert_eq!(default_agent(&env, 500, Some(&root)).unwrap(), "cc-52daad76");

        add_proc(&root, 500, "bash", 400, 7777);
        add_proc(&root, 400, "Antigravity", 1, 7777);
        assert_eq!(default_agent(&empty, 500, Some(&root)).unwrap(), "agy-p400");

        add_proc(&root, 400, "Claude", 1, 7777);
        assert_eq!(default_agent(&empty, 500, Some(&root)).unwrap(), "cc-p400");

        add_proc(&root, 400, "tmux", 1, 7777);
        assert_eq!(default_agent(&empty, 500, Some(&root)).unwrap(), "user-7777");
        assert_eq!(default_agent(&empty, 99999, Some(&root)).unwrap(), "user-unknown");

        // Live process lookup works on both Linux and macOS.
        let live = default_agent(&empty, std::process::id() as i32, None).unwrap();
        assert!(valid_agent(&live));

        let _ = fs::remove_dir_all(&root);
    }
}
