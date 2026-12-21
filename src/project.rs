//! Project name resolution and display truncation for work slots.

use std::collections::HashMap;
use std::fs;
use std::path::{Component, Path, PathBuf};

use crate::errors::{BoxError, BoxResult};

/// Maximum number of characters shown for a project name in slot views.
pub const PROJECT_DISPLAY_MAX: usize = 8;
const MAX_PROJECT_LEN: usize = 64;
const MAX_ANCESTOR_HOPS: usize = 64;

/// Return true when name is a valid single-line project name.
pub fn valid_project(name: &str) -> bool {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_PROJECT_LEN {
        return false;
    }
    !trimmed.chars().any(|c| c.is_control())
}

/// Truncate name to at most max_chars characters using a trailing ellipsis.
pub fn truncate_project(name: &str, max_chars: usize) -> String {
    let trimmed = name.trim();
    if trimmed.is_empty() || max_chars == 0 {
        return String::new();
    }
    let count = trimmed.chars().count();
    if count <= max_chars {
        return trimmed.to_string();
    }
    if max_chars == 1 {
        return "…".to_string();
    }
    let mut out: String = trimmed.chars().take(max_chars - 1).collect();
    out.push('…');
    out
}

fn clean_name(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || matches!(trimmed, "." | ".." | "/") {
        return None;
    }
    let cleaned: String = trimmed
        .chars()
        .filter(|c| !c.is_control())
        .take(MAX_PROJECT_LEN)
        .collect();
    let final_str = cleaned.trim();
    if final_str.is_empty() {
        None
    } else {
        Some(final_str.to_string())
    }
}

fn dir_basename(path: &Path) -> Option<String> {
    let name = path.file_name()?.to_string_lossy();
    clean_name(&name)
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push(comp.as_os_str());
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn resolve_path(base: &Path, target: &str) -> PathBuf {
    let p = Path::new(target);
    let joined = if p.is_absolute() {
        p.to_path_buf()
    } else {
        base.join(p)
    };
    fs::canonicalize(&joined).unwrap_or_else(|_| normalize_lexical(&joined))
}

fn repo_name_from_git_dir(git_dir: &Path) -> Option<String> {
    let common_file = git_dir.join("commondir");
    if common_file.is_file() {
        if let Ok(raw) = fs::read_to_string(&common_file) {
            let rel = raw.trim();
            if !rel.is_empty() {
                let common_dir = resolve_path(git_dir, rel);
                if common_dir.file_name().and_then(|s| s.to_str()) == Some(".git") {
                    if let Some(parent) = common_dir.parent() {
                        if let Some(name) = dir_basename(parent) {
                            return Some(name);
                        }
                    }
                }
                if let Some(name) = dir_basename(&common_dir) {
                    if let Some(stripped) = name.strip_suffix(".git") {
                        if let Some(clean) = clean_name(stripped) {
                            return Some(clean);
                        }
                    }
                    return Some(name);
                }
            }
        }
    }

    for anc in git_dir.ancestors() {
        if anc.file_name().and_then(|s| s.to_str()) == Some(".git") {
            if let Some(parent) = anc.parent() {
                if let Some(name) = dir_basename(parent) {
                    return Some(name);
                }
            }
        }
    }

    None
}

fn parse_gitdir_file(dot_git: &Path) -> Option<PathBuf> {
    let raw = fs::read_to_string(dot_git).ok()?;
    for line in raw.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("gitdir:") {
            let target = rest.trim();
            if !target.is_empty() {
                let base = dot_git.parent().unwrap_or_else(|| Path::new("."));
                return Some(resolve_path(base, target));
            }
        }
    }
    None
}

/// Walk up from dir to detect the enclosing git repository or worktree main repository name.
pub fn detect_git_project(dir: &Path) -> Option<String> {
    let mut cur = dir;
    for _ in 0..MAX_ANCESTOR_HOPS {
        let dot_git = cur.join(".git");
        if dot_git.is_dir() {
            return dir_basename(cur);
        }
        if dot_git.is_file() {
            if let Some(git_dir) = parse_gitdir_file(&dot_git) {
                if let Some(name) = repo_name_from_git_dir(&git_dir) {
                    return Some(name);
                }
            }
            return dir_basename(cur);
        }
        let Some(parent) = cur.parent() else {
            break;
        };
        if parent == cur {
            break;
        }
        cur = parent;
    }
    None
}

/// Detect the project name from a folder path via git metadata or folder basename.
pub fn detect_from_dir(dir: &Path) -> Option<String> {
    if let Some(git_name) = detect_git_project(dir) {
        return Some(git_name);
    }
    dir_basename(dir)
}

/// Resolve the project name from CLI option, BOX_PROJECT, git metadata, or folder basename.
pub fn resolve_project(
    cli_project: Option<&str>,
    env: &HashMap<String, String>,
    caller_cwd: Option<&Path>,
    run_cwd: Option<&Path>,
) -> BoxResult<String> {
    if let Some(raw) = cli_project {
        let trimmed = raw.trim();
        if !valid_project(trimmed) {
            return Err(BoxError::usage(format!(
                "project name '{raw}' is not valid: use 1 to {MAX_PROJECT_LEN} printable characters"
            )));
        }
        return Ok(trimmed.to_string());
    }

    if let Some(env_val) = env.get("BOX_PROJECT").filter(|s| !s.trim().is_empty()) {
        let trimmed = env_val.trim();
        if !valid_project(trimmed) {
            return Err(BoxError::usage(format!(
                "BOX_PROJECT '{env_val}' is not valid: use 1 to {MAX_PROJECT_LEN} printable characters"
            )));
        }
        return Ok(trimmed.to_string());
    }

    if let Some(rcwd) = run_cwd {
        if let Some(name) = detect_git_project(rcwd) {
            return Ok(name);
        }
    }
    if let Some(ccwd) = caller_cwd {
        if let Some(name) = detect_git_project(ccwd) {
            return Ok(name);
        }
    }
    if let Some(rcwd) = run_cwd {
        if let Some(name) = dir_basename(rcwd) {
            return Ok(name);
        }
    }
    if let Some(ccwd) = caller_cwd {
        if let Some(name) = dir_basename(ccwd) {
            return Ok(name);
        }
    }

    Ok(String::new())
}

/// Return the stored project name, or derive one from cwd when stored is empty.
pub fn effective_project(stored: &str, cwd: &str) -> String {
    if let Some(clean) = clean_name(stored) {
        return clean;
    }
    let cwd_trimmed = cwd.trim();
    if cwd_trimmed.is_empty() {
        return String::new();
    }
    detect_from_dir(Path::new(cwd_trimmed)).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static SEQ: AtomicU64 = AtomicU64::new(0);

    fn tmp_dir(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "boxq-test-proj-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn test_truncate_project() {
        assert_eq!(truncate_project("blaze", 8), "blaze");
        assert_eq!(truncate_project("SuperDRO", 8), "SuperDRO");
        assert_eq!(truncate_project("box-locks", 8), "box-loc…");
        assert_eq!(truncate_project("injection-molding", 8), "injecti…");
        assert_eq!(truncate_project("  spaced  ", 8), "spaced");
        assert_eq!(truncate_project("", 8), "");
        assert_eq!(truncate_project("abcdef", 1), "…");
        assert_eq!(truncate_project("box-locks", 8).chars().count(), 8);
    }

    #[test]
    fn test_valid_project() {
        assert!(valid_project("box-locks"));
        assert!(valid_project("My Project 2"));
        assert!(!valid_project(""));
        assert!(!valid_project("   "));
        assert!(!valid_project("bad\nline"));
        assert!(!valid_project(&"a".repeat(65)));
    }

    #[test]
    fn test_detect_git_repo_subfolder_and_worktree() {
        let root = tmp_dir("git");

        // Regular git repository and nested subfolder.
        let repo = root.join("box-locks");
        let sub = repo.join("src").join("cli");
        fs::create_dir_all(repo.join(".git")).unwrap();
        fs::create_dir_all(&sub).unwrap();
        assert_eq!(detect_from_dir(&repo).as_deref(), Some("box-locks"));
        assert_eq!(detect_from_dir(&sub).as_deref(), Some("box-locks"));

        // Git worktree with commondir pointing back to the main repository.
        let main_repo = root.join("solver3d");
        let wt_meta = main_repo.join(".git").join("worktrees").join("subagent-wt");
        let wt_dir = root.join("worktrees").join("subagent-Solver3d-abc123");
        let wt_sub = wt_dir.join("crates").join("core");
        fs::create_dir_all(&wt_meta).unwrap();
        fs::create_dir_all(&wt_sub).unwrap();
        fs::write(wt_meta.join("commondir"), "../..\n").unwrap();
        fs::write(
            wt_dir.join(".git"),
            format!("gitdir: {}\n", wt_meta.display()),
        )
        .unwrap();
        assert_eq!(detect_from_dir(&wt_dir).as_deref(), Some("solver3d"));
        assert_eq!(detect_from_dir(&wt_sub).as_deref(), Some("solver3d"));

        // Non-git folder falls back to its basename.
        let plain = root.join("plain-dir");
        fs::create_dir_all(&plain).unwrap();
        assert_eq!(detect_from_dir(&plain).as_deref(), Some("plain-dir"));

        // Remote non-existent folder falls back to its basename.
        assert_eq!(
            detect_from_dir(Path::new("/remote/does/not/exist/my-app")).as_deref(),
            Some("my-app")
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn test_resolve_project_priority() {
        let root = tmp_dir("prio");
        let repo = root.join("caller-repo");
        let scratch = root.join("remote-tmp");
        fs::create_dir_all(repo.join(".git")).unwrap();
        fs::create_dir_all(&scratch).unwrap();

        let empty = HashMap::new();
        // Remote -C without a git repo uses caller's git repo.
        assert_eq!(
            resolve_project(None, &empty, Some(&repo), Some(&scratch)).unwrap(),
            "caller-repo"
        );
        // BOX_PROJECT overrides git detection.
        let mut env = HashMap::new();
        env.insert("BOX_PROJECT".to_string(), "env-proj".to_string());
        assert_eq!(
            resolve_project(None, &env, Some(&repo), Some(&scratch)).unwrap(),
            "env-proj"
        );
        // CLI --project overrides BOX_PROJECT.
        assert_eq!(
            resolve_project(Some("cli-proj"), &env, Some(&repo), Some(&scratch)).unwrap(),
            "cli-proj"
        );
        // Invalid values return a usage error.
        assert!(resolve_project(Some("bad\nproj"), &empty, None, None).is_err());

        let _ = fs::remove_dir_all(&root);
    }
}
