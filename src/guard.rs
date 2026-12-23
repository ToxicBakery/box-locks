//! Quote-aware shell command guard for box-guard and box-guard-agy.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use regex::Regex;
use serde_json::{json, Value};

use crate::config::{self, strip_inline_comment, BoxConfig};

const BOX_COMMANDS: &[&str] = &[
    "box-run",
    "box-cp",
    "box-status",
    "box-mode",
    "box-queue",
    "box-config",
];
const REMOTE_TOOLS: &[&str] = &["ssh", "scp", "rsync", "sftp", "sshfs"];
const SHELL_NAMES: &[&str] = &["sh", "bash", "dash", "zsh", "ksh"];
const SAFE_LOCAL_WRAPPERS: &[&str] = &[
    "timeout",
    "gtimeout",
    "caffeinate",
    "stdbuf",
    "env",
    "command",
    "exec",
    "time",
];
const VALID_LOCAL_GUARDS: &[&str] = &["off", "warn", "enforce"];

/// One shell word token and any local command substitutions inside it.
#[derive(Debug, Clone, Default)]
pub struct Token {
    pub text: String,
    pub raw: String,
    pub quoted: bool,
    pub substitutions: Vec<String>,
}

/// One top-level command segment between shell separators.
#[derive(Debug, Clone, Default)]
pub struct Segment {
    pub tokens: Vec<Token>,
    pub substitutions: Vec<String>,
}

/// Box host names and local guard settings loaded from BOX_CONF_DIR.
#[derive(Debug, Clone)]
pub struct GuardConfig {
    pub box_names: Vec<String>,
    pub host_re: Option<Regex>,
    pub local_guard: String,
    pub local_box: String,
    pub owner_commands: HashSet<String>,
    pub local_guard_exempt: HashSet<String>,
    pub local_guard_eval_exempt: HashSet<String>,
}

/// Evaluation result of one shell command string.
#[derive(Debug, Clone, Default)]
pub struct GuardResult {
    pub blocked: bool,
    pub reason: String,
    pub hint: String,
    pub warnings: Vec<String>,
}

/// Load box names, host regex, and local_guard from conf_dir.
pub fn load_guard_config(conf_dir: &Path) -> GuardConfig {
    let mut box_names: Vec<String> = Vec::new();
    let mut hosts: Vec<String> = Vec::new();
    let mut seen_hosts: HashSet<String> = HashSet::new();
    let mut local_guard = "off".to_string();
    let mut local_box = String::new();
    let mut owner_commands: HashSet<String> = HashSet::new();
    let mut local_guard_exempt: HashSet<String> = HashSet::new();
    let mut local_guard_eval_exempt: HashSet<String> = HashSet::new();

    let mut add_host = |name: &str| {
        if !name.is_empty() && seen_hosts.insert(name.to_string()) {
            hosts.push(name.to_string());
        }
    };

    if let Ok(entries) = fs::read_dir(conf_dir) {
        let mut paths: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| {
                p.is_file()
                    && p.file_name()
                        .and_then(|s| s.to_str())
                        .is_some_and(|n| n.ends_with(".conf"))
            })
            .collect();
        paths.sort();

        for path in paths {
            let fname = path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or_default();
            if fname == "queue.conf" {
                if let Ok(qtext) = fs::read_to_string(&path) {
                    for raw_line in qtext.lines() {
                        let stripped = raw_line.trim();
                        if stripped.is_empty() || stripped.starts_with('#') {
                            continue;
                        }
                        let cleaned = strip_inline_comment(raw_line);
                        if let Some((key, val)) = cleaned.split_once('=') {
                            let k = key.trim();
                            let v = val.trim();
                            match k {
                                "local_guard" => {
                                    let cand = v.to_ascii_lowercase();
                                    if VALID_LOCAL_GUARDS.contains(&cand.as_str()) {
                                        local_guard = cand;
                                    }
                                }
                                "local_box" => {
                                    if !v.is_empty() && !v.chars().any(char::is_whitespace) {
                                        local_box = v.to_string();
                                    }
                                }
                                "owner_commands" => {
                                    for part in v.split(|c: char| c.is_whitespace() || c == ',') {
                                        if !part.is_empty() {
                                            owner_commands.insert(part.to_string());
                                        }
                                    }
                                }
                                "local_guard_exempt" => {
                                    for part in v.split(|c: char| c.is_whitespace() || c == ',') {
                                        if !part.is_empty() {
                                            local_guard_exempt.insert(part.to_string());
                                        }
                                    }
                                }
                                "local_guard_eval_exempt" => {
                                    for part in v.split(|c: char| c.is_whitespace() || c == ',') {
                                        if !part.is_empty() {
                                            local_guard_eval_exempt.insert(part.to_string());
                                        }
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                }
                continue;
            }

            let stem = path
                .file_stem()
                .and_then(|s| s.to_str())
                .unwrap_or_default()
                .to_string();
            box_names.push(stem.clone());
            add_host(&stem);
            if let Ok(text) = fs::read_to_string(&path) {
                for raw_line in text.lines() {
                    let stripped = raw_line.trim();
                    if stripped.is_empty() || stripped.starts_with('#') {
                        continue;
                    }
                    let cleaned = strip_inline_comment(raw_line);
                    if let Some((key, val)) = cleaned.split_once('=') {
                        if matches!(key.trim(), "ssh" | "hosts") {
                            for part in val.trim().split(|c: char| c.is_whitespace() || c == ',') {
                                add_host(part);
                            }
                        }
                    }
                }
            }
        }
    }

    let host_re = if hosts.is_empty() {
        None
    } else {
        let alts = hosts
            .iter()
            .map(|h| regex::escape(h))
            .collect::<Vec<_>>()
            .join("|");
        Regex::new(&format!(
            r"(^|[^A-Za-z0-9._-])(?:{alts})(?:[^A-Za-z0-9._-]|$)"
        ))
        .ok()
    };

    GuardConfig {
        box_names,
        host_re,
        local_guard,
        local_box,
        owner_commands,
        local_guard_exempt,
        local_guard_eval_exempt,
    }
}

fn scan_dollar_paren(chars: &[char], pos: usize) -> (String, usize) {
    let n = chars.len();
    let mut i = pos + 1;
    let mut depth = 1usize;
    let mut in_sq = false;
    let mut in_dq = false;
    let mut in_bt = false;
    let start = i;

    while i < n && depth > 0 {
        let ch = chars[i];
        if in_sq {
            if ch == '\'' {
                in_sq = false;
            }
            i += 1;
            continue;
        }
        if in_bt {
            if ch == '\\' && i + 1 < n {
                i += 2;
                continue;
            }
            if ch == '`' {
                in_bt = false;
            }
            i += 1;
            continue;
        }
        if in_dq {
            if ch == '\\' && i + 1 < n {
                i += 2;
                continue;
            }
            if ch == '"' {
                in_dq = false;
                i += 1;
                continue;
            }
            if ch == '$' && i + 1 < n && chars[i + 1] == '(' {
                depth += 1;
                i += 2;
                continue;
            }
            if ch == '`' {
                in_bt = true;
                i += 1;
                continue;
            }
            i += 1;
            continue;
        }
        if ch == '\\' && i + 1 < n {
            i += 2;
            continue;
        }
        if ch == '\'' {
            in_sq = true;
            i += 1;
            continue;
        }
        if ch == '"' {
            in_dq = true;
            i += 1;
            continue;
        }
        if ch == '`' {
            in_bt = true;
            i += 1;
            continue;
        }
        if ch == '(' {
            depth += 1;
            i += 1;
            continue;
        }
        if ch == ')' {
            depth -= 1;
            if depth == 0 {
                let inner: String = chars[start..i].iter().collect();
                return (inner, i + 1);
            }
            i += 1;
            continue;
        }
        i += 1;
    }

    let inner: String = chars[start..i].iter().collect();
    (inner, i)
}

fn scan_backtick(chars: &[char], pos: usize, in_dq: bool) -> (String, usize) {
    let n = chars.len();
    let mut i = pos + 1;
    let mut out = String::new();
    while i < n {
        let ch = chars[i];
        if ch == '\\' && i + 1 < n {
            let nxt = chars[i + 1];
            if matches!(nxt, '$' | '`' | '\\') || (in_dq && nxt == '"') {
                out.push(nxt);
                i += 2;
                continue;
            }
            if nxt == '\n' {
                i += 2;
                continue;
            }
        }
        if ch == '`' {
            return (out, i + 1);
        }
        out.push(ch);
        i += 1;
    }
    (out, i)
}

fn extract_unquoted_substitutions(text: &str) -> Vec<String> {
    let chars: Vec<char> = text.chars().collect();
    let mut subs = Vec::new();
    let n = chars.len();
    let mut i = 0usize;
    while i < n {
        let ch = chars[i];
        if ch == '\\' && i + 1 < n {
            i += 2;
            continue;
        }
        if ch == '$' && i + 1 < n && chars[i + 1] == '(' {
            if i + 2 < n && chars[i + 2] == '(' {
                let (inner, next_i) = scan_dollar_paren(&chars, i + 1);
                i = next_i;
                subs.extend(extract_unquoted_substitutions(&inner));
            } else {
                let (inner, next_i) = scan_dollar_paren(&chars, i + 1);
                i = next_i;
                subs.push(inner);
            }
            continue;
        }
        if ch == '`' {
            let (inner, next_i) = scan_backtick(&chars, i, false);
            i = next_i;
            subs.push(inner);
            continue;
        }
        i += 1;
    }
    subs
}

fn unquote_delim(raw: &str) -> (String, bool) {
    let chars: Vec<char> = raw.chars().collect();
    let mut out = String::new();
    let mut quoted = false;
    let mut i = 0usize;
    while i < chars.len() {
        let ch = chars[i];
        if ch == '\'' || ch == '"' {
            quoted = true;
            i += 1;
            continue;
        }
        if ch == '\\' && i + 1 < chars.len() {
            quoted = true;
            out.push(chars[i + 1]);
            i += 2;
            continue;
        }
        out.push(ch);
        i += 1;
    }
    (out, quoted)
}

fn starts_with_chars(chars: &[char], pos: usize, pat: &str) -> bool {
    let pat_chars: Vec<char> = pat.chars().collect();
    if pos + pat_chars.len() > chars.len() {
        return false;
    }
    chars[pos..pos + pat_chars.len()] == pat_chars[..]
}

/// Split a bash script into top-level command segments with quote awareness.
pub fn parse_commands(text: &str) -> Vec<Segment> {
    let chars: Vec<char> = text.chars().collect();
    let n = chars.len();
    let mut segments: Vec<Segment> = Vec::new();
    let mut cur = Segment::default();
    let mut pending_heredocs: Vec<(String, bool, bool)> = Vec::new();
    let mut expect_heredoc_delim: Option<bool> = None;

    let finish_segment = |segments: &mut Vec<Segment>, cur: &mut Segment| {
        if !cur.tokens.is_empty() || !cur.substitutions.is_empty() {
            segments.push(std::mem::take(cur));
        }
    };

    let mut i = 0usize;
    while i < n {
        let ch = chars[i];

        if matches!(ch, ' ' | '\t' | '\r') {
            i += 1;
            continue;
        }

        if ch == '\n' {
            expect_heredoc_delim = None;
            finish_segment(&mut segments, &mut cur);
            i += 1;
            if !pending_heredocs.is_empty() {
                let queue = std::mem::take(&mut pending_heredocs);
                for (delim, strip_tabs, is_quoted) in queue {
                    let mut body_lines: Vec<String> = Vec::new();
                    while i < n {
                        let line_start = i;
                        while i < n && chars[i] != '\n' {
                            i += 1;
                        }
                        let line: String = chars[line_start..i].iter().collect();
                        if i < n && chars[i] == '\n' {
                            i += 1;
                        }
                        let cmp_line = if strip_tabs {
                            line.trim_start_matches('\t')
                        } else {
                            line.as_str()
                        };
                        if cmp_line == delim {
                            break;
                        }
                        body_lines.push(line);
                    }
                    if !is_quoted && !body_lines.is_empty() {
                        let subs = extract_unquoted_substitutions(&body_lines.join("\n"));
                        if !subs.is_empty() {
                            if let Some(last) = segments.last_mut() {
                                last.substitutions.extend(subs);
                            } else {
                                cur.substitutions.extend(subs);
                            }
                        }
                    }
                }
            }
            continue;
        }

        if ch == '#' {
            while i < n && chars[i] != '\n' {
                i += 1;
            }
            continue;
        }

        if ch == '\\' && i + 1 < n && chars[i + 1] == '\n' {
            i += 2;
            continue;
        }

        if ch == ';' {
            expect_heredoc_delim = None;
            finish_segment(&mut segments, &mut cur);
            i += 1;
            continue;
        }

        if ch == '&' {
            if i + 1 < n && chars[i + 1] == '&' {
                expect_heredoc_delim = None;
                finish_segment(&mut segments, &mut cur);
                i += 2;
                continue;
            }
            if !(i + 1 < n && chars[i + 1] == '>') {
                expect_heredoc_delim = None;
                finish_segment(&mut segments, &mut cur);
                i += 1;
                continue;
            }
        }

        if ch == '|' {
            expect_heredoc_delim = None;
            finish_segment(&mut segments, &mut cur);
            if i + 1 < n && matches!(chars[i + 1], '|' | '&') {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }

        if ch == '(' || ch == ')' {
            if ch == '(' {
                cur.tokens.push(Token {
                    text: "(".to_string(),
                    raw: "(".to_string(),
                    quoted: false,
                    substitutions: Vec::new(),
                });
            } else {
                finish_segment(&mut segments, &mut cur);
            }
            i += 1;
            continue;
        }

        // Standalone redirection operators.
        if matches!(ch, '<' | '>' | '&')
            && !(ch == '<' && i + 1 < n && chars[i + 1] == '(')
            && !(ch == '>' && i + 1 < n && chars[i + 1] == '(')
        {
            if starts_with_chars(&chars, i, "<<-") {
                i += 3;
                cur.tokens.push(Token {
                    text: "<<-".to_string(),
                    raw: "<<-".to_string(),
                    quoted: false,
                    substitutions: Vec::new(),
                });
                expect_heredoc_delim = Some(true);
                continue;
            }
            if starts_with_chars(&chars, i, "<<<") {
                i += 3;
                cur.tokens.push(Token {
                    text: "<<<".to_string(),
                    raw: "<<<".to_string(),
                    quoted: false,
                    substitutions: Vec::new(),
                });
                continue;
            }
            if starts_with_chars(&chars, i, "<<") {
                i += 2;
                cur.tokens.push(Token {
                    text: "<<".to_string(),
                    raw: "<<".to_string(),
                    quoted: false,
                    substitutions: Vec::new(),
                });
                expect_heredoc_delim = Some(false);
                continue;
            }
            if starts_with_chars(&chars, i, "&>>") {
                i += 3;
                cur.tokens.push(Token {
                    text: "&>>".to_string(),
                    raw: "&>>".to_string(),
                    quoted: false,
                    substitutions: Vec::new(),
                });
                continue;
            }
            if ["&>", ">>", ">&", "<&", "<>", ">|"]
                .iter()
                .any(|op| starts_with_chars(&chars, i, op))
            {
                let tok_raw: String = chars[i..i + 2].iter().collect();
                i += 2;
                cur.tokens.push(Token {
                    text: tok_raw.clone(),
                    raw: tok_raw,
                    quoted: false,
                    substitutions: Vec::new(),
                });
                continue;
            }
            if ch == '<' || ch == '>' {
                i += 1;
                let s = ch.to_string();
                cur.tokens.push(Token {
                    text: s.clone(),
                    raw: s,
                    quoted: false,
                    substitutions: Vec::new(),
                });
                continue;
            }
        }

        let tok_start = i;
        let mut buf: Vec<String> = Vec::new();
        let mut tok_subs: Vec<String> = Vec::new();
        let mut tok_quoted = false;

        while i < n {
            let c = chars[i];
            if matches!(c, ' ' | '\t' | '\r' | '\n' | ';' | '|' | '&' | ')') {
                break;
            }
            if c == '('
                && !buf
                    .last()
                    .is_some_and(|s| matches!(s.as_str(), "$" | "<" | ">"))
            {
                break;
            }
            if (c == '<' || c == '>') && !(i + 1 < n && chars[i + 1] == '(') {
                let all_digits = !buf.is_empty()
                    && buf
                        .iter()
                        .all(|s| !s.is_empty() && s.chars().all(|x| x.is_ascii_digit()));
                if all_digits {
                    if starts_with_chars(&chars, i, "<<-") {
                        buf.push("<<-".to_string());
                        i += 3;
                        expect_heredoc_delim = Some(true);
                        break;
                    }
                    if starts_with_chars(&chars, i, "<<<") {
                        buf.push("<<<".to_string());
                        i += 3;
                        break;
                    }
                    if starts_with_chars(&chars, i, "<<") {
                        buf.push("<<".to_string());
                        i += 2;
                        expect_heredoc_delim = Some(false);
                        break;
                    }
                    if [">>", ">&", "<&", "<>", ">|"]
                        .iter()
                        .any(|op| starts_with_chars(&chars, i, op))
                    {
                        let op: String = chars[i..i + 2].iter().collect();
                        buf.push(op);
                        i += 2;
                        continue;
                    }
                    buf.push(c.to_string());
                    i += 1;
                    continue;
                }
                break;
            }

            if c == '\\' && i + 1 < n {
                let nxt = chars[i + 1];
                if nxt == '\n' {
                    i += 2;
                    continue;
                }
                buf.push(nxt.to_string());
                i += 2;
                continue;
            }

            if c == '\'' {
                tok_quoted = true;
                i += 1;
                while i < n && chars[i] != '\'' {
                    buf.push(chars[i].to_string());
                    i += 1;
                }
                if i < n && chars[i] == '\'' {
                    i += 1;
                }
                continue;
            }

            if c == '"' {
                tok_quoted = true;
                i += 1;
                while i < n && chars[i] != '"' {
                    let dc = chars[i];
                    if dc == '\\' && i + 1 < n {
                        let nxt = chars[i + 1];
                        if matches!(nxt, '"' | '\\' | '$' | '`') {
                            buf.push(nxt.to_string());
                            i += 2;
                            continue;
                        }
                        if nxt == '\n' {
                            i += 2;
                            continue;
                        }
                        buf.push(dc.to_string());
                        i += 1;
                        continue;
                    }
                    if dc == '$' && i + 1 < n && chars[i + 1] == '(' {
                        if i + 2 < n && chars[i + 2] == '(' {
                            let (inner, next_i) = scan_dollar_paren(&chars, i + 1);
                            i = next_i;
                            tok_subs.extend(extract_unquoted_substitutions(&inner));
                            buf.push(format!("$({inner})"));
                        } else {
                            let (inner, next_i) = scan_dollar_paren(&chars, i + 1);
                            i = next_i;
                            tok_subs.push(inner.clone());
                            buf.push(format!("$({inner})"));
                        }
                        continue;
                    }
                    if dc == '`' {
                        let (inner, next_i) = scan_backtick(&chars, i, true);
                        i = next_i;
                        tok_subs.push(inner.clone());
                        buf.push(format!("`{inner}`"));
                        continue;
                    }
                    buf.push(dc.to_string());
                    i += 1;
                }
                if i < n && chars[i] == '"' {
                    i += 1;
                }
                continue;
            }

            if c == '$' && i + 1 < n && chars[i + 1] == '(' {
                if i + 2 < n && chars[i + 2] == '(' {
                    let (inner, next_i) = scan_dollar_paren(&chars, i + 1);
                    i = next_i;
                    tok_subs.extend(extract_unquoted_substitutions(&inner));
                    buf.push(format!("$({inner})"));
                } else {
                    let (inner, next_i) = scan_dollar_paren(&chars, i + 1);
                    i = next_i;
                    tok_subs.push(inner.clone());
                    buf.push(format!("$({inner})"));
                }
                continue;
            }

            if (c == '<' || c == '>') && i + 1 < n && chars[i + 1] == '(' {
                let (inner, next_i) = scan_dollar_paren(&chars, i + 1);
                i = next_i;
                tok_subs.push(inner.clone());
                buf.push(format!("{c}({inner})"));
                continue;
            }

            if c == '`' {
                let (inner, next_i) = scan_backtick(&chars, i, false);
                i = next_i;
                tok_subs.push(inner.clone());
                buf.push(format!("`{inner}`"));
                continue;
            }

            buf.push(c.to_string());
            i += 1;
        }

        let raw_tok: String = chars[tok_start..i].iter().collect();
        let tok_text = buf.concat();
        if !tok_subs.is_empty() {
            cur.substitutions.extend(tok_subs.iter().cloned());
        }
        cur.tokens.push(Token {
            text: tok_text,
            raw: raw_tok.clone(),
            quoted: tok_quoted,
            substitutions: tok_subs,
        });

        if let Some(strip_tabs) = expect_heredoc_delim.take() {
            let (delim, is_quoted) = unquote_delim(&raw_tok);
            if !delim.is_empty() {
                pending_heredocs.push((delim, strip_tabs, is_quoted));
            }
        }
    }

    finish_segment(&mut segments, &mut cur);
    segments
}

fn is_assignment(word: &str) -> bool {
    let Some((lhs, _)) = word.split_once('=') else {
        return false;
    };
    let mut chars = lhs.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn match_redirection(raw: &str) -> Option<&str> {
    let bytes = raw.as_bytes();
    let mut pos = 0usize;
    while pos < bytes.len() && bytes[pos].is_ascii_digit() {
        pos += 1;
    }
    let rest = &raw[pos..];
    for op in [
        "<<-", "<<", "<<<", ">>", "<>", ">&", "<&", "&>>", "&>", ">|", ">", "<",
    ] {
        if let Some(tail) = rest.strip_prefix(op) {
            return Some(tail);
        }
    }
    None
}

fn strip_redirections(tokens: &[Token]) -> Vec<Token> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < tokens.len() {
        let tok = &tokens[i];
        if !tok.quoted {
            if let Some(rest) = match_redirection(&tok.raw) {
                if rest.is_empty() {
                    i += 2;
                    continue;
                }
                i += 1;
                continue;
            }
        }
        out.push(tok.clone());
        i += 1;
    }
    out
}

#[derive(Debug, Clone)]
struct ParsedCommand {
    cw: String,
    args: Vec<Token>,
    wrappers: Vec<String>,
    has_lead_admin: bool,
    has_assignments: bool,
}

fn basename_word(word: &str) -> &str {
    let trimmed = word.trim_end_matches('/');
    trimmed.rsplit('/').next().unwrap_or(trimmed)
}

fn extract_command(seg: &Segment) -> ParsedCommand {
    let words = strip_redirections(&seg.tokens);
    let n = words.len();
    let mut i = 0usize;
    let mut wrappers: Vec<String> = Vec::new();
    let mut has_lead_admin = false;
    let mut has_assignments = false;

    while i < n {
        let tok = &words[i];
        let t = tok.text.as_str();
        if !tok.quoted && t == "(" {
            i += 1;
            continue;
        }
        if is_assignment(t) {
            has_assignments = true;
            if t == "BOX_LEAD_ADMIN=1" {
                has_lead_admin = true;
            }
            i += 1;
            continue;
        }
        let base = basename_word(t);
        if matches!(base, "timeout" | "gtimeout") {
            wrappers.push(base.to_string());
            i += 1;
            while i < n && words[i].text.starts_with('-') {
                if matches!(
                    words[i].text.as_str(),
                    "-k" | "-s" | "--kill-after" | "--signal"
                ) {
                    i += 2;
                } else {
                    i += 1;
                }
            }
            i += 1; // duration argument
            continue;
        }
        if base == "caffeinate" {
            wrappers.push(base.to_string());
            i += 1;
            while i < n {
                let wt = words[i].text.as_str();
                if wt == "--" {
                    i += 1;
                    break;
                }
                if !wt.starts_with('-') || wt == "-" {
                    break;
                }
                if matches!(wt, "-t" | "-w") {
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if base == "arch" {
            wrappers.push(base.to_string());
            i += 1;
            while i < n {
                let wt = words[i].text.as_str();
                if wt == "--" {
                    i += 1;
                    break;
                }
                if !wt.starts_with('-') || wt == "-" {
                    break;
                }
                if matches!(wt, "-d" | "-e") {
                    if wt == "-e"
                        && words
                            .get(i + 1)
                            .is_some_and(|v| v.text == "BOX_LEAD_ADMIN=1")
                    {
                        has_lead_admin = true;
                    }
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if base == "taskpolicy" {
            wrappers.push(base.to_string());
            i += 1;
            while i < n {
                let wt = words[i].text.as_str();
                if wt == "--" {
                    i += 1;
                    break;
                }
                if !wt.starts_with('-') || wt == "-" {
                    break;
                }
                if matches!(wt, "-c" | "-d" | "-g" | "-p" | "-t" | "-l") {
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if base == "nice" {
            wrappers.push(base.to_string());
            i += 1;
            if i < n && matches!(words[i].text.as_str(), "-n" | "--adjustment") {
                i += 2;
            } else if i < n && words[i].text.starts_with('-') {
                i += 1;
            }
            continue;
        }
        if base == "taskset" {
            wrappers.push(base.to_string());
            i += 1;
            while i < n && words[i].text.starts_with('-') {
                i += 1;
            }
            i += 1; // cpu list/mask
            continue;
        }
        if base == "stdbuf" {
            wrappers.push(base.to_string());
            i += 1;
            while i < n && words[i].text.starts_with('-') {
                i += 1;
            }
            continue;
        }
        if base == "env" {
            wrappers.push(base.to_string());
            i += 1;
            while i < n {
                let wt = words[i].text.as_str();
                if wt == "--" {
                    i += 1;
                    break;
                }
                if wt.starts_with('-') {
                    if matches!(wt, "-u" | "-C" | "-S") {
                        i += 2;
                    } else {
                        i += 1;
                    }
                    continue;
                }
                if is_assignment(wt) {
                    if wt == "BOX_LEAD_ADMIN=1" {
                        has_lead_admin = true;
                    }
                    i += 1;
                    continue;
                }
                break;
            }
            continue;
        }
        if matches!(base, "command" | "exec" | "time" | "sudo") {
            wrappers.push(base.to_string());
            i += 1;
            while i < n && words[i].text.starts_with('-') {
                if base == "sudo" && matches!(words[i].text.as_str(), "-u" | "-g" | "-C") {
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        break;
    }

    if i >= n {
        return ParsedCommand {
            cw: String::new(),
            args: Vec::new(),
            wrappers,
            has_lead_admin,
            has_assignments,
        };
    }

    let cw = basename_word(&words[i].text).to_string();
    ParsedCommand {
        cw,
        args: words[i + 1..].to_vec(),
        wrappers,
        has_lead_admin,
        has_assignments,
    }
}

fn owner_command_name(parsed: &ParsedCommand, cfg: &GuardConfig) -> Option<String> {
    let cw = parsed.cw.as_str();
    let args: Vec<&str> = parsed.args.iter().map(|t| t.text.as_str()).collect();
    if cfg.owner_commands.contains(cw) {
        return Some(cw.to_string());
    }
    if cw == "box-mode" {
        return Some("box-mode".to_string());
    }
    if cw == "box-queue" && !args.is_empty() {
        let sub = args[0];
        if matches!(sub, "bump" | "move" | "retarget") {
            return Some(format!("box-queue {sub}"));
        }
        if sub == "set" {
            for arg in &args[1..] {
                if *arg == "--limit-free" || arg.starts_with("--limit-free=") {
                    return Some("box-queue set --limit-free".to_string());
                }
            }
        }
    }
    if cw == "box-config" && args.first().copied() == Some("check") {
        return Some("box-config check".to_string());
    }
    None
}

fn shell_c_script(parsed: &ParsedCommand) -> Option<String> {
    if !SHELL_NAMES.contains(&parsed.cw.as_str()) {
        return None;
    }
    let mut i = 0usize;
    while i < parsed.args.len() {
        let t = parsed.args[i].text.as_str();
        if t == "--" {
            return None;
        }
        if t == "-c" || (t.starts_with('-') && !t.starts_with("--") && t[1..].contains('c')) {
            return parsed.args.get(i + 1).map(|tok| tok.text.clone());
        }
        if t.starts_with('-') {
            i += 1;
            continue;
        }
        return None;
    }
    None
}

fn box_run_inner_cmd(parsed: &ParsedCommand) -> Option<String> {
    if parsed.cw != "box-run" {
        return None;
    }
    for (idx, tok) in parsed.args.iter().enumerate() {
        if tok.text == "--" {
            let rest: Vec<&str> = parsed.args[idx + 1..]
                .iter()
                .map(|a| a.text.as_str())
                .collect();
            if rest.is_empty() {
                return None;
            }
            return Some(rest.join(" "));
        }
    }
    None
}

fn is_allowed_eval_exempt(parsed: &ParsedCommand, cfg: &GuardConfig) -> bool {
    if cfg.local_guard_eval_exempt.is_empty() || parsed.cw != "eval" || parsed.args.len() != 1 {
        return false;
    }
    let arg = &parsed.args[0];
    if arg.substitutions.len() != 1 {
        return false;
    }
    let sub = &arg.substitutions[0];
    if arg.text.trim() != format!("$({sub})") {
        return false;
    }
    let sub_segs = parse_commands(sub);
    if sub_segs.len() != 1 {
        return false;
    }
    let sub_parsed = extract_command(&sub_segs[0]);
    cfg.local_guard_eval_exempt.contains(&sub_parsed.cw)
        && sub_parsed.wrappers.is_empty()
        && sub_segs[0].substitutions.is_empty()
}

fn segment_names_box_host(seg: &Segment, host_re: Option<&Regex>) -> bool {
    let Some(re) = host_re else {
        return false;
    };
    seg.tokens.iter().any(|tok| re.is_match(&tok.text))
}

fn check_command_inner(
    cmd: &str,
    cfg: &GuardConfig,
    enforce_local: Option<bool>,
    depth: usize,
    from_subst: bool,
) -> GuardResult {
    if cmd.trim().is_empty() {
        return GuardResult::default();
    }
    if depth > 8 {
        return GuardResult {
            blocked: true,
            reason: "shell command nesting exceeds guard depth limit".to_string(),
            hint: String::new(),
            warnings: Vec::new(),
        };
    }

    let local_mode = match enforce_local {
        None => cfg.local_guard.as_str(),
        Some(true) => "enforce",
        Some(false) => "off",
    };
    let mut warnings: Vec<String> = Vec::new();

    for seg in parse_commands(cmd) {
        let parsed = extract_command(&seg);

        // 1. Owner commands on this segment.
        if let Some(owner_cmd) = owner_command_name(&parsed, cfg) {
            if !parsed.has_lead_admin {
                return GuardResult {
                    blocked: true,
                    reason: format!("{owner_cmd} is for the owner and the lead only"),
                    hint: String::new(),
                    warnings: Vec::new(),
                };
            }
            for sub in &seg.substitutions {
                let sub_res = check_command_inner(
                    sub,
                    cfg,
                    Some(local_mode == "enforce"),
                    depth + 1,
                    true,
                );
                if sub_res.blocked {
                    return sub_res;
                }
                warnings.extend(sub_res.warnings);
            }
            continue;
        }

        // 2. Direct ssh/scp/rsync/sftp/sshfs to any configured box.
        if !BOX_COMMANDS.contains(&parsed.cw.as_str())
            && REMOTE_TOOLS.contains(&parsed.cw.as_str())
            && segment_names_box_host(&seg, cfg.host_re.as_ref())
        {
            return GuardResult {
                blocked: true,
                reason: "a direct ssh, scp, or rsync to a compute box".to_string(),
                hint: String::new(),
                warnings: Vec::new(),
            };
        }

        // 3. Inspect `sh/bash -c '...'` for nested owner or direct-remote commands.
        if let Some(script) = shell_c_script(&parsed) {
            let inner_res = check_command_inner(&script, cfg, Some(false), depth + 1, false);
            if inner_res.blocked {
                return inner_res;
            }
        }

        // 4. Inspect inner command of `box-run ... -- <cmd>`.
        if let Some(inner_cmd) = box_run_inner_cmd(&parsed) {
            let inner_res = check_command_inner(&inner_cmd, cfg, Some(false), depth + 1, false);
            if inner_res.blocked {
                return inner_res;
            }
        }

        // 5. Inspect all local $(...) and `...` substitutions in this segment.
        for sub in &seg.substitutions {
            let sub_res =
                check_command_inner(sub, cfg, Some(local_mode == "enforce"), depth + 1, true);
            if sub_res.blocked {
                return sub_res;
            }
            warnings.extend(sub_res.warnings);
        }

        // 6. Local default-deny rule (when local_guard is warn or enforce).
        if local_mode == "warn" || local_mode == "enforce" {
            let allowed = if parsed.cw.is_empty() && !parsed.has_assignments {
                true
            } else if BOX_COMMANDS.contains(&parsed.cw.as_str())
                || cfg.local_guard_exempt.contains(&parsed.cw)
            {
                parsed
                    .wrappers
                    .iter()
                    .all(|w| SAFE_LOCAL_WRAPPERS.contains(&w.as_str()))
            } else if is_allowed_eval_exempt(&parsed, cfg) {
                parsed.wrappers.is_empty()
            } else {
                false
            };

            if !allowed {
                let label = if parsed.cw.is_empty() {
                    "shell assignment"
                } else {
                    parsed.cw.as_str()
                };
                let local_target = if cfg.local_box.is_empty() {
                    "<local-box>"
                } else {
                    cfg.local_box.as_str()
                };
                let reason = format!(
                    "direct local command '{label}' is not permitted; use box-run {local_target}"
                );
                let hint = if from_subst {
                    "Put the command after -- in single quotes so $(...) \
                     runs on the box, not in the local shell."
                        .to_string()
                } else {
                    String::new()
                };
                if local_mode == "enforce" {
                    return GuardResult {
                        blocked: true,
                        reason,
                        hint,
                        warnings: Vec::new(),
                    };
                }
                warnings.push(reason);
            }
        }
    }

    GuardResult {
        blocked: false,
        reason: String::new(),
        hint: String::new(),
        warnings,
    }
}

/// Validate cmd against owner, remote-host, and local-guard rules.
pub fn check_command(cmd: &str, cfg: &GuardConfig, enforce_local: Option<bool>) -> GuardResult {
    check_command_inner(cmd, cfg, enforce_local, 0, false)
}

fn example_class(cfg: &GuardConfig, boxes: &BTreeMap<String, BoxConfig>) -> String {
    let other_boxes: Vec<&BoxConfig> = boxes
        .iter()
        .filter(|(name, box_cfg)| {
            (cfg.local_box.is_empty() || name.as_str() != cfg.local_box.as_str())
                && !box_cfg.cls.is_empty()
        })
        .map(|(_, box_cfg)| box_cfg)
        .collect();
    let local = if cfg.local_box.is_empty() {
        None
    } else {
        boxes.get(&cfg.local_box)
    };
    if let Some(local) = local {
        if !local.arch.is_empty() {
            if let Some(b) = other_boxes
                .iter()
                .find(|b| b.os == local.os && b.arch == local.arch)
            {
                return b.cls.clone();
            }
        }
        if let Some(b) = other_boxes.iter().find(|b| b.os == local.os) {
            return b.cls.clone();
        }
    }
    if let Some(b) = other_boxes.first() {
        return b.cls.clone();
    }
    "class".to_string()
}

/// Format the stderr refusal text for a blocked command.
pub fn format_block_message(
    cfg: &GuardConfig,
    result: &GuardResult,
    boxes: &BTreeMap<String, BoxConfig>,
) -> String {
    let local_name = if cfg.local_box.is_empty() {
        "the local box"
    } else {
        cfg.local_box.as_str()
    };
    let ex_class = example_class(cfg, boxes);
    let local_target = if cfg.local_box.is_empty() {
        "<local-box>"
    } else {
        cfg.local_box.as_str()
    };
    let local_prefix = format!("  box-run {local_target} --light -- '<cmd>'");
    let local_line = if local_prefix.len() < 50 {
        format!(
            "{local_prefix}{}run a short local command (60 s limit)",
            " ".repeat(50 - local_prefix.len())
        )
    } else {
        format!("{local_prefix}  run a short local command (60 s limit)")
    };
    let mut lines = vec![format!("Blocked by box-guard: {}", result.reason)];
    if !result.hint.is_empty() {
        lines.push(result.hint.clone());
    }
    lines.extend([
        "Use only the box lock tools to run commands on compute boxes:".to_string(),
        "  box-status [target]                             show box modes, slots, and queue".to_string(),
        "  box-queue [target]                              show the full queue and ETAs".to_string(),
        "  box-queue --what-if <target> --est DUR          get an ETA without a submit".to_string(),
        local_line,
        "  box-run <box|@class> --est DUR [--wait DUR] -- '<cmd>'".to_string(),
        "                                                  run a shared job; waits in the queue with --wait DUR".to_string(),
        "  box-run <box|@class> --exclusive --est DUR [--wait DUR] -- '<cmd>'".to_string(),
        "                                                  run an exclusive job (uses all slots of the box)".to_string(),
        "  box-run --any BOX1,BOX2 --est DUR [--wait DUR] -- '<cmd>'".to_string(),
        "                                                  run on the box of the list that can start first".to_string(),
        "  box-run --need arch=x86_64,mem=12g --est DUR [--wait DUR] -- '<cmd>'".to_string(),
        "                                                  run on a box that satisfies the need (os, arch, mem, threads, gpu, vram)".to_string(),
        "  box-run <box> --light -- '<cmd>'                run a short check (60 s limit)".to_string(),
        "  box-cp <box> -- rsync|scp <args>                copy files to or from a box".to_string(),
    ]);
    if !boxes.is_empty() {
        lines.push("Boxes:".to_string());
        for (name, box_cfg) in boxes {
            let mut bparts = vec![format!("class={}", box_cfg.cls)];
            if !box_cfg.tags.is_empty() {
                bparts.push(format!("tags={}", box_cfg.tags.join(",")));
            }
            bparts.push(box_cfg.facts_text());
            lines.push(format!("  {name}: {}", bparts.join(" ")));
        }
    } else if !cfg.box_names.is_empty() {
        lines.push("Boxes:".to_string());
        for name in &cfg.box_names {
            lines.push(format!("  {name}"));
        }
    } else {
        lines.push("Boxes: none".to_string());
    }
    lines.extend([
        format!("Do not name {local_name} only because the files of the job are there. Copy the files to a different box:"),
        format!("  box-run @{ex_class} --push ./:myjob/ --pull myjob/out/:./out/ --est 20m --wait 2h -- 'cd ~/myjob && ./run.sh'"),
        "  --push LOCAL:REMOTE runs before the command; --pull REMOTE:LOCAL runs after it (rsync -a; 'dir/' copies the contents of dir).".to_string(),
        "  REMOTE starts at the home folder of the box, and its parent folder must exist. Use only paths that exist on the box.".to_string(),
        "Name one box only for a timed comparison, for special hardware or tags, or for a very short job.".to_string(),
        "If not, use --need, @class, or --any.".to_string(),
        "The owner sets the mode with box-mode (off, hold, drain, shared, exclusive-only).".to_string(),
        "If box-run refuses a job, do not use a different way to connect to the box.".to_string(),
    ]);
    lines.join("\n") + "\n"
}

/// CLI entry point for box-guard and box-guard-agy.
pub fn main_guard(args: &[String], env: &HashMap<String, String>, force_agy: bool) -> i32 {
    let agy_mode = force_agy || args.iter().any(|a| a == "--agy");

    let mut raw = String::new();
    if io::stdin().read_to_string(&mut raw).is_err() || raw.trim().is_empty() {
        if agy_mode {
            println!("{{}}");
        }
        return 0;
    }

    let Ok(payload) = serde_json::from_str::<Value>(&raw) else {
        if agy_mode {
            println!("{{}}");
        }
        return 0;
    };

    let mut cmd = String::new();
    if let Some(obj) = payload.as_object() {
        if agy_mode {
            if let Some(tc_args) = obj
                .get("toolCall")
                .and_then(Value::as_object)
                .and_then(|tc| tc.get("args"))
                .and_then(Value::as_object)
            {
                if let Some(s) = tc_args
                    .get("CommandLine")
                    .and_then(Value::as_str)
                    .or_else(|| tc_args.get("command").and_then(Value::as_str))
                {
                    cmd = s.to_string();
                }
            }
        } else if let Some(s) = obj
            .get("tool_input")
            .and_then(Value::as_object)
            .and_then(|ti| ti.get("command"))
            .and_then(Value::as_str)
        {
            cmd = s.to_string();
        }
    }

    if cmd.is_empty() {
        if agy_mode {
            println!("{{}}");
        }
        return 0;
    }

    let conf_dir = if let Some(raw_conf) = env.get("BOX_CONF_DIR").filter(|s| !s.is_empty()) {
        PathBuf::from(raw_conf)
    } else {
        let home = env
            .get("BOX_HOME")
            .filter(|s| !s.is_empty())
            .or_else(|| env.get("HOME").filter(|s| !s.is_empty()))
            .map(String::as_str)
            .unwrap_or("");
        PathBuf::from(home).join(".config").join("box-locks")
    };

    let cfg = load_guard_config(&conf_dir);
    let res = check_command(&cmd, &cfg, None);

    if res.blocked {
        let boxes = config::load_boxes(&conf_dir);
        let msg = format_block_message(&cfg, &res, &boxes);
        if agy_mode {
            let out = json!({
                "decision": "deny",
                "reason": msg.trim_end_matches('\n'),
            });
            println!("{out}");
            return 0;
        }
        let _ = io::stderr().write_all(msg.as_bytes());
        return 2;
    }

    if !res.warnings.is_empty() && !agy_mode {
        for warn in &res.warnings {
            eprintln!("box-guard warning: {warn}");
        }
    }

    if agy_mode {
        println!("{{}}");
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_cfg(local_guard: &str) -> GuardConfig {
        GuardConfig {
            box_names: vec![
                "workstation".to_string(),
                "macos-01".to_string(),
                "worker-01".to_string(),
            ],
            host_re: Some(
                Regex::new(
                    r"(^|[^A-Za-z0-9._-])(?:workstation|macos-01|worker-01|192\.0\.2\.11)(?:[^A-Za-z0-9._-]|$)",
                )
                .unwrap(),
            ),
            local_guard: local_guard.to_string(),
            local_box: "workstation".to_string(),
            owner_commands: ["box-admin".to_string()].into_iter().collect(),
            local_guard_exempt: ["orchestrator-tasks".to_string(), "orchestrator-pick".to_string()]
                .into_iter()
                .collect(),
            local_guard_eval_exempt: ["orchestrator-pick".to_string()].into_iter().collect(),
        }
    }

    #[test]
    fn test_owner_and_direct_remote() {
        let cfg = test_cfg("off");
        assert!(check_command("box-mode worker-01 off", &cfg, None).blocked);
        assert!(!check_command("BOX_LEAD_ADMIN=1 box-mode worker-01 off", &cfg, None).blocked);
        assert!(check_command("box-admin reboot", &cfg, None).blocked);
        assert!(!check_command("BOX_LEAD_ADMIN=1 box-admin reboot", &cfg, None).blocked);
        assert!(check_command("ssh worker-01 ls", &cfg, None).blocked);
        assert!(!check_command("box-run worker-01 --light -- 'ls'", &cfg, None).blocked);
        assert!(
            check_command("box-run workstation --light -- 'ssh worker-01 ls'", &cfg, None).blocked
        );
    }

    #[test]
    fn test_local_guard_enforce_and_eval_exempt() {
        let cfg = test_cfg("enforce");
        assert!(check_command("ls -la", &cfg, None).blocked);
        assert!(
            !check_command("box-run workstation --light -- 'ls -la | wc -l'", &cfg, None).blocked
        );
        assert!(
            check_command("box-run workstation --light -- \"echo $(whoami)\"", &cfg, None).blocked
        );
        assert!(!check_command("eval \"$(orchestrator-pick --next)\"", &cfg, None).blocked);
        assert!(!check_command("orchestrator-tasks list", &cfg, None).blocked);
    }

    #[test]
    fn test_macos_wrappers_in_guard() {
        let cfg_off = test_cfg("off");
        assert!(check_command("gtimeout 20 ssh worker-01 ls", &cfg_off, None).blocked);
        assert!(check_command("caffeinate -i ssh worker-01 ls", &cfg_off, None).blocked);
        assert!(check_command("caffeinate -t 60 box-mode worker-01 off", &cfg_off, None).blocked);
        assert!(check_command("arch -arm64 ssh worker-01 ls", &cfg_off, None).blocked);
        assert!(check_command("arch -x86_64 box-mode worker-01 off", &cfg_off, None).blocked);
        assert!(
            !check_command(
                "arch -arm64 -e BOX_LEAD_ADMIN=1 box-mode worker-01 off",
                &cfg_off,
                None
            )
            .blocked
        );
        assert!(check_command("taskpolicy -b ssh worker-01 ls", &cfg_off, None).blocked);
        assert!(check_command("taskpolicy -c utility box-mode worker-01 off", &cfg_off, None).blocked);

        let cfg_enf = test_cfg("enforce");
        assert!(
            !check_command("caffeinate -i box-run workstation --est 5m -- true", &cfg_enf, None)
                .blocked
        );
        assert!(
            !check_command("gtimeout 30 box-run workstation --light -- ls", &cfg_enf, None).blocked
        );
        assert!(check_command("caffeinate -i ls", &cfg_enf, None).blocked);
        assert!(check_command("arch -arm64 ls", &cfg_enf, None).blocked);
        assert!(check_command("taskpolicy -b ls", &cfg_enf, None).blocked);
    }

    #[test]
    fn test_format_block_message_with_boxes_and_alignment() {
        let cfg = test_cfg("off");
        let res = GuardResult {
            blocked: true,
            reason: "a direct ssh, scp, or rsync to a compute box".to_string(),
            hint: String::new(),
            warnings: Vec::new(),
        };

        let mut w1 = BoxConfig::default_for("worker-01");
        w1.cls = "worker".to_string();
        w1.tags = vec!["gpu".to_string()];
        w1.os = "linux".to_string();
        w1.arch = "x86_64".to_string();
        w1.mem_gb = Some(64);
        w1.slot_threads = Some(8);
        w1.slot_mem_gb = Some(32);

        let mut mac = BoxConfig::default_for("macos-01");
        mac.cls = "macos".to_string();
        mac.os = "darwin".to_string();

        let mut boxes = BTreeMap::new();
        boxes.insert("worker-01".to_string(), w1);
        boxes.insert("macos-01".to_string(), mac);

        let msg = format_block_message(&cfg, &res, &boxes);
        assert!(msg.contains(
            "Boxes:\n  macos-01: class=macos os=darwin\n  worker-01: class=worker tags=gpu os=linux arch=x86_64 mem=64G slot=8t/32G\n"
        ));
        assert!(msg.contains("  box-run --any BOX1,BOX2 --est DUR [--wait DUR] -- '<cmd>'"));
        assert!(msg.contains("  box-run --need arch=x86_64,mem=12g --est DUR [--wait DUR] -- '<cmd>'"));
        assert!(!msg.contains("Name one box only when the job needs that box."));

        let descs = [
            "show box modes, slots, and queue",
            "show the full queue and ETAs",
            "get an ETA without a submit",
            "run a short local command (60 s limit)",
            "run a shared job; waits in the queue with --wait DUR",
            "run an exclusive job (uses all slots of the box)",
            "run on the box of the list that can start first",
            "run on a box that satisfies the need (os, arch, mem, threads, gpu, vram)",
            "run a short check (60 s limit)",
            "copy files to or from a box",
        ];
        for desc in descs {
            let line = msg
                .lines()
                .find(|l| l.contains(desc))
                .unwrap_or_else(|| panic!("description absent: {desc}"));
            assert_eq!(line.find(desc), Some(50), "bad column for: {line}");
        }
    }

    #[test]
    fn test_format_block_message_empty_boxes_fallbacks() {
        let res = GuardResult {
            blocked: true,
            reason: "a direct ssh, scp, or rsync to a compute box".to_string(),
            hint: String::new(),
            warnings: Vec::new(),
        };
        let empty_boxes: BTreeMap<String, BoxConfig> = BTreeMap::new();

        let mut cfg_names = test_cfg("off");
        cfg_names.box_names = vec!["macos-01".to_string(), "worker-01".to_string()];
        let msg_names = format_block_message(&cfg_names, &res, &empty_boxes);
        assert!(msg_names.contains("Boxes:\n  macos-01\n  worker-01\n"));

        let mut cfg_none = test_cfg("off");
        cfg_none.box_names.clear();
        let msg_none = format_block_message(&cfg_none, &res, &empty_boxes);
        assert!(msg_none.contains("Boxes: none\n"));
        assert!(msg_none.contains("box-run @class --push"));
    }

    #[test]
    fn test_format_block_message_copy_and_target_guidance() {
        let res = GuardResult {
            blocked: true,
            reason: "a direct ssh, scp, or rsync to a compute box".to_string(),
            hint: String::new(),
            warnings: Vec::new(),
        };

        let mut ws = BoxConfig::default_for("workstation");
        ws.cls = "workstation".to_string();
        let mut w1 = BoxConfig::default_for("worker-01");
        w1.cls = "worker".to_string();
        let mut w2 = BoxConfig::default_for("worker-02");
        w2.cls = "worker".to_string();
        let mut mac = BoxConfig::default_for("macos-01");
        mac.cls = "macos".to_string();

        // Case 1: local_box is workstation; worker-01 and worker-02 have class worker.
        let cfg_ws = test_cfg("off");
        let mut boxes_ws = BTreeMap::new();
        boxes_ws.insert("workstation".to_string(), ws.clone());
        boxes_ws.insert("worker-01".to_string(), w1.clone());
        boxes_ws.insert("worker-02".to_string(), w2);

        let msg_ws = format_block_message(&cfg_ws, &res, &boxes_ws);
        let lines_ws: Vec<&str> = msg_ws.lines().collect();
        let ex_line = "  box-run @worker --push ./:myjob/ --pull myjob/out/:./out/ --est 20m --wait 2h -- 'cd ~/myjob && ./run.sh'";
        assert!(msg_ws.contains("Do not name workstation only because"));
        assert!(lines_ws.contains(&ex_line));
        assert!(!ex_line.contains("/tmp"));
        assert!(msg_ws.contains(
            "Name one box only for a timed comparison, for special hardware or tags, or for a very short job."
        ));
        assert!(msg_ws.contains("If not, use --need, @class, or --any."));
        assert!(!msg_ws.contains("Name one box only when the job needs that box."));

        let last_box_idx = lines_ws
            .iter()
            .position(|l| l.starts_with("  workstation: "))
            .unwrap();
        let owner_idx = lines_ws
            .iter()
            .position(|l| l.starts_with("The owner sets the mode with box-mode"))
            .unwrap();
        let new_lines = [
            "Do not name workstation only because the files of the job are there. Copy the files to a different box:",
            ex_line,
            "  --push LOCAL:REMOTE runs before the command; --pull REMOTE:LOCAL runs after it (rsync -a; 'dir/' copies the contents of dir).",
            "  REMOTE starts at the home folder of the box, and its parent folder must exist. Use only paths that exist on the box.",
            "Name one box only for a timed comparison, for special hardware or tags, or for a very short job.",
            "If not, use --need, @class, or --any.",
        ];
        assert_eq!(owner_idx - last_box_idx - 1, new_lines.len());
        for (offset, want) in new_lines.iter().enumerate() {
            assert_eq!(lines_ws[last_box_idx + 1 + offset], *want);
        }
        let example_from_msg = lines_ws
            .iter()
            .find(|l| l.contains("box-run @") && l.contains("--push"))
            .unwrap();
        assert!(!example_from_msg.contains("/tmp"));

        // Case 2: local_box is empty; macos-01 sorts before worker-01.
        let mut cfg_empty_local = test_cfg("off");
        cfg_empty_local.local_box.clear();
        let mut boxes_mac = BTreeMap::new();
        boxes_mac.insert("macos-01".to_string(), mac);
        boxes_mac.insert("worker-01".to_string(), w1);

        let msg_mac = format_block_message(&cfg_empty_local, &res, &boxes_mac);
        assert!(msg_mac.contains("Do not name the local box only because"));
        assert!(msg_mac.contains("box-run @macos --push"));
        let mac_ex_line = msg_mac
            .lines()
            .find(|l| l.contains("box-run @") && l.contains("--push"))
            .unwrap();
        assert!(!mac_ex_line.contains("/tmp"));

        // Case 3: workstation is the only configured box.
        let mut boxes_only_ws = BTreeMap::new();
        boxes_only_ws.insert("workstation".to_string(), ws);
        let msg_only_ws = format_block_message(&cfg_ws, &res, &boxes_only_ws);
        assert!(msg_only_ws.contains("box-run @class --push"));

        // Case 4: empty boxes map.
        let empty_boxes: BTreeMap<String, BoxConfig> = BTreeMap::new();
        let msg_empty = format_block_message(&cfg_ws, &res, &empty_boxes);
        assert!(msg_empty.contains("box-run @class --push"));
    }

    #[test]
    fn test_format_block_message_gpus_facts_line() {
        let cfg = test_cfg("off");
        let res = GuardResult {
            blocked: true,
            reason: "a direct ssh, scp, or rsync to a compute box".to_string(),
            hint: String::new(),
            warnings: Vec::new(),
        };

        let mut with_gpu = BoxConfig::default_for("worker-01");
        with_gpu.cls = "worker".to_string();
        with_gpu.gpus = Some(config::parse_gpus("nvidia:24g").unwrap());

        let mut no_gpu = BoxConfig::default_for("worker-02");
        no_gpu.cls = "worker".to_string();
        no_gpu.gpus = Some(Vec::new());

        let mut unknown = BoxConfig::default_for("workstation");
        unknown.cls = "workstation".to_string();
        unknown.gpus = None;

        let mut boxes = BTreeMap::new();
        boxes.insert("worker-01".to_string(), with_gpu);
        boxes.insert("worker-02".to_string(), no_gpu);
        boxes.insert("workstation".to_string(), unknown);

        let msg = format_block_message(&cfg, &res, &boxes);
        let w1_line = msg
            .lines()
            .find(|l| l.starts_with("  worker-01: "))
            .unwrap();
        let w2_line = msg
            .lines()
            .find(|l| l.starts_with("  worker-02: "))
            .unwrap();
        let ws_line = msg
            .lines()
            .find(|l| l.starts_with("  workstation: "))
            .unwrap();

        assert!(w1_line.contains("gpus=nvidia:24g"), "line={w1_line}");
        assert!(!w2_line.contains("gpus="), "line={w2_line}");
        assert!(!ws_line.contains("gpus="), "line={ws_line}");
    }

    #[test]
    fn test_format_block_message_example_class_platform() {
        let res = GuardResult {
            blocked: true,
            reason: "a direct ssh, scp, or rsync to a compute box".to_string(),
            hint: String::new(),
            warnings: Vec::new(),
        };
        let cfg = test_cfg("off");

        let make_box = |name: &str, cls: &str, os: &str, arch: &str, mode: &str| {
            let mut b = BoxConfig::default_for(name);
            b.cls = cls.to_string();
            b.os = os.to_string();
            b.arch = arch.to_string();
            b.mode = mode.to_string();
            b
        };

        // Case 1a: match os and arch over an earlier darwin box.
        let mut boxes_1a = BTreeMap::new();
        boxes_1a.insert(
            "workstation".to_string(),
            make_box("workstation", "workstation", "linux", "x86_64", "shared"),
        );
        boxes_1a.insert(
            "macos-01".to_string(),
            make_box("macos-01", "macos", "darwin", "arm64", "shared"),
        );
        boxes_1a.insert(
            "worker-01".to_string(),
            make_box("worker-01", "worker", "linux", "x86_64", "shared"),
        );
        let msg_1a = format_block_message(&cfg, &res, &boxes_1a);
        assert!(msg_1a.contains("box-run @worker --push"));

        // Case 1b: match os and arch when an earlier linux box has a different arch.
        let mut boxes_1b = BTreeMap::new();
        boxes_1b.insert(
            "workstation".to_string(),
            make_box("workstation", "workstation", "linux", "arm64", "shared"),
        );
        boxes_1b.insert(
            "macos-01".to_string(),
            make_box("macos-01", "macos", "darwin", "arm64", "shared"),
        );
        boxes_1b.insert(
            "worker-01".to_string(),
            make_box("worker-01", "worker-x86", "linux", "x86_64", "shared"),
        );
        boxes_1b.insert(
            "worker-02".to_string(),
            make_box("worker-02", "worker-arm", "linux", "arm64", "shared"),
        );
        let msg_1b = format_block_message(&cfg, &res, &boxes_1b);
        assert!(msg_1b.contains("box-run @worker-arm --push"));

        // Case 2: select a box with the same os when the remote box has no arch.
        let mut boxes_2 = BTreeMap::new();
        boxes_2.insert(
            "workstation".to_string(),
            make_box("workstation", "workstation", "linux", "x86_64", "shared"),
        );
        boxes_2.insert(
            "macos-01".to_string(),
            make_box("macos-01", "macos", "darwin", "arm64", "shared"),
        );
        boxes_2.insert(
            "worker-01".to_string(),
            make_box("worker-01", "worker", "linux", "", "shared"),
        );
        let msg_2 = format_block_message(&cfg, &res, &boxes_2);
        assert!(msg_2.contains("box-run @worker --push"));

        // Case 3: match os when the local box has no arch.
        let mut boxes_3 = BTreeMap::new();
        boxes_3.insert(
            "workstation".to_string(),
            make_box("workstation", "workstation", "linux", "", "shared"),
        );
        boxes_3.insert(
            "macos-01".to_string(),
            make_box("macos-01", "macos", "darwin", "", "shared"),
        );
        boxes_3.insert(
            "worker-01".to_string(),
            make_box("worker-01", "worker", "linux", "", "shared"),
        );
        let msg_3 = format_block_message(&cfg, &res, &boxes_3);
        assert!(msg_3.contains("box-run @worker --push"));

        // Case 4: select the first other box when no box has the same os.
        let mut boxes_4 = BTreeMap::new();
        boxes_4.insert(
            "workstation".to_string(),
            make_box("workstation", "workstation", "linux", "x86_64", "shared"),
        );
        boxes_4.insert(
            "macos-01".to_string(),
            make_box("macos-01", "macos", "darwin", "arm64", "shared"),
        );
        let msg_4 = format_block_message(&cfg, &res, &boxes_4);
        assert!(msg_4.contains("box-run @macos --push"));

        // Case 5: select the first box in name order when local_box is empty.
        let mut cfg_empty = test_cfg("off");
        cfg_empty.local_box.clear();
        let msg_5 = format_block_message(&cfg_empty, &res, &boxes_1a);
        assert!(msg_5.contains("box-run @macos --push"));

        // Case 6: use the default class when no other box exists.
        let mut boxes_6 = BTreeMap::new();
        boxes_6.insert(
            "workstation".to_string(),
            make_box("workstation", "workstation", "linux", "x86_64", "shared"),
        );
        let msg_6 = format_block_message(&cfg, &res, &boxes_6);
        assert!(msg_6.contains("box-run @class --push"));

        // Case 7: select a box with the same os and arch when its mode is off or drain.
        for mode in ["off", "drain"] {
            let mut boxes_mode = BTreeMap::new();
            boxes_mode.insert(
                "workstation".to_string(),
                make_box("workstation", "workstation", "linux", "x86_64", "shared"),
            );
            boxes_mode.insert(
                "macos-01".to_string(),
                make_box("macos-01", "macos", "darwin", "arm64", "shared"),
            );
            boxes_mode.insert(
                "worker-01".to_string(),
                make_box("worker-01", "worker", "linux", "x86_64", mode),
            );
            let msg_mode = format_block_message(&cfg, &res, &boxes_mode);
            assert!(msg_mode.contains("box-run @worker --push"), "mode={mode}");
        }
    }
}
