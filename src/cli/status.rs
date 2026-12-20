//! CLI parser and entry point for box-status.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::Value;

use crate::cli::{split_opt, wants_help};
use crate::clock::Clock;
use crate::config::{self, BoxConfig};
use crate::errors::{BoxError, BoxResult};
use crate::views;

const STATUS_USAGE: &str = "usage: box-status [TARGET ...] [--json]";
const STATUS_HELP: &str = "\
usage: box-status [TARGET ...] [--json]

Show the mode, active slots, and queue of compute boxes.

Arguments:
  TARGET      Optional box name, host alias, or @class (default: all boxes).

Options:
  --json      Print the status and queue as JSON.
  -h, --help  Show this help text and exit.";

#[derive(Debug, Clone, Default)]
pub struct StatusArgs {
    pub targets: Vec<String>,
    pub as_json: bool,
}

pub fn parse_status_args(argv: &[String]) -> BoxResult<StatusArgs> {
    let mut targets = Vec::new();
    let mut as_json = false;

    for arg in argv {
        if arg == "-h" || arg == "--help" {
            return Err(BoxError::usage(STATUS_USAGE));
        }
        if !arg.starts_with('-') {
            targets.push(arg.clone());
            continue;
        }
        let (opt, _, has_eq) = split_opt(arg);
        if opt == "--json" {
            if has_eq {
                return Err(BoxError::usage("option '--json' takes no value"));
            }
            as_json = true;
            continue;
        }
        return Err(BoxError::usage(format!("unknown option '{arg}'")));
    }

    Ok(StatusArgs { targets, as_json })
}

fn resolve_status_boxes(
    targets: &[String],
    boxes: &BTreeMap<String, BoxConfig>,
) -> BoxResult<Option<Vec<String>>> {
    if targets.is_empty() {
        return Ok(None);
    }
    let mut selected = Vec::new();
    for spec in targets {
        let target = config::resolve_target(Some(spec), None, &[], boxes)?;
        for box_name in config::candidates(&target, boxes) {
            if !selected.iter().any(|x| x == &box_name) {
                selected.push(box_name);
            }
        }
    }
    Ok(Some(selected))
}

/// Run the box-status command and return its exit code.
pub fn main_status(argv: &[String], env: &HashMap<String, String>) -> i32 {
    if wants_help(argv, &[]) {
        println!("{STATUS_HELP}");
        return 0;
    }
    match main_status_inner(argv, env) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("box: {}", err.message);
            err.code
        }
    }
}

fn main_status_inner(argv: &[String], env: &HashMap<String, String>) -> BoxResult<i32> {
    let args = parse_status_args(argv)?;
    let cdir = config::conf_dir(env);
    let sdir = config::state_dir(env);
    let clock = Clock::from_env(env).map_err(BoxError::usage)?;

    if !args.targets.is_empty() {
        let boxes = config::load_boxes(&cdir);
        resolve_status_boxes(&args.targets, &boxes)?;
    }

    let snap = views::take_snapshot(&cdir, &sdir, &clock)
        .map_err(|e| BoxError::refused(format!("snapshot error: {e}")))?;
    let selected = resolve_status_boxes(&args.targets, &snap.boxes)?;

    if args.as_json {
        let mut data = views::queue_json(&snap);
        if let Some(ref sel) = selected {
            let sel_set: HashSet<&str> = sel.iter().map(String::as_str).collect();
            if let Some(obj) = data.as_object_mut() {
                if let Some(Value::Array(boxes_arr)) = obj.get_mut("boxes") {
                    let mut by_name: HashMap<String, Value> = HashMap::new();
                    for item in boxes_arr.drain(..) {
                        if let Some(name) = item.get("name").and_then(Value::as_str) {
                            by_name.insert(name.to_string(), item);
                        }
                    }
                    for name in sel {
                        if let Some(item) = by_name.remove(name) {
                            boxes_arr.push(item);
                        }
                    }
                }
                if let Some(Value::Array(queue_arr)) = obj.get_mut("queue") {
                    queue_arr.retain(|entry| {
                        entry
                            .get("probable_box")
                            .and_then(Value::as_str)
                            .is_some_and(|b| sel_set.contains(b))
                    });
                }
            }
        }
        let pretty = serde_json::to_string_pretty(&data).unwrap_or_else(|_| "{}".to_string());
        println!("{pretty}");
    } else {
        println!("{}", views::status_text(&snap, selected.as_deref()));
    }
    Ok(0)
}
