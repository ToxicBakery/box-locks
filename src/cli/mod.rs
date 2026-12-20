//! Command-line parsers and entry points for box queue tools.

pub mod config_cmd;
pub mod hostpulse;
pub mod install;
pub mod mode;
pub mod queue;
pub mod run;
pub mod status;

use std::collections::HashMap;

use crate::copy;
use crate::errors::EX_USAGE;
use crate::guard;

const CP_HELP: &str = "\
usage: box-cp <box> -- rsync|scp <args ...>

Copy files to or from one compute box.

Rules:
  - The command after -- must be rsync or scp.
  - Each remote path must name <box> (box name, ssh name, or hosts entry).
  - The copy takes no job slot and has a 30m limit by default.
  - Copies are refused when the box is off or held.
  - Copies are also refused during or near an exclusive job without --allow-io.
  - For class targets or large transfers, use --push or --pull in box-run.

Options:
  -h, --help  Show this help text and exit.

Exit codes:
  <code>  The exit code of rsync or scp.
  64      Usage error (bad option, unknown box, or wrong remote host).
  75      Refused for now (box mode, exclusive job, or copy_max busy).
  76      Stopped at copy_timeout.
  77      Cancelled by SIGTERM.";

/// Return true when argv contains -h or --help before -- and option values.
pub fn wants_help(argv: &[String], value_opts: &[&str]) -> bool {
    let mut i = 0usize;
    while i < argv.len() {
        let arg = argv[i].as_str();
        if arg == "--" {
            return false;
        }
        if arg == "-h" || arg == "--help" {
            return true;
        }
        if value_opts.contains(&arg) {
            i += 2;
            continue;
        }
        i += 1;
    }
    false
}

/// Split a long option with '=' into (option, value, has_eq).
pub fn split_opt(arg: &str) -> (&str, Option<&str>, bool) {
    if arg.starts_with("--") {
        if let Some((opt, val)) = arg.split_once('=') {
            return (opt, Some(val), true);
        }
    }
    (arg, None, false)
}

/// Run the box-cp command and return its exit code.
pub fn main_cp(argv: &[String], env: &HashMap<String, String>) -> i32 {
    if wants_help(argv, &[]) {
        println!("{CP_HELP}");
        return 0;
    }
    copy::main_cp(argv, env)
}

/// Dispatch a box queue CLI command by name.
pub fn dispatch(cmd_name: &str, rest: &[String], env: &HashMap<String, String>) -> i32 {
    match cmd_name {
        "box-run" | "run" => run::main_run(rest, env),
        "box-cp" | "cp" => main_cp(rest, env),
        "box-status" | "status" => status::main_status(rest, env),
        "box-mode" | "mode" => mode::main_mode(rest, env),
        "box-queue" | "queue" => queue::main_queue(rest, env),
        "box-config" | "config" => config_cmd::main_config(rest, env),
        "box-guard" | "box-guard.sh" | "guard" => guard::main_guard(rest, env, false),
        "box-guard-agy" | "box-guard-agy.sh" => guard::main_guard(rest, env, true),
        "box-install" | "install" => install::main_install(rest, env),
        "box-hostpulse" | "hostpulse" => hostpulse::main_hostpulse(rest, env),
        _ => {
            eprintln!("box: unknown command '{cmd_name}'");
            EX_USAGE
        }
    }
}
