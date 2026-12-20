//! Multicall entry point for box-locks tools.

use std::collections::HashMap;
use std::path::Path;

use boxq::cli;
use boxq::errors::EX_USAGE;

const MULTICALL_NAMES: &[&str] = &[
    "box-run",
    "box-cp",
    "box-status",
    "box-mode",
    "box-queue",
    "box-config",
    "box-guard",
    "box-guard.sh",
    "box-guard-agy",
    "box-guard-agy.sh",
    "box-install",
    "box-hostpulse",
];

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let env: HashMap<String, String> = std::env::vars().collect();

    let invoked_name = args
        .first()
        .and_then(|s| Path::new(s).file_name())
        .and_then(|s| s.to_str())
        .unwrap_or("boxq");

    let code = if MULTICALL_NAMES.contains(&invoked_name) {
        cli::dispatch(invoked_name, &args[1..], &env)
    } else if args.len() >= 2 {
        cli::dispatch(&args[1], &args[2..], &env)
    } else {
        eprintln!("box: unknown command");
        EX_USAGE
    };

    std::process::exit(code);
}
