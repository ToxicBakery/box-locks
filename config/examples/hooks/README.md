# Hook examples: make the box commands mandatory

These examples connect the command guard to Claude Code and to the Antigravity CLI (`agy`).
With the guard in `enforce` mode, an agent can start a shell command only through `box-run` or `box-cp`.
Thus the queue records all work, and the agents share the hosts.

| File | Target | Role |
|---|---|---|
| `claude-settings.json` | `~/.claude/settings.json` | `PreToolUse` hook for Claude Code |
| `agy-hooks.json` | `~/.gemini/config/hooks.json` | `PreToolUse` hook for `agy` |
| `queue-enforce.conf` | `~/.config/box-locks/queue.conf` | Guard keys for the default-deny rule |
| `agent-rules.md` | `~/.claude/CLAUDE.md` and `~/.gemini/AGENTS.md` | Rules that tell the agents how to select a box |

## Before you start

1. Install `boxq` with `boxq install`. The install writes the two wrapper scripts:
   - `~/.claude/hooks/box-guard.sh` starts `boxq guard`.
   - `~/.gemini/config/hooks/box-guard-agy.sh` starts `boxq guard --agy`.
2. Make a box config for the local host (see `../workstation.conf` or `../macos-host.conf`).
3. Make sure that `box-run <local_box> --light -- 'echo ok'` prints `ok`.

## Procedure

CAUTION: Tell the agents that work at this time before you start. When a hook and `local_guard=enforce` are both in place, the guard stops each direct command of each agent.

1. Add the keys of `queue-enforce.conf` to `~/.config/box-locks/queue.conf`.
   Set `local_box` to the name of your local box config.
2. Merge `claude-settings.json` into `~/.claude/settings.json`.
   Keep the other entries of `hooks.PreToolUse`. Do not replace the full file.
3. Merge `agy-hooks.json` into `~/.gemini/config/hooks.json`.
   Keep the other top-level entries of that file.
4. Add the box facts (`arch`, `mem_gb`, `threads`, and `gpus`) to each `<box>.conf`.
   `--need` does not select a box that has no data for a named key.
5. Run `BOX_LEAD_ADMIN=1 box-config check`. It makes sure that the `agy` hook is enabled.
6. Add the text of `agent-rules.md` to `~/.claude/CLAUDE.md` and to `~/.gemini/AGENTS.md`.
   Change the box names and the class names to your names.
   Change the `mem` value of the `--need` examples to a value below the slot share of your boxes.

Claude Code reads a changed `settings.json` after some seconds. A restart is not necessary.

## Notes on the Claude Code hook

- The matcher is `Bash|Monitor`. The `Monitor` tool also starts shell commands, so the matcher must include it.
- The guard reads `tool_input.command` from the hook input. It stops a command with exit code 2 and writes the refusal text to stderr.
- A second config folder (`CLAUDE_CONFIG_DIR`) has its own `settings.json` and its own `CLAUDE.md`. Add the same hook entry and the same rules to each config folder. The wrapper script can stay in `~/.claude/hooks/`.
- Subagents use the hooks of their parent session.

## Notes on the agy hook

- The matcher is `run_command`. The guard reads `toolCall.args.CommandLine` from the hook input.
- The guard always exits with code 0. It prints `{"decision":"deny","reason":"..."}` to stop a command, and `{}` to permit it.
- `box-config check` fails if a box key is in `~/.agy-docker/ssh` and no enabled `box-guard` hook is in `hooks.json`.

## How an agent works with the guard

| Work | Command |
|---|---|
| Short command (60 s limit) | `box-run <local_box> --light -- '<cmd>'` |
| Build, test, or other long job | `box-run <box\|@class> --est DUR --wait DUR -- '<cmd>'` |
| Job that needs box facts | `box-run --need arch=x86_64,mem=12g --est DUR --wait DUR -- '<cmd>'` |
| Job on a remote box with local files | `box-run @class --push LOCAL:REMOTE --pull REMOTE:LOCAL --est DUR --wait DUR -- '<cmd>'` |
| File copy | `box-cp <box> -- rsync\|scp <args>` |
| Queue state | `box-status`, `box-queue` |

- Put the full command in one quoted string after `--`. The `cd`, the pipes, and the redirects go inside the quotes.
- The guard does not select a box. Without the rules of `agent-rules.md`, agents pin most jobs to the local host, and the other boxes stay idle.
- The guard stops a wait loop (`while`, `sleep`). Start a long `box-run` as a background task, and wait for its end.
- A box job does not load the interactive shell profile. `box-run` adds only `~/.cargo/bin` to the end of the default `PATH`. Use the full path of each other tool that is not on the `PATH`.

## Test

Send a test input to each wrapper. The first command of each pair must be stopped, and the second must pass.

```bash
# Claude Code: exit code 2 with a refusal text, then exit code 0.
echo '{"tool_name":"Bash","tool_input":{"command":"ls"}}' | bash ~/.claude/hooks/box-guard.sh; echo "exit $?"
echo '{"tool_name":"Bash","tool_input":{"command":"box-run workstation --light -- ls"}}' | bash ~/.claude/hooks/box-guard.sh; echo "exit $?"

# agy: a "deny" decision, then {}.
echo '{"toolCall":{"name":"run_command","args":{"CommandLine":"ls"}}}' | bash ~/.gemini/config/hooks/box-guard-agy.sh
echo '{"toolCall":{"name":"run_command","args":{"CommandLine":"box-run workstation --light -- ls"}}}' | bash ~/.gemini/config/hooks/box-guard-agy.sh
```

## Stop the guard

Set `local_guard=off` in `queue.conf`. The guard then stops only a direct `ssh`, `scp`, or `rsync` to a box, and the owner commands.
