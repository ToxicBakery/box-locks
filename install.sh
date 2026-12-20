#!/usr/bin/env bash
# Install or restore the box-locks queue tools in a home folder.
# Usage:
#   install.sh [--dry-run] [--repo DIR] [--home DIR]
#   install.sh --restore DIR [--dry-run] [--home DIR]

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)"
COMMANDS=(box-run box-cp box-status box-mode box-queue box-config)
NEW_ONLY_COMMANDS=(box-queue box-config)

DRY_RUN=0
REPO_DIR="$SCRIPT_DIR"
HOME_DIR="${HOME:-}"
RESTORE_DIR=""
TMP_FILES=()

cleanup_tmp() {
    if [ "${#TMP_FILES[@]}" -gt 0 ]; then
        rm -f "${TMP_FILES[@]}"
    fi
}
trap cleanup_tmp EXIT

usage() {
    cat <<'EOF'
Usage:
  install.sh [--dry-run] [--repo DIR] [--home DIR]
  install.sh --restore DIR [--dry-run] [--home DIR]

Options:
  --dry-run      Show each check and each planned action, and change nothing.
  --repo DIR     Repository folder (default: folder of install.sh).
  --home DIR     Target home folder (default: $HOME).
  --restore DIR  Restore files from backup folder DIR and remove new links.
  -h, --help     Show this help text.
EOF
}

die() {
    printf 'install: %s\n' "$1" >&2
    exit 1
}

# Parse command-line options.
while [ $# -gt 0 ]; do
    case "$1" in
        --dry-run)
            DRY_RUN=1
            shift
            ;;
        --repo)
            [ $# -ge 2 ] || die "option --repo requires a folder"
            REPO_DIR="$2"
            shift 2
            ;;
        --repo=*)
            REPO_DIR="${1#--repo=}"
            shift
            ;;
        --home)
            [ $# -ge 2 ] || die "option --home requires a folder"
            HOME_DIR="$2"
            shift 2
            ;;
        --home=*)
            HOME_DIR="${1#--home=}"
            shift
            ;;
        --restore)
            [ $# -ge 2 ] || die "option --restore requires a backup folder"
            RESTORE_DIR="$2"
            shift 2
            ;;
        --restore=*)
            RESTORE_DIR="${1#--restore=}"
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            die "unknown argument: $1"
            ;;
    esac
done

[ -n "$HOME_DIR" ] || die "HOME is not set; give --home DIR"
[ -d "$HOME_DIR" ] || die "home folder does not exist: $HOME_DIR"
HOME_DIR="$(cd "$HOME_DIR" && pwd)"

BIN_DIR="${HOME_DIR}/.local/bin"
LIB_FILE="${HOME_DIR}/.local/lib/box-lock.sh"
HOOK_DIR="${HOME_DIR}/.claude/hooks"
HOOK_FILE="${HOOK_DIR}/box-guard.sh"
CONF_DIR="${HOME_DIR}/.config/box-locks"
STATE_DIR="${HOME_DIR}/.local/state/box-locks"
BACKUP_BASE="${HOME_DIR}/.local/share/box-locks"

# Check if a process id is alive and not a zombie.
pid_is_live() {
    local pid="$1"
    [[ "$pid" =~ ^[0-9]+$ ]] || return 1
    kill -0 "$pid" 2>/dev/null || return 1
    if [ -r "/proc/${pid}/stat" ]; then
        local stat_line rest state
        stat_line="$(cat "/proc/${pid}/stat" 2>/dev/null || true)"
        if [ -n "$stat_line" ]; then
            rest="${stat_line##*) }"
            state="${rest%% *}"
            if [ "$state" = "Z" ]; then
                return 1
            fi
        fi
    fi
    return 0
}

# Return 0 when conf_file already defines target_key.
conf_has_key() {
    local conf_file="$1"
    local target_key="$2"
    awk -v k="$target_key" '
        {
            sub(/\r$/, "")
            if ($0 ~ /^[ \t]*#/ || $0 ~ /^[ \t]*$/) next
            sub(/[ \t]#.*$/, "")
            pos = index($0, "=")
            if (pos == 0) next
            key = substr($0, 1, pos - 1)
            gsub(/^[ \t]+|[ \t]+$/, "", key)
            if (key == k) { found = 1; exit 0 }
        }
        END { exit(found ? 0 : 1) }
    ' "$conf_file"
}

# Restore files from a backup folder and remove new links absent from MANIFEST.
run_restore() {
    [ -d "$RESTORE_DIR" ] || die "backup folder does not exist: $RESTORE_DIR"
    RESTORE_DIR="$(cd "$RESTORE_DIR" && pwd)"
    local manifest="${RESTORE_DIR}/MANIFEST"
    [ -f "$manifest" ] || die "MANIFEST does not exist: $manifest"

    local -A restored_paths=()
    local -A restored_rels=()
    local line rel_path orig_path src parent_dir

    while IFS= read -r line || [ -n "$line" ]; do
        line="${line%$'\r'}"
        [[ -z "$line" || "$line" == \#* ]] && continue
        if [[ "$line" != *$'\t'* ]]; then
            die "bad MANIFEST line: $line"
        fi
        rel_path="${line%%$'\t'*}"
        orig_path="${line#*$'\t'}"
        src="${RESTORE_DIR}/${rel_path}"
        if [ ! -e "$src" ] && [ ! -L "$src" ]; then
            die "backup file is absent: $src"
        fi

        restored_paths["$orig_path"]=1
        restored_rels["$rel_path"]=1

        if [ "$DRY_RUN" -eq 1 ]; then
            printf 'would restore %s from %s\n' "$orig_path" "$src"
        else
            parent_dir="$(dirname "$orig_path")"
            mkdir -p "$parent_dir"
            if [ -L "$orig_path" ] || [ -e "$orig_path" ]; then
                rm -f "$orig_path"
            fi
            cp -a "$src" "$orig_path"
            printf 'restored %s from %s\n' "$orig_path" "$src"
        fi
    done < "$manifest"

    local cmd link_path rel_bin
    for cmd in "${NEW_ONLY_COMMANDS[@]}"; do
        link_path="${BIN_DIR}/${cmd}"
        rel_bin=".local/bin/${cmd}"
        if [ -z "${restored_paths[$link_path]:-}" ] && [ -z "${restored_rels[$rel_bin]:-}" ]; then
            if [ -L "$link_path" ]; then
                if [ "$DRY_RUN" -eq 1 ]; then
                    printf 'would remove link %s\n' "$link_path"
                else
                    rm -f "$link_path"
                    printf 'removed link %s\n' "$link_path"
                fi
            fi
        fi
    done
}

if [ -n "$RESTORE_DIR" ]; then
    run_restore
    exit 0
fi

# Validate the repository folder before the checks.
[ -d "$REPO_DIR" ] || die "repository folder does not exist: $REPO_DIR"
REPO_DIR="$(cd "$REPO_DIR" && pwd)"

for cmd in "${COMMANDS[@]}"; do
    [ -f "${REPO_DIR}/bin/${cmd}" ] || die "repository script is absent: ${REPO_DIR}/bin/${cmd}"
done
[ -f "${REPO_DIR}/hooks/box-guard.sh" ] || die "repository hook is absent: ${REPO_DIR}/hooks/box-guard.sh"
[ -f "${REPO_DIR}/config/queue.conf" ] || die "repository queue.conf is absent: ${REPO_DIR}/config/queue.conf"
[ -f "${REPO_DIR}/boxq/cli.py" ] || die "repository package is absent: ${REPO_DIR}/boxq/cli.py"
[ -f "${REPO_DIR}/boxq/guard.py" ] || die "repository guard module is absent: ${REPO_DIR}/boxq/guard.py"

# Run the four safety checks first.
check_failed=0

# Check 1: legacy waiter in a pending-exclusive file with a live pid.
legacy_waiters=()
if [ -d "$STATE_DIR" ]; then
    shopt -s nullglob
    for pend_file in "${STATE_DIR}"/*/pending-exclusive; do
        [ -f "$pend_file" ] || continue
        pend_pid="$(head -n 1 "$pend_file" 2>/dev/null | tr -d '[:space:]')"
        if [ -n "$pend_pid" ] && pid_is_live "$pend_pid"; then
            box_dir="$(dirname "$pend_file")"
            box_name="$(basename "$box_dir")"
            legacy_waiters+=("${box_name} (pid ${pend_pid}, ${pend_file})")
        fi
    done
    shopt -u nullglob
fi
if [ "${#legacy_waiters[@]}" -eq 0 ]; then
    printf 'check 1 (legacy waiters): ok\n'
else
    printf 'check 1 (legacy waiters): FAIL - active pending-exclusive: %s\n' \
        "$(IFS=', '; printf '%s' "${legacy_waiters[*]}")"
    check_failed=1
fi

# Check 2: busy slot lock of any box.
busy_slots=()
if [ -d "$STATE_DIR" ]; then
    shopt -s nullglob
    for lock_file in "${STATE_DIR}"/*/slot*.lock; do
        [ -e "$lock_file" ] || continue
        if ! flock -n "$lock_file" true 2>/dev/null; then
            busy_slots+=("$lock_file")
        fi
    done
    shopt -u nullglob
fi
if [ "${#busy_slots[@]}" -eq 0 ]; then
    printf 'check 2 (slot locks): ok\n'
else
    printf 'check 2 (slot locks): FAIL - busy lock: %s\n' \
        "$(IFS=', '; printf '%s' "${busy_slots[*]}")"
    check_failed=1
fi

# Check 3: request in state "waiting" or "running" in queue.json.
queue_json="${STATE_DIR}/queue.json"
if [ -f "$queue_json" ]; then
    check3_rc=0
    check3_out="$(
        python3 - "$queue_json" <<'PY' 2>&1
import json
import sys

path = sys.argv[1]
try:
    with open(path, encoding="utf-8") as fh:
        data = json.load(fh)
except Exception as err:
    print(f"cannot read {path}: {err}")
    sys.exit(2)

reqs = data.get("requests", [])
if not isinstance(reqs, list):
    print(f"bad requests field in {path}")
    sys.exit(2)

active = []
for req in reqs:
    if isinstance(req, dict) and req.get("state") in ("waiting", "running"):
        rid = req.get("id", "?")
        state = req.get("state")
        active.append(f"{rid} ({state})")

if active:
    print(", ".join(active))
    sys.exit(1)
sys.exit(0)
PY
    )" || check3_rc=$?
    if [ "$check3_rc" -eq 0 ]; then
        printf 'check 3 (queue.json): ok\n'
    elif [ "$check3_rc" -eq 1 ]; then
        printf 'check 3 (queue.json): FAIL - active requests in %s: %s\n' "$queue_json" "$check3_out"
        check_failed=1
    else
        printf 'check 3 (queue.json): FAIL - %s\n' "$check3_out"
        check_failed=1
    fi
else
    printf 'check 3 (queue.json): ok (no queue.json)\n'
fi

# Check 4: box-config check --no-ssh from the repository.
check4_rc=0
check4_out="$(
    PYTHONPATH="${REPO_DIR}${PYTHONPATH:+:${PYTHONPATH}}" \
    BOX_HOME="${HOME_DIR}" \
    BOX_CONF_DIR="${CONF_DIR}" \
    BOX_STATE_DIR="${STATE_DIR}" \
    python3 -m boxq.cli box-config check --no-ssh 2>&1
)" || check4_rc=$?
if [ "$check4_rc" -eq 0 ]; then
    printf 'check 4 (box-config check --no-ssh): ok\n'
    if [ -n "$check4_out" ]; then
        while IFS= read -r out_line; do
            printf '  %s\n' "$out_line"
        done <<< "$check4_out"
    fi
else
    printf 'check 4 (box-config check --no-ssh): FAIL (exit %d)\n' "$check4_rc"
    if [ -n "$check4_out" ]; then
        while IFS= read -r out_line; do
            printf '  %s\n' "$out_line"
        done <<< "$check4_out"
    fi
    check_failed=1
fi

if [ "$check_failed" -ne 0 ]; then
    if [ "$DRY_RUN" -eq 0 ]; then
        die "refused because one or more checks failed"
    fi
    printf 'install: dry-run continues after failed checks\n'
fi

# Select a unique backup folder path.
stamp="$(date +%Y%m%d-%H%M%S)"
backup_dir="${BACKUP_BASE}/backup-${stamp}"
if [ -e "$backup_dir" ]; then
    suffix=1
    while [ -e "${backup_dir}-${suffix}" ]; do
        suffix=$((suffix + 1))
    done
    backup_dir="${backup_dir}-${suffix}"
fi

# Collect current files for the backup.
backup_rels=()
for cmd in "${COMMANDS[@]}"; do
    rel=".local/bin/${cmd}"
    src="${HOME_DIR}/${rel}"
    if [ -e "$src" ] || [ -L "$src" ]; then
        backup_rels+=("$rel")
    fi
done

if [ -e "$LIB_FILE" ] || [ -L "$LIB_FILE" ]; then
    backup_rels+=(".local/lib/box-lock.sh")
fi

if [ -e "$HOOK_FILE" ] || [ -L "$HOOK_FILE" ]; then
    backup_rels+=(".claude/hooks/box-guard.sh")
fi

if [ -d "$CONF_DIR" ]; then
    LC_COLLATE=C
    shopt -s nullglob
    for conf_path in "${CONF_DIR}"/*.conf; do
        if [ -e "$conf_path" ] || [ -L "$conf_path" ]; then
            base="${conf_path##*/}"
            backup_rels+=(".config/box-locks/${base}")
        fi
    done
    shopt -u nullglob
fi

# Create the backup and write MANIFEST.
manifest_path="${backup_dir}/MANIFEST"
if [ "$DRY_RUN" -eq 1 ]; then
    printf 'would create backup folder: %s\n' "$backup_dir"
    if [ "${#backup_rels[@]}" -gt 0 ]; then
        for rel in "${backup_rels[@]}"; do
            printf 'would back up %s -> %s\n' "${HOME_DIR}/${rel}" "${backup_dir}/${rel}"
        done
    fi
    printf 'would write manifest: %s\n' "$manifest_path"
else
    mkdir -p "$backup_dir"
    printf 'backup folder: %s\n' "$backup_dir"
    printf '# Backup manifest: <backup_relpath>\t<original_path>\n' > "$manifest_path"
    if [ "${#backup_rels[@]}" -gt 0 ]; then
        for rel in "${backup_rels[@]}"; do
            src="${HOME_DIR}/${rel}"
            dst="${backup_dir}/${rel}"
            mkdir -p "$(dirname "$dst")"
            cp -a "$src" "$dst"
            printf '%s\t%s\n' "$rel" "$src" >> "$manifest_path"
            printf 'backed up %s -> %s\n' "$src" "$dst"
        done
    fi
    printf 'wrote manifest: %s\n' "$manifest_path"
fi

# Create links for the six commands and the hook.
if [ "$DRY_RUN" -eq 0 ]; then
    mkdir -p "$BIN_DIR" "$HOOK_DIR"
fi

for cmd in "${COMMANDS[@]}"; do
    target="${REPO_DIR}/bin/${cmd}"
    link_path="${BIN_DIR}/${cmd}"
    if [ "$DRY_RUN" -eq 1 ]; then
        printf 'would link %s -> %s\n' "$link_path" "$target"
    else
        ln -sfn "$target" "$link_path"
        printf 'linked %s -> %s\n' "$link_path" "$target"
    fi
done

hook_target="${REPO_DIR}/hooks/box-guard.sh"
if [ "$DRY_RUN" -eq 1 ]; then
    printf 'would link %s -> %s\n' "$HOOK_FILE" "$hook_target"
else
    ln -sfn "$hook_target" "$HOOK_FILE"
    printf 'linked %s -> %s\n' "$HOOK_FILE" "$hook_target"
fi

# Remove the legacy library after the backup copy.
if [ -e "$LIB_FILE" ] || [ -L "$LIB_FILE" ]; then
    if [ "$DRY_RUN" -eq 1 ]; then
        printf 'would remove %s (moved to backup)\n' "$LIB_FILE"
    else
        rm -f "$LIB_FILE"
        printf 'removed %s (moved to backup)\n' "$LIB_FILE"
    fi
fi

# Add absent config keys from config/install-keys/<box>.keys to <box>.conf.
keys_dir="${REPO_DIR}/config/install-keys"
if [ -d "$keys_dir" ]; then
    LC_COLLATE=C
    shopt -s nullglob
    for keys_file in "${keys_dir}"/*.keys; do
        [ -f "$keys_file" ] || continue
        base="${keys_file##*/}"
        box_name="${base%.keys}"
        conf_file="${CONF_DIR}/${box_name}.conf"
        [ -f "$conf_file" ] || continue

        to_add=()
        while IFS= read -r raw_line || [ -n "$raw_line" ]; do
            raw_line="${raw_line%$'\r'}"
            trimmed="${raw_line#"${raw_line%%[![:space:]]*}"}"
            [[ -z "$trimmed" || "$trimmed" == \#* ]] && continue
            [[ "$raw_line" == *=* ]] || continue
            key="${raw_line%%=*}"
            val="${raw_line#*=}"
            key="${key#"${key%%[![:space:]]*}"}"
            key="${key%"${key##*[![:space:]]}"}"
            val="${val#"${val%%[![:space:]]*}"}"
            val="${val%"${val##*[![:space:]]}"}"
            [ -n "$key" ] || continue

            # Never change protected keys or current keys.
            case "$key" in
                mode|slots|ssh)
                    continue
                    ;;
            esac
            if conf_has_key "$conf_file" "$key"; then
                continue
            fi
            to_add+=("${key}=${val}")
        done < "$keys_file"

        if [ "${#to_add[@]}" -gt 0 ]; then
            if [ "$DRY_RUN" -eq 1 ]; then
                for entry in "${to_add[@]}"; do
                    printf 'would add key to %s: %s\n' "$conf_file" "$entry"
                done
            else
                tmp_conf="$(mktemp "${CONF_DIR}/.${box_name}.conf.XXXXXX")"
                TMP_FILES+=("$tmp_conf")
                cp -p "$conf_file" "$tmp_conf"
                if [ -s "$tmp_conf" ] && [ -n "$(tail -c 1 "$tmp_conf")" ]; then
                    printf '\n' >> "$tmp_conf"
                fi
                for entry in "${to_add[@]}"; do
                    printf '%s\n' "$entry" >> "$tmp_conf"
                    printf 'added key to %s: %s\n' "$conf_file" "$entry"
                done
                mv "$tmp_conf" "$conf_file"
            fi
        fi
    done
    shopt -u nullglob
fi

# Copy queue.conf when the target does not exist.
src_qconf="${REPO_DIR}/config/queue.conf"
dst_qconf="${CONF_DIR}/queue.conf"
if [ ! -e "$dst_qconf" ] && [ ! -L "$dst_qconf" ]; then
    if [ "$DRY_RUN" -eq 1 ]; then
        printf 'would copy %s -> %s\n' "$src_qconf" "$dst_qconf"
    else
        mkdir -p "$CONF_DIR"
        cp "$src_qconf" "$dst_qconf"
        printf 'copied %s -> %s\n' "$src_qconf" "$dst_qconf"
    fi
else
    if [ "$DRY_RUN" -eq 1 ]; then
        printf 'would keep current %s\n' "$dst_qconf"
    else
        printf 'kept current %s\n' "$dst_qconf"
    fi
fi

if [ "$check_failed" -ne 0 ]; then
    die "dry-run found failed checks; a real run would refuse"
fi
