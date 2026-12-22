#!/usr/bin/bash

set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
repo_root="$(cd -- "${script_dir}/../.." && pwd -P)"

usage() {
    cat <<'EOF'
usage: stop_experiment_cluster.sh db|compute|all

  db             Stop frontends and compute daemons, keeping reopen services.
  compute        Stop compute DB processes, metadata_daemon. Use before deploy.
  all            Stop leftover run_ycsb_experiment.sh / init_on_node0.sh
                 processes on the controller, then compute DB processes, metadata_daemon,
                 my_nvmf_target, mkfs, extra nvmf hosts, and main-node
                 ZooKeeper.

The command never resets SPDK or reboots a node. A D-state role process
receives one SIGKILL and is checked for up to 30 seconds. D-state ZooKeeper
receives one SIGKILL and is checked for up to 10 seconds. Remaining processes
fail the command and prevent cleanup.
EOF
}

nodes=()
include_zookeeper=0
case "${1:-}" in
    -h|--help)
        usage
        exit 0
        ;;
    db|compute|all)
        ;;
    *)
        usage >&2
        exit 2
        ;;
esac

# shellcheck source=xz_run_new/tools/load_config.sh
source "${script_dir}/load_config.sh"
# shellcheck source=xz_run_new/tools/kill_nodes.sh
source "${script_dir}/kill_nodes.sh"

# Serialize teardown so a caller that sees the readiness marker cannot start a
# second role stop while another stop is still running. Collision fails closed;
# never wait for a prior stop that may have failed on a D-state process.
lock_key=$(printf '%s' "$repo_root" | cksum | awk '{print $1}')
exec 9>"${XZ_SSH_CONTROL_DIR}/stop-${lock_key}.lock"
if ! flock -n 9; then
    echo "error: another stop_experiment_cluster.sh is already running; not retrying" >&2
    exit 1
fi

case "${1:-}" in
    db|compute)
        [ "$#" -eq 1 ] || { usage >&2; exit 2; }
        mapfile -t nodes < <(xz_unique_nodes "${compute_node_list[@]}")
        keywords=(metadata_daemon)
        ;;
    all)
        [ "$#" -eq 1 ] || { usage >&2; exit 2; }
        nodes=("${cluster_node_list[@]}")
        extra="${SPDK_X_DIR}/xz_run_new/tmp/watch_extra_nvmf_hosts"
        if [ -f "$extra" ]; then
            while IFS= read -r nid || [ -n "$nid" ]; do
                nid="${nid%%#*}"
                nid="${nid//[[:space:]]/}"
                [ -n "$nid" ] || continue
                [[ "$nid" =~ ^[0-9]+$ ]] || continue
                nodes+=("$nid")
            done < "$extra"
        fi
        mapfile -t nodes < <(xz_unique_nodes "${nodes[@]}")
        keywords=(metadata_daemon target mkfs)
        include_zookeeper=1
        ;;
esac

# A leftover init/runner may still be launching roles. Terminate the entry
# before the role processes. Match only the two exact scripts under this repo,
# resolving relative argv entries against each process cwd; never match by
# basename alone. Skip this stop process, its ancestors, and ancestors of any
# concurrent stop script so nested stop calls cannot kill their caller.
leftover_experiment_entries() {
    python3 - "$repo_root" "$1" "${@:2}" <<'PY'
import os
import signal
import sys
import time

repo_root = os.path.realpath(sys.argv[1])
mode = sys.argv[2]
stop_script = os.path.realpath(
    os.path.join(repo_root, "xz_run_new/tools/stop_experiment_cluster.sh")
)
targets = {
    os.path.realpath(os.path.join(repo_root, "xz_run_new/init_on_node0.sh")),
    os.path.realpath(
        os.path.join(repo_root, "xz_run_new/run_exp/run_ycsb_experiment.sh")
    ),
}


def read_argv(pid):
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as fh:
            raw = fh.read()
    except OSError:
        return []
    return [part.decode("utf-8", "replace") for part in raw.split(b"\0") if part]


def ancestors(pid):
    seen = set()
    while pid > 1 and pid not in seen:
        seen.add(pid)
        try:
            with open(f"/proc/{pid}/status", encoding="utf-8") as fh:
                ppid = 0
                for line in fh:
                    if line.startswith("PPid:"):
                        ppid = int(line.split()[1])
                        break
        except (OSError, ValueError):
            break
        if ppid == pid:
            break
        pid = ppid
    return seen


def script_path(pid, arg):
    if os.path.isabs(arg):
        return os.path.realpath(arg)
    try:
        cwd = os.readlink(f"/proc/{pid}/cwd")
    except OSError:
        return ""
    return os.path.realpath(os.path.join(cwd, arg))


def bash_script_arg(argv):
    if not argv or os.path.basename(argv[0]) not in (
        "bash", "sh", "dash", "ksh"
    ):
        return ""
    index = 1
    while index < len(argv):
        arg = argv[index]
        if arg == "--":
            index += 1
            break
        if arg.startswith("-") and arg != "-":
            if "c" in arg[1:]:
                return ""
            index += 1
            continue
        break
    return argv[index] if index < len(argv) else ""


def process_state(pid):
    try:
        with open(f"/proc/{pid}/status", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("State:"):
                    return line.split()[1]
    except OSError:
        return ""
    return ""


def entry_script(pid, argv):
    arg = bash_script_arg(argv)
    if not arg:
        return ""
    resolved = script_path(pid, arg)
    if resolved in targets or resolved == stop_script:
        return resolved
    # A relative argv is resolved against the process cwd at scan time, but the
    # entry may already have cd'd elsewhere. Bash keeps the running script on
    # fd 255; use it only as this exact-path fallback.
    try:
        fd_path = os.readlink(f"/proc/{pid}/fd/255")
    except OSError:
        return resolved
    fd_resolved = os.path.realpath(fd_path)
    if fd_resolved in targets or fd_resolved == stop_script:
        return fd_resolved
    return resolved


def collect_entries():
    pids = [int(name) for name in os.listdir("/proc") if name.isdigit()]
    cmdlines = {pid: read_argv(pid) for pid in pids}
    protected = ancestors(os.getpid())
    for pid, argv in cmdlines.items():
        if entry_script(pid, argv) == stop_script:
            protected.update(ancestors(pid))

    entries = []
    for pid, argv in cmdlines.items():
        if pid in protected:
            continue
        resolved = entry_script(pid, argv)
        if resolved in targets:
            entries.append(
                (resolved.endswith("/run_ycsb_experiment.sh"), pid, resolved)
            )
    entries.sort()
    return entries


if mode == "list":
    for _is_runner, pid, resolved in collect_entries():
        print(f"{pid}\t{resolved}")
    raise SystemExit(0)
if mode != "stop":
    raise SystemExit(2)

entries = []
args = sys.argv[3:]
for index in range(0, len(args), 2):
    pid = int(args[index])
    resolved = args[index + 1]
    if entry_script(pid, read_argv(pid)) == resolved:
        entries.append(
            (resolved.endswith("/run_ycsb_experiment.sh"), pid, resolved)
        )
entries.sort()
for _is_runner, pid, resolved in entries:
    print(f"stop leftover experiment entry pid={pid} script={resolved}")
    try:
        os.kill(pid, signal.SIGUSR1)
    except OSError as exc:
        print(f"warning: failed to stop leftover entry pid={pid}: {exc}")

deadline = time.monotonic() + 30
pending = [pid for _is_runner, pid, _resolved in entries]
while pending and time.monotonic() < deadline:
    pending = [pid for pid in pending if process_state(pid) not in ("", "Z")]
    if pending:
        time.sleep(0.1)
if pending:
    print("error: experiment entry did not stop within 30s: " +
          " ".join(f"pid={pid} state={process_state(pid)}" for pid in pending),
          file=sys.stderr)
    raise SystemExit(1)
PY
}

if [ "$include_zookeeper" -eq 1 ]; then
    leftover_entries=()
    leftover_entries_output=$(leftover_experiment_entries list)
    if [ -n "$leftover_entries_output" ]; then
        mapfile -t leftover_entries <<<"$leftover_entries_output"
        leftover_args=()
        for entry in "${leftover_entries[@]}"; do
            leftover_args+=("${entry%%$'\t'*}" "${entry#*$'\t'}")
        done
        leftover_experiment_entries stop "${leftover_args[@]}"
    fi
fi

XZ_KILL_WAIT=comm_gone
ycsb_nodes=("${nodes[@]}")
if [[ "${YCSB_CLIENT_HOST:-}" =~ ^node([0-9]+)$ ]]; then
    ycsb_nodes+=("${BASH_REMATCH[1]}")
    mapfile -t ycsb_nodes < <(xz_unique_nodes "${ycsb_nodes[@]}")
fi
kill_process_in_all_node "${#ycsb_nodes[@]}" "${ycsb_nodes[@]}" ycsb
main_hosts=("$main_node_id" "${standby_compute_node_list[@]}")
kill_process_in_all_node "${#main_hosts[@]}" "${main_hosts[@]}" eLSM_daemon
if (( ${#secondary_compute_node_list[@]} )); then
    kill_process_in_all_node "${#secondary_compute_node_list[@]}" "${secondary_compute_node_list[@]}" eLSM_daemon
fi
verify_process_absent_in_all_node "${#ycsb_nodes[@]}" "${ycsb_nodes[@]}" ycsb eLSM_daemon
if (( ${#standby_compute_node_list[@]} )); then
    verify_process_absent_in_all_node "${#standby_compute_node_list[@]}" "${standby_compute_node_list[@]}" eLSM_daemon
fi
if [[ $1 == db ]]; then exit 0; fi

if [ "$include_zookeeper" -eq 1 ]; then
    stop_failed=0
    kill_process_in_all_node "${#nodes[@]}" "${nodes[@]}" "${keywords[@]}" || stop_failed=1
    stop_zookeeper_process || stop_failed=1
    if [ "$stop_failed" -ne 0 ]; then
        echo "error: cluster stop incomplete; preserving runtime files and skipping host restoration" >&2
        exit 1
    fi
    restore_failed=0
    "${script_dir}/configure_nic_irq_affinity.sh" restore || restore_failed=1
    "${script_dir}/configure_cpu_performance.sh" restore || restore_failed=1
    [ "$restore_failed" -eq 0 ] || exit 1
else
    kill_process_in_all_node "${#nodes[@]}" "${nodes[@]}" "${keywords[@]}"
fi
