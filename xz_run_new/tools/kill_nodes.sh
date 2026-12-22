#!/usr/bin/bash

if [ "${XZ_SSH_WRAPPER_LOADED:-0}" != 1 ]; then
    _xz_script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
    source "${_xz_script_dir}/load_config.sh"
fi

_xz_proc_bash=$(cat <<'PROC_BASH'
proc_comm() {
    local comm_text
    if [ "${3:-}" = full ]; then
        { comm_text=$(<"/proc/$1/comm"); } 2>/dev/null || return 1
        printf -v "$2" '%s' "${comm_text//$'\n'/}"
    else
        IFS= read -r "$2" 2>/dev/null <"/proc/$1/comm"
    fi
}

pid_state() {
    local stat
    if { stat=$(<"/proc/$1/stat"); } 2>/dev/null; then
        stat=${stat##*) }
        printf '%s\n' "${stat%% *}"
    else
        printf '?\n'
    fi
}
PROC_BASH
)

_xz_proc_python=$(cat <<'PROC_PY'
import os


def proc_text(pid, name):
    with open(f"/proc/{pid}/{name}", errors="replace") as src:
        return src.read()


def proc_comm(pid):
    return proc_text(pid, "comm").rstrip("\n")


def proc_stat(pid):
    return proc_text(pid, "stat").rsplit(") ", 1)[1].split()


def proc_exe(pid):
    return os.readlink(f"/proc/{pid}/exe").removesuffix(" (deleted)")
PROC_PY
)

# comm still matches after the binary is replaced ("(deleted)" exe). Do not
# use pgrep -f; that would also match this inspector's own command line.
# Invoked as: bash -c SCRIPT xz-kill ACTION REPO [WAIT_POLICY] <keywords...>
# Kill wait policies (XZ_KILL_WAIT, kill mode only):
#   comm_gone (default): wait until /proc comm is gone. Stop/deploy/ELF replace.
#   until_dead: return when signaled PIDs are Z or gone; keep waiting if any D.
_xz_daemon_dir=build
if [[ ${ELSMTREE_FAULT_INJECTION_BIN:-0} == 1 ]]; then _xz_daemon_dir=build_fault; fi
_xz_remote_experiment_process_script=$(
    printf 'daemon_dir=%q\n' "$_xz_daemon_dir"
    printf '%s\n' "$_xz_proc_bash"
    cat <<'EOF'
set -eu
mode=$1
repo=$(realpath -e -- "$2")
shift 2
wait_until=comm_gone
if [ "${1:-}" = until_dead ] || [ "${1:-}" = comm_gone ]; then
    wait_until=$1
    shift
fi

keyword_to_executable() {
    case "$1" in
        eLSM_daemon) printf '%s\n' eLSM_daemon ;;
        ycsb) printf '%s\n' ycsb ;;
        metadata_daemon) printf '%s\n' metadata_daemon ;;
        target) printf '%s\n' my_nvmf_target ;;
        mkfs) printf '%s\n' mkfs ;;
        *)
            echo "error: unsupported process keyword: $1" >&2
            return 1
            ;;
    esac
}

wanted_name() {
    local comm=$1 pid=$2 executable path link resolved
    local -a paths
    for executable in "${executables[@]}"; do
        paths=()
        case "$executable" in
            metadata_daemon|eLSM_daemon)
                [[ "$comm" == "$executable" ]] || continue
                paths=("$repo/build/leveldb_new/build/$executable" "$repo/build/leveldb_new/build_fault/$executable")
                ;;
            ycsb)
                if [[ "$comm" == "ycsb" ]]; then
                    paths=("$repo/YCSB-cpp/build/ycsb")
                elif [[ "$comm" == ycsb_kvlog || "$comm" == kv_log_verify ]]; then
                    paths=("$repo/YCSB-cpp/build_kvlog/$comm")
                else
                    continue
                fi
                ;;
            my_nvmf_target)
                [[ "$comm" == "${executable:0:15}" || "$comm" == spdk_env || "$comm" == reactor_* ]] || continue
                paths=("$repo/my-nvmf-target/build/my_nvmf_target")
                ;;
            mkfs)
                [[ "$comm" == "${executable:0:15}" || "$comm" == spdk_env || "$comm" == reactor_* ]] || continue
                paths=("$repo/test/blobfs/mkfs/mkfs")
                ;;
            *)
                [[ "$comm" == "${executable:0:15}" ]] || continue
                paths=("$repo/build/leveldb_new/build/$executable")
                ;;
        esac
        link=$(sudo -n readlink -- "/proc/$pid/exe" 2>/dev/null) || {
            local st try
            for ((try = 0; try < 40; ++try)); do
                st=$(pid_state "$pid")
                if [[ ! -e /proc/$pid || ! -e /proc/$pid/stat || $st == Z ]]; then
                    st=gone
                    break
                fi
                sleep 0.05
            done
            [[ $st == gone ]] && continue
            echo "error: cannot verify ELF for $comm pid=$pid (state=$st)" >&2
            exit 1
        }
        resolved=$(realpath -m -- "${link% (deleted)}")
        for path in "${paths[@]}"; do
            [[ "$resolved" == "$(realpath -m -- "$path")" ]] && return 0
        done
    done
    return 1
}

collect_matching_pids() {
    matching_pids=()
    matching_names=()
    local commfile comm pid
    for commfile in /proc/[0-9]*/comm; do
        [ -r "$commfile" ] || continue
        pid=${commfile#/proc/}
        pid=${pid%/comm}
        proc_comm "$pid" comm || continue
        wanted_name "$comm" "$pid" || continue
        matching_pids+=("$pid")
        matching_names+=("$comm")
    done
}

describe_pid() {
    local pid=$1
    ps -p "$pid" -o user,pid,ppid,stat,wchan:20,etime,args --no-headers 2>/dev/null \
        || echo "pid=${pid} (ps unavailable)"
}

report_leftovers_and_fail() {
    local executable=$1
    shift
    local pid state hung=0
    echo "error: ${executable} still present: $*" >&2
    for pid in "$@"; do
        state=$(pid_state "$pid")
        echo "error: leftover $(describe_pid "$pid") stat=${state}" >&2
        case "$state" in
            *D*)
                hung=1
                echo "error: pid ${pid} remains in D-state. Do not run setup.sh reset until all experiment processes have disappeared. Do not reboot." >&2
                ;;
        esac
    done
    if [ "$hung" -eq 1 ]; then
        echo "error: uninterruptible leftover process; refusing to claim kill/verify success" >&2
    fi
    exit 1
}

executables=()
for keyword in "$@"; do
    executables+=("$(keyword_to_executable "$keyword")")
done

if [ "$mode" != kill ] && [ "$mode" != verify ] && [ "$mode" != verify-running ] && [ "$mode" != report ]; then
    echo "error: unsupported process action: ${mode}" >&2
    exit 1
fi

collect_matching_pids
if [ "$mode" = verify-running ]; then
    if [ "${#matching_pids[@]}" -ne 1 ]; then
        echo "error: expected one running $*, found ${#matching_pids[@]}" >&2
        exit 1
    fi
    pid=${matching_pids[0]}
    state=$(pid_state "$pid")
    case "$state" in
        D|Z|X|T|t|'?'|'') echo "error: unhealthy $* pid=$pid state=$state" >&2; exit 1 ;;
    esac
    echo "Verified $* is running: pid=$pid state=$state"
    exit 0
fi
if [ "$mode" = report ]; then
    if [ "${#matching_pids[@]}" -eq 0 ]; then
        echo "no matching experiment processes"
        exit 0
    fi
    found_d_state=0
    idx=0
    for pid in "${matching_pids[@]}"; do
        state=$(pid_state "$pid")
        echo "process $(describe_pid "$pid") comm=${matching_names[$idx]} stat=${state}"
        case "$state" in
            *D*)
                echo "error: pid ${pid} remains in D-state. Do not run setup.sh reset until all experiment processes have disappeared. Do not reboot." >&2
                found_d_state=1
                ;;
        esac
        idx=$((idx + 1))
    done
    if [ "$found_d_state" -eq 1 ]; then
        exit 2
    fi
    exit 0
fi

if [ "$mode" = kill ]; then
    signaled_pids=("${matching_pids[@]}")
    signaled_names=("${matching_names[@]}")
    idx=0
    for pid in "${signaled_pids[@]}"; do
        if ! proc_comm "$pid" current || [[ "$current" != "${signaled_names[idx]}" ]] ||
           ! wanted_name "$current" "$pid"; then
            idx=$((idx + 1))
            continue
        fi
        sig=KILL
        if [[ "$current" == eLSM_daemon && "$wait_until" != until_dead &&
              $(pid_state "$pid") != D ]]; then
            sig=TERM
        fi
        echo "KILL_TRACE event=pre_signal ts=$(date +%s.%N) pid=$pid comm=${signaled_names[$idx]} state=$(pid_state "$pid") wchan=$(cat "/proc/${pid}/wchan" 2>/dev/null || echo na)"
        sudo kill "-$sig" "$pid" || {
            echo "warning: kill -$sig ${pid} returned $?"
        }
        echo "KILL_TRACE event=signal_sent ts=$(date +%s.%N) pid=$pid comm=${signaled_names[$idx]} state=$(pid_state "$pid") wchan=$(cat "/proc/${pid}/wchan" 2>/dev/null || echo na)"
        echo "Killing process: $(describe_pid "$pid") comm=${signaled_names[$idx]}"
        idx=$((idx + 1))
    done
    # After the single signal, only poll those PIDs until /proc is gone.
    # Do not rescan every /proc/*/comm each round: that costs ~1s on a storage
    # node and made KILL_START→KILL_DONE look like a 10s "kill".  A leftover
    # match still fails at the 30s bound via the final collect below.
    first_d_logged=0
    wait_round=0
    wait_deadline_ns=$(($(date +%s%N) + 30000000000))
    wait_pids=("${signaled_pids[@]}")
    while [ "${#wait_pids[@]}" -gt 0 ]; do
        still_pids=()
        for pid in "${wait_pids[@]}"; do
            if [ ! -r "/proc/${pid}/comm" ]; then
                continue
            fi
            state=$(pid_state "$pid")
            wchan=$(cat "/proc/${pid}/wchan" 2>/dev/null || echo na)
            echo "KILL_TRACE event=wait ts=$(date +%s.%N) pid=$pid state=${state} wchan=${wchan} wait_round=${wait_round}"
            case "$state" in
                *D*)
                    if [ "$first_d_logged" = 0 ]; then
                        echo "KILL_TRACE event=dstate_first ts=$(date +%s.%N) pid=$pid state=${state} wchan=${wchan} wait_round=${wait_round}"
                        first_d_logged=1
                    fi
                    echo "Waiting for post-signal D-state pid ${pid} to disappear naturally (round ${wait_round}, bound 30s)" >&2
                    still_pids+=("$pid")
                    ;;
                *Z* | *z*)
                    echo "KILL_TRACE event=dead_z ts=$(date +%s.%N) pid=$pid wait_round=${wait_round}"
                    if [ "$wait_until" != until_dead ]; then
                        still_pids+=("$pid")
                    fi
                    ;;
                *)
                    still_pids+=("$pid")
                    ;;
            esac
        done
        wait_pids=("${still_pids[@]}")
        if [ "${#wait_pids[@]}" -eq 0 ]; then
            if [ "$wait_until" = until_dead ]; then
                echo "KILL_TRACE event=until_dead ts=$(date +%s.%N) wait_round=${wait_round}"
            else
                echo "KILL_TRACE event=comm_gone ts=$(date +%s.%N) wait_round=${wait_round}"
            fi
            break
        fi
        now_ns=$(date +%s%N)
        if [ "$now_ns" -ge "$wait_deadline_ns" ]; then
            echo "KILL_TRACE event=wait_timeout ts=$(date +%s.%N) wait_round=${wait_round}"
            report_leftovers_and_fail "${signaled_names[*]}" "${wait_pids[@]}"
        fi
        sleep 0.2
        wait_round=$((wait_round + 1))
    done
    collect_matching_pids
    if [ "$wait_until" = until_dead ]; then
        live_pids=()
        live_names=()
        idx=0
        for pid in "${matching_pids[@]}"; do
            state=$(pid_state "$pid")
            case "$state" in
                *Z* | *z* | \?)
                    ;;
                *)
                    live_pids+=("$pid")
                    live_names+=("${matching_names[$idx]}")
                    ;;
            esac
            idx=$((idx + 1))
        done
        matching_pids=("${live_pids[@]}")
        matching_names=("${live_names[@]}")
    fi
fi

if [ "${#matching_pids[@]}" -gt 0 ]; then
    report_leftovers_and_fail "${matching_names[*]}" "${matching_pids[@]}"
fi
EOF
)

_xz_parse_kill_node_args() {
    _xz_kill_node_cnt=$1
    shift 1
    _xz_kill_nodes=()
    local i
    for ((i = 0; i < _xz_kill_node_cnt; i++)); do
        _xz_kill_nodes+=("node$1")
        shift 1
    done
    _xz_kill_keywords=("$@")
}

_xz_run_experiment_process_action_on_nodes() {
    local action=$1
    local node rc
    local pids=()
    local started_nodes=()
    echo "node_list: ${_xz_kill_nodes[*]}"
    echo "${action} processes on nodes: ${_xz_kill_nodes[*]} with keywords: ${_xz_kill_keywords[*]}"

    # Nodes do not share process state, so inspect/signal them concurrently.
    # The final wait remains a barrier: callers cannot proceed to deploy/reset
    # unless every node has independently completed its bounded verification.
    for node in "${_xz_kill_nodes[@]}"; do
        (
            echo "--------------- ${node} ${action} -----------------------"
            # Pass the inspector as bash -c text, not stdin: the SSH wrapper
            # may retry, and retries cannot reread a consumed here-string.
            # shellcheck disable=SC2029
            kill_wait=""
            if [ "$action" = kill ]; then
                kill_wait="${XZ_KILL_WAIT:-comm_gone}"
            fi
            if ssh "$node" "bash -c $(printf '%q' "${_xz_remote_experiment_process_script}") xz-kill ${action} $(printf '%q' "$SPDK_X_DIR") ${kill_wait} ${_xz_kill_keywords[*]}"; then
                echo -e "\e[32m--------------- ${node} ${action} ok --------------------\e[0m"
            else
                rc=$?
                echo "error: ${node} ${action} failed" >&2
                exit "$rc"
            fi
        ) &
        pids+=($!)
        started_nodes+=("$node")
    done
    process_action_failed() {
        echo "error: ${started_nodes[$1]} ${action} did not complete safely" >&2
    }
    xz_wait_pids process_action_failed "${pids[@]}"
}

kill_process_in_all_node() {
    _xz_parse_kill_node_args "$@"
    _xz_run_experiment_process_action_on_nodes kill || return 1
    echo "All matching processes killed and re-checked absent on remote nodes."
}

kill_primary_target_stream_on_node() {
    local nid=$1 token=$2 expected_exe_path=$3 remote_cmd ssh_pid="" rc=0
    local -a ssh_command
    [[ "$nid" =~ ^[0-9]+$ && -n "$token" ]] || return 2
    remote_cmd=$(cat <<EOF
exec python3 -u - $(printf '%q ' "$nid" "$token" "$expected_exe_path") 3<&0 <<'PY'
EOF
    )
    remote_cmd+=$'\n'"${_xz_proc_python}"
    remote_cmd+=$'\n'$(cat <<'EOF'
import select
import signal
import subprocess
import sys
import time

nid, token, expected_exe_path = sys.argv[1:]
sys.stdin = os.fdopen(3)


def proc_state(pid):
    try:
        return proc_stat(pid)[0]
    except (FileNotFoundError, ProcessLookupError, IndexError):
        return "?"


def is_live(state):
    return state not in ("Z", "z", "X", "x", "?")


def target(pid):
    try:
        comm = proc_comm(pid)
    except (FileNotFoundError, ProcessLookupError):
        return None
    renamed = comm == "spdk_env" or comm.startswith("reactor_")
    if comm != "my_nvmf_target" and not renamed:
        return None
    state = proc_state(pid)
    if is_live(state) and (renamed or expected_exe_path):
        try:
            exe = proc_exe(pid)
        except (FileNotFoundError, ProcessLookupError):
            if not is_live(proc_state(pid)):
                return None
            raise
        if renamed and os.path.basename(exe) != "my_nvmf_target":
            return None
        if expected_exe_path and exe != expected_exe_path:
            return None
    return pid, comm, state


def find_targets():
    targets = []
    with os.scandir("/proc") as entries:
        for entry in entries:
            if not entry.name.isdigit():
                continue
            match = target(int(entry.name))
            if match is not None:
                targets.append(match)
    return targets


def wchan(pid):
    try:
        return proc_text(pid, "wchan").strip() or "na"
    except OSError:
        return "na"


def trace(event, rt, mono, extra):
    print(f"KILL_TRACE event={event} ts={rt:.9f} mono_ns={mono} {extra}", flush=True)


live_targets = [entry for entry in find_targets() if is_live(entry[2])]
if len(live_targets) != 1:
    sys.exit(f"error: node{nid}: expected one live my_nvmf_target, found {len(live_targets)}: {live_targets}")

pid, comm, st = live_targets[0]
pfd = os.pidfd_open(pid, 0)
try:
    poller = select.poll()
    poller.register(pfd, select.POLLIN)
    current = target(pid)
    if current is None or not is_live(current[2]) or poller.poll(0):
        sys.exit(f"error: node{nid}: target pid {pid} changed before SIGKILL")
    _, comm, st = current
    trace("pre_signal", time.time(), time.monotonic_ns(),
          f"pid={pid} comm={comm} state={st} wchan={wchan(pid)}")
    if os.geteuid() == 0:
        os.kill(pid, signal.SIGKILL)
    else:
        subprocess.run(["sudo", "-n", "kill", "-9", str(pid)], check=True)
    sig_rt, sig_mono = time.time(), time.monotonic_ns()
    trace("signal_sent", sig_rt, sig_mono,
          f"pid={pid} comm={comm} state={proc_state(pid)} wchan={wchan(pid)}")

    deadline = sig_mono + 30_000_000_000
    dstate_logged = False
    wait_round = 0
    while time.monotonic_ns() < deadline:
        st = proc_state(pid)
        pidfd_ready = bool(poller.poll(0))
        if not is_live(st) or pidfd_ready:
            dead_rt, dead_mono = time.time(), time.monotonic_ns()
            trace("dead_z", dead_rt, dead_mono, f"pid={pid} state={st} wait_round={wait_round}")
            if pidfd_ready:
                trace("pidfd_dead", dead_rt, dead_mono, f"pid={pid}")
            break
        if st == "D" and not dstate_logged:
            trace("dstate_first", time.time(), time.monotonic_ns(),
                  f"pid={pid} state={st} wchan={wchan(pid)} wait_round={wait_round}")
            dstate_logged = True
        time.sleep(min(0.001, max(0.0, (deadline - time.monotonic_ns()) / 1e9)))
        wait_round += 1
    else:
        trace("wait_timeout", time.time(), time.monotonic_ns(),
              f"pid={pid} state={proc_state(pid)} wchan={wchan(pid)}")
        sys.exit(1)

    live_targets = [entry for entry in find_targets() if is_live(entry[2])]
    if live_targets:
        sys.exit(f"error: node{nid}: live my_nvmf_target remains: {live_targets}")
    trace("until_dead", time.time(), time.monotonic_ns(), f"wait_round={wait_round}")
    print(f"KILL_DEATH_TOKEN token={token} node={nid} pid={pid} ts={dead_rt:.9f} mono_ns={dead_mono}", flush=True)

    ack_expected = f"FREEZE_ACK {token}\n".encode()
    ack = b""
    ack_deadline = time.monotonic() + 2.0
    while len(ack) < len(ack_expected):
        remaining = ack_deadline - time.monotonic()
        if remaining <= 0 or not select.select([sys.stdin], [], [], remaining)[0]:
            break
        chunk = os.read(sys.stdin.fileno(), len(ack_expected) + 1 - len(ack))
        if not chunk:
            break
        ack += chunk
        if not ack_expected.startswith(ack):
            break
    if ack == ack_expected:
        ack_rt, ack_mono = time.time(), time.monotonic_ns()
        rtt_dead_z_ms = (ack_mono - dead_mono) / 1e6
        rtt_signal_ms = (ack_mono - sig_mono) / 1e6
        trace("freeze_ack", ack_rt, ack_mono,
              f"rtt_dead_z_ms={rtt_dead_z_ms:.3f} rtt_signal_ms={rtt_signal_ms:.3f}")
finally:
    os.close(pfd)
PY
EOF
    )
    trap 'if [ -n "$ssh_pid" ]; then kill -TERM "$ssh_pid" 2>/dev/null || true; fi; exit 143' TERM
    read -r -a ssh_command <<<"$XZ_LOCAL_RSYNC_SSH"
    command "${ssh_command[@]}" "node${nid}" "$remote_cmd" <&0 &
    ssh_pid=$!
    wait "$ssh_pid" || rc=$?
    trap - TERM
    return "$rc"
}

# Fail if any ycsb / my_nvmf_target still exists. Call immediately
# before setup.sh reset so a missed kill cannot start VFIO unbind.
verify_process_absent_in_all_node() {
    _xz_parse_kill_node_args "$@"
    _xz_run_experiment_process_action_on_nodes verify || return 1
    echo "Verified no matching experiment processes on remote nodes."
}

verify_process_running_in_all_node() {
    _xz_parse_kill_node_args "$@"
    _xz_run_experiment_process_action_on_nodes verify-running
}

# Read-only inventory. It reports matching processes and returns 2 if any is
# in D state. Unlike verify, ordinary running processes are not an error.
report_processes_in_all_node() {
    _xz_parse_kill_node_args "$@"
    _xz_run_experiment_process_action_on_nodes report || return $?
}

# ZooKeeper follows the configured main node. Match it remotely by Java main
# class and the canonical project zoo.cfg path; never use pgrep -f.
_xz_remote_zookeeper_process_script=$(
    printf '%s\n' "$_xz_proc_bash"
    cat <<'EOF'
set -euo pipefail
action=$1
expected_cfg=$(realpath -m -- "$2")
data_dir=$3

collect() {
    pids=()
    local commfile comm pid resolved i
    local -a argv=()
    for commfile in /proc/[0-9]*/comm; do
        [ -r "$commfile" ] || continue
        pid=${commfile#/proc/}; pid=${pid%/comm}
        proc_comm "$pid" comm full || continue
        [ "$comm" = java ] || continue
        [ -r "/proc/${pid}/cmdline" ] || continue
        argv=(); mapfile -d '' -t argv < "/proc/${pid}/cmdline" || continue
        for ((i = 0; i + 1 < ${#argv[@]}; ++i)); do
            [ "${argv[$i]}" = org.apache.zookeeper.server.quorum.QuorumPeerMain ] || continue
            resolved=$(realpath -m -- "${argv[$((i + 1))]}")
            [ "$resolved" = "$expected_cfg" ] && pids+=("$pid")
            break
        done
    done
}

describe() { ps -p "$1" -o user,pid,ppid,stat,wchan:20,etime,comm --no-headers 2>/dev/null || printf 'pid=%s\n' "$1"; }

collect
case "$action" in
  report)
    [ "${#pids[@]}" -gt 0 ] || { echo 'no matching ZooKeeper process'; exit 0; }
    found_d=0
    for pid in "${pids[@]}"; do
        current=$(pid_state "$pid")
        echo "zookeeper $(describe "$pid") stat=${current}"
        [[ "$current" = *D* ]] && found_d=1
    done
    [ "$found_d" -eq 0 ] || exit 2
    ;;
  verify-absent)
    [ "${#pids[@]}" -eq 0 ] || {
        echo "error: ZooKeeper is still running" >&2
        for pid in "${pids[@]}"; do describe "$pid" >&2; done
        exit 1
    }
    echo 'Verified ZooKeeper is absent.'
    ;;
  verify-running)
    [ "${#pids[@]}" -eq 1 ] || {
        echo "error: expected exactly one project ZooKeeper process, found ${#pids[@]}" >&2
        exit 1
    }
    pid=${pids[0]}; current=$(pid_state "$pid")
    case "$current" in D|Z|X|'?') echo "error: unhealthy ZooKeeper state=${current}" >&2; exit 1;; esac
    echo "Verified ZooKeeper is running: pid=${pid} state=${current}"
    ;;
  stop)
    [ "${#pids[@]}" -gt 0 ] || { echo 'ZooKeeper is already stopped.'; exit 0; }
    [ "${#pids[@]}" -eq 1 ] || { echo "error: refusing to stop ${#pids[@]} ZooKeeper processes" >&2; exit 1; }
    pid=${pids[0]}; current=$(pid_state "$pid")
    if [[ "$current" = *D* ]]; then
        echo "Stopping D-state ZooKeeper once with SIGKILL: $(describe "$pid")"
        kill -KILL "$pid"
    else
        echo "Stopping ZooKeeper once with SIGTERM: $(describe "$pid")"
        kill -TERM "$pid"
    fi
    deadline=$(($(date +%s%N) + 10000000000))
    while [[ -e /proc/$pid && $(date +%s%N) -lt $deadline ]]; do sleep 0.1; done
    [[ ! -e /proc/$pid ]] || { echo "error: ZooKeeper pid=$pid remains after 10s" >&2; exit 1; }
    collect
    [ "${#pids[@]}" -eq 0 ] || { echo 'error: ZooKeeper did not disappear within 10 seconds; preserving runtime files and stopping cleanup' >&2; exit 1; }
    pid_file="${data_dir}/zookeeper_server.pid"
    if [ -f "$pid_file" ] && [ "$(<"$pid_file")" = "$pid" ]; then rm -f -- "$pid_file"; fi
    ;;
  *) echo "error: unsupported ZooKeeper action: ${action}" >&2; exit 2;;
esac
EOF
)

_xz_zookeeper_action() {
    local action=$1 host rc=0 worst=0
    local -a pids=() hosts=()
    for host in "${zk_host_list[@]}"; do
        (
            set -o pipefail
            ssh "$host" "bash -c $(printf '%q' "$_xz_remote_zookeeper_process_script") xz-zk $(printf '%q' "$action") $(printf '%q' "${ZK_HOME}/conf/zoo.cfg") $(printf '%q' "$ZK_DATA_DIR")" \
                | sed "s/^/[${host}] /"
        ) &
        pids+=($!)
        hosts+=("$host")
    done
    for i in "${!pids[@]}"; do
        rc=0
        wait "${pids[$i]}" || rc=$?
        if [ "$rc" -eq 2 ]; then
            worst=2
        elif [ "$rc" -ne 0 ] && [ "$worst" -ne 2 ]; then
            worst=1
        fi
    done
    return "$worst"
}

report_zookeeper_process() { _xz_zookeeper_action report; }
verify_zookeeper_absent() { _xz_zookeeper_action verify-absent; }
verify_zookeeper_running() { _xz_zookeeper_action verify-running; }
stop_zookeeper_process() { _xz_zookeeper_action stop; }

_xz_zk_srvr_mode() {
    local ip=$1 port=$2 out
    out=$(timeout 2 bash -c 'exec 3<>"/dev/tcp/$1/$2"; printf srvr >&3; cat <&3' xz-zk-srvr "$ip" "$port" 2>/dev/null) || return 1
    awk -F': ' '/^Mode:/ {print $2; exit}' <<<"$out"
}

start_zookeeper_process() {
    local tmp_root="${SPDK_X_DIR}/xz_run_new/tmp"
    local logs output port=${zk_port:-2181} remote_script template_text
    local ensemble_lines="" i nid ip host myid
    local -a zk_ips=() pids=() hosts=() args=()
    verify_zookeeper_absent || return 1
    template_text=$(<"$ZK_CFG") || return 1
    for i in "${!zk_node_list[@]}"; do
        nid=${zk_node_list[$i]}
        ip="${base_ip}$((nid + 1))"
        case "$ip" in
            ""|0.0.0.0|SET_BY_INIT)
                echo "error: ZooKeeper clientPortAddress must be a profile experiment-net IP" >&2
                return 1 ;;
            "${base_ip}"*) ;;
            *)
                echo "error: ZooKeeper clientPortAddress ${ip} is not under ${base_ip}" >&2
                return 1 ;;
        esac
        zk_ips+=("$ip")
        if [ "${#zk_node_list[@]}" -gt 1 ]; then
            ensemble_lines+="server.$((i + 1))=${ip}:2888:3888"$'\n'
        fi
    done

    logs=$tmp_root
    output=$tmp_root/zk.log
    remote_script=$(cat <<'ZK_REMOTE'
set -euo pipefail
repo=$1 zk_home=$2 template_text=$3 zk_data=$4 bind=$5 port=$6 logs=$7 output=$8 myid=$9 ensemble=${10} fault_ctl=${11:-}
test -x "$zk_home/bin/zkServer.sh"
test "$zk_data" = "$repo/xz_run_new/tmp/zookeeper_data"
test ! -L "$zk_data"
test -x "$zk_home/bin/zkCli.sh"
mkdir -p -- "$logs" "$zk_home/conf"
awk -v data="$zk_data" -v addr="$bind" -v ensemble="$ensemble" '
    /^[[:space:]]*(dataDir|clientPortAddress|quorumListenOnAllIPs|server\.[0-9]+)[[:space:]]*=/ { next }
    { print }
    END {
        print "dataDir=" data
        print "clientPortAddress=" addr
        print "quorumListenOnAllIPs=false"
        if (ensemble != "") printf "%s", ensemble
    }
' <<<"$template_text" >"$zk_home/conf/zoo.cfg"
grep -Fxq "clientPortAddress=$bind" "$zk_home/conf/zoo.cfg"
grep -Fxq "quorumListenOnAllIPs=false" "$zk_home/conf/zoo.cfg"
rm -rf -- "$zk_data"
mkdir -p -- "$zk_data"
if [ "$myid" -gt 0 ]; then
    printf '%s\n' "$myid" >"$zk_data/myid"
fi
export ZOO_LOG_DIR="$logs"
server=("$zk_home/bin/zkServer.sh")
hook="$repo/correctness_check/zk_hook/zk_wal_hook.jar"
if [[ -n $fault_ctl && -f $hook ]]; then
    export ELSM_ZK_FAULT_CONTROL_FILE=$fault_ctl ELSM_ZK_HOOK_JAR=$hook
    launch=$(sed '/^[[:space:]]*\. .*zkEnv\.sh$/a CLASSPATH="$ELSM_ZK_HOOK_JAR:$CLASSPATH"' "${server[0]}")
    [[ $launch == *'$ELSM_ZK_HOOK_JAR:$CLASSPATH'* ]] || exit 1
    server=(bash -c "$launch" "${server[0]}")
fi
"${server[@]}" start >>"$output" 2>&1
ZK_REMOTE
    )

    for i in "${!zk_node_list[@]}"; do
        host=${zk_host_list[$i]}
        ip=${zk_ips[$i]}
        myid=0
        if [ "${#zk_node_list[@]}" -gt 1 ]; then
            myid=$((i + 1))
        fi
        args=("$SPDK_X_DIR" "$ZK_HOME" "$template_text" "$ZK_DATA_DIR" "$ip"
            "$port" "$logs" "$output" "$myid" "$ensemble_lines" "${ELSM_ZK_FAULT_CONTROL_FILE:-}")
        local remote_argv
        printf -v remote_argv ' %q' bash -c "$remote_script" xz-zk "${args[@]}"
        ssh "$host" "$remote_argv" &
        pids+=($!)
        hosts+=("$host")
    done
    local start_failed=0
    for i in "${!pids[@]}"; do
        if ! wait "${pids[$i]}"; then
            echo "error: failed to start ZooKeeper on ${hosts[$i]}; run first-time setup if it is missing" >&2
            start_failed=1
        fi
    done
    [ "$start_failed" -eq 0 ] || return 1

    local deadline=$((SECONDS + 20)) ready=0 leaders followers mode
    while (( SECONDS < deadline )); do
        leaders=0
        followers=0
        if [ "${#zk_node_list[@]}" -eq 1 ]; then
            mode=$(_xz_zk_srvr_mode "${zk_ips[0]}" "$port" || true)
            if [ "$mode" = standalone ]; then
                ready=1
                break
            fi
        else
            for ip in "${zk_ips[@]}"; do
                mode=$(_xz_zk_srvr_mode "$ip" "$port" || true)
                case "$mode" in
                    leader) leaders=$((leaders + 1)) ;;
                    follower) followers=$((followers + 1)) ;;
                esac
            done
            if [ "$leaders" -eq 1 ] && [ "$((leaders + followers))" -eq "${#zk_node_list[@]}" ]; then
                ready=1
                break
            fi
        fi
        sleep 0.2
    done
    if [ "$ready" -ne 1 ]; then
        echo "error: ZooKeeper ensemble (${zk_server}) not ready within 20s (leaders=${leaders}, followers=${followers})" >&2
        return 1
    fi

    local listen_script
    listen_script=$_xz_private_listener$'\n'$(cat <<'ZK_LISTEN'
set -euo pipefail
bind=$1 port=$2 multi=$3
private_listener "$bind" "$port"
if [ "$multi" -eq 1 ]; then
    private_listener "$bind" 3888
    rc=0
    private_listener "$bind" 2888 || rc=$?
    [ "$rc" -lt 2 ]
fi
ZK_LISTEN
    )
    pids=()
    hosts=()
    local is_multi=0
    if [ "${#zk_node_list[@]}" -gt 1 ]; then is_multi=1; fi
    for i in "${!zk_node_list[@]}"; do
        host=${zk_host_list[$i]}
        ip=${zk_ips[$i]}
        local listen_argv
        printf -v listen_argv ' %q' bash -c "$listen_script" xz-zk-listen "$ip" "$port" "$is_multi"
        ssh "$host" "$listen_argv" &
        pids+=($!)
        hosts+=("$host")
    done
    local listen_failed=0
    for i in "${!pids[@]}"; do
        if ! wait "${pids[$i]}"; then
            echo "error: ZooKeeper private-listener verification failed on ${hosts[$i]}" >&2
            listen_failed=1
        fi
    done
    [ "$listen_failed" -eq 0 ] || return 1

    verify_zookeeper_running
}
