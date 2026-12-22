#!/usr/bin/bash


set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"

# shellcheck source=xz_run_new/tools/load_config.sh
source "${script_dir}/load_config.sh"

usage() {
    echo "usage: configure_cpu_performance.sh apply|restore" >&2
}
mode=${1:-}
if [ "$#" -ne 1 ] || { [ "$mode" != apply ] && [ "$mode" != restore ]; }; then
    usage
    exit 2
fi

remote_worker() {
    set -euo pipefail
    local action=$1
    local state_file=/tmp/elsmtree_cpu_performance.state
    local temporary_state="${state_file}.new.$$"
    local boost_kind="" boost_path="" boost_enable=""
    local policy governor path saved_boost
    local policy_paths=()

    if [ -f /sys/devices/system/cpu/cpufreq/boost ] &&
       [ -w /sys/devices/system/cpu/cpufreq/boost ]; then
        boost_kind=boost
        boost_path=/sys/devices/system/cpu/cpufreq/boost
        boost_enable=1
    elif [ -f /sys/devices/system/cpu/intel_pstate/no_turbo ] &&
         [ -w /sys/devices/system/cpu/intel_pstate/no_turbo ]; then
        boost_kind=no_turbo
        boost_path=/sys/devices/system/cpu/intel_pstate/no_turbo
        boost_enable=0
    fi

    mapfile -t policy_paths < <(
        find /sys/devices/system/cpu/cpufreq -mindepth 2 -maxdepth 2 \
            -name scaling_governor -type f -print | sort -V
    )
    if [ "${#policy_paths[@]}" -eq 0 ] && [ -z "$boost_path" ] &&
       [ ! -e /sys/devices/system/cpu/cpu0/cpufreq ]; then
        echo "CPU performance: no cpufreq driver (firmware-managed frequency/boost); nothing to ${action}"
        return 0
    fi
    if [ "${#policy_paths[@]}" -eq 0 ]; then
        echo "error: no cpufreq policy governor found" >&2
        return 1
    fi
    if [ -z "$boost_path" ]; then
        echo "error: CPU boost control is unavailable or not writable" >&2
        return 1
    fi

    validate_state_file() {
        local seen=0 state_kind state_boost extra state_policy state_governor state_path
        read -r state_kind state_boost extra <"$state_file"
        if [ "$state_kind" != "$boost_kind" ] ||
           { [ "$state_boost" != 0 ] && [ "$state_boost" != 1 ]; } ||
           [ -n "${extra:-}" ]; then
            echo "error: invalid saved CPU boost state" >&2
            return 1
        fi
        while read -r state_policy state_governor extra; do
            if [ -n "${extra:-}" ] ||
               ! [[ "$state_policy" =~ ^policy[0-9]+$ ]] ||
               ! [[ "$state_governor" =~ ^[A-Za-z0-9_-]+$ ]]; then
                echo "error: invalid CPU governor state entry" >&2
                return 1
            fi
            state_path="/sys/devices/system/cpu/cpufreq/${state_policy}/scaling_governor"
            if [ ! -f "$state_path" ] ||
               ! grep -qw -- "$state_governor" \
                   "/sys/devices/system/cpu/cpufreq/${state_policy}/scaling_available_governors"; then
                echo "error: saved governor is unavailable: ${state_policy} ${state_governor}" >&2
                return 1
            fi
            seen=$((seen + 1))
        done < <(tail -n +2 -- "$state_file")
        [ "$seen" -eq "${#policy_paths[@]}" ] || {
            echo "error: CPU governor state policy count changed" >&2
            return 1
        }
    }

    if [ "$action" = restore ]; then
        if [ ! -e "$state_file" ]; then
            echo "CPU governor: no managed state to restore"
            return 0
        fi
        if [ -L "$state_file" ] || [ ! -f "$state_file" ]; then
            echo "error: invalid managed CPU governor state: ${state_file}" >&2
            return 1
        fi
        validate_state_file
        read -r _ saved_boost <"$state_file"
        while read -r policy governor; do
            path="/sys/devices/system/cpu/cpufreq/${policy}/scaling_governor"
            printf '%s\n' "$governor" >"$path"
            [ "$(<"$path")" = "$governor" ] || {
                echo "error: failed to restore ${policy} governor ${governor}" >&2
                return 1
            }
        done < <(tail -n +2 -- "$state_file")
        printf '%s\n' "$saved_boost" >"$boost_path"
        [ "$(<"$boost_path")" = "$saved_boost" ] || {
            echo "error: failed to restore CPU ${boost_kind}=${saved_boost}" >&2
            return 1
        }
        rm -f -- "$state_file"
        echo "CPU performance restored: ${boost_kind}=${saved_boost} policies=${#policy_paths[@]}"
        return 0
    fi

    if [ -e "$state_file" ] || [ -L "$state_file" ]; then
        if [ -L "$state_file" ] || [ ! -f "$state_file" ]; then
            echo "error: invalid managed CPU governor state: ${state_file}" >&2
            return 1
        fi
        validate_state_file
    else
        umask 077
        trap 'rm -f -- "$temporary_state"' RETURN
        : >"$temporary_state"
        saved_boost=$(<"$boost_path")
        if [ "$saved_boost" != 0 ] && [ "$saved_boost" != 1 ]; then
            echo "error: invalid current CPU boost state: ${saved_boost}" >&2
            return 1
        fi
        printf '%s %s\n' "$boost_kind" "$saved_boost" >>"$temporary_state"
        for path in "${policy_paths[@]}"; do
            policy=$(basename -- "$(dirname -- "$path")")
            governor=$(<"$path")
            if ! [[ "$governor" =~ ^[A-Za-z0-9_-]+$ ]]; then
                echo "error: invalid current governor for ${policy}: ${governor}" >&2
                return 1
            fi
            printf '%s %s\n' "$policy" "$governor" >>"$temporary_state"
        done
        mv -- "$temporary_state" "$state_file"
        trap - RETURN
    fi

    printf '%s\n' "$boost_enable" >"$boost_path"
    [ "$(<"$boost_path")" = "$boost_enable" ] || {
        echo "error: failed to enable CPU boost" >&2
        return 1
    }
    for path in "${policy_paths[@]}"; do
        policy=$(basename -- "$(dirname -- "$path")")
        if ! grep -qw -- performance \
            "/sys/devices/system/cpu/cpufreq/${policy}/scaling_available_governors"; then
            echo "error: performance governor unavailable for ${policy}" >&2
            return 1
        fi
        printf '%s\n' performance >"$path"
        [ "$(<"$path")" = performance ] || {
            echo "error: failed to set ${policy} governor to performance" >&2
            return 1
        }
    done
    echo "CPU performance applied: ${boost_kind}=${boost_enable} governor=performance policies=${#policy_paths[@]}"
}

worker_definition=$(declare -f remote_worker)
nodes=("${cluster_node_list[@]}")
if [[ "${YCSB_CLIENT_HOST:-}" =~ ^node([0-9]+)$ ]]; then
    nodes+=("${BASH_REMATCH[1]}")
    mapfile -t nodes < <(xz_unique_nodes "${nodes[@]}")
fi

mkdir -p "${SPDK_X_DIR}/xz_run_new/tmp"
pids=()
labels=()
run_remote_node() {
    local node=$1 log=$2
    # shellcheck disable=SC2029
    ssh "node${node}" "${worker_definition}; remote_worker '${mode}'" \
        >"$log" 2>&1
}

for node in "${nodes[@]}"; do
    log="${SPDK_X_DIR}/xz_run_new/tmp/cpu_governor_${mode}_node${node}.log"
    run_remote_node "$node" "$log" &
    pids+=("$!")
    labels+=("node${node}:${log}")
done

governor_failed() {
    echo "error: CPU governor ${mode} failed on ${labels[$1]}" >&2
    cat "${labels[$1]#*:}" >&2
}
xz_wait_pids governor_failed "${pids[@]}" || exit 1
for label in "${labels[@]}"; do
    echo "${label%%:*}:"
    tail -1 "${label#*:}"
done
