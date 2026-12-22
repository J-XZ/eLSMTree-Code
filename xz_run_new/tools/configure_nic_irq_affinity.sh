#!/usr/bin/bash

set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"

# shellcheck source=xz_run_new/tools/load_config.sh
source "${script_dir}/load_config.sh"

usage() {
    echo "usage: configure_nic_irq_affinity.sh apply|restore" >&2
}
mode=${1:-}
if [ "$#" -ne 1 ] || { [ "$mode" != apply ] && [ "$mode" != restore ]; }; then
    usage
    exit 2
fi

remote_worker() {
    set -euo pipefail
    local action=$1 interface=$2 core_csv=$3 expected_numa=$4
    local state_file=/tmp/elsmtree_nic_irq_affinity.state
    local service_was_active bdf irq core before requested effective i
    local cores=() irqs=()

    if [ "$action" = restore ]; then
        if [ ! -e "$state_file" ]; then
            sysctl -w net.ipv4.tcp_recovery=1
            sysctl -w net.ipv4.tcp_early_retrans=3
            echo "IRQ affinity: no managed state to restore; tcp_recovery=1 tcp_early_retrans=3"
            return 0
        fi
        if [ -L "$state_file" ] || [ ! -f "$state_file" ]; then
            echo "error: invalid managed IRQ state file: ${state_file}" >&2
            return 1
        fi
        IFS= read -r service_was_active <"$state_file"
        case "$service_was_active" in
            active)
                systemctl start irqbalance
                systemctl is-active --quiet irqbalance
                ;;
            inactive)
                systemctl stop irqbalance
                ! systemctl is-active --quiet irqbalance
                ;;
            *)
                echo "error: invalid irqbalance state: ${service_was_active}" >&2
                return 1
                ;;
        esac
        sysctl -w net.ipv4.tcp_recovery=1
        sysctl -w net.ipv4.tcp_early_retrans=3
        rm -f -- "$state_file"
        echo "IRQ affinity restored: irqbalance=${service_was_active} tcp_recovery=1 tcp_early_retrans=3"
        return 0
    fi

    if [ -e "$state_file" ] || [ -L "$state_file" ]; then
        if [ -L "$state_file" ] || [ ! -f "$state_file" ]; then
            echo "error: invalid managed IRQ state file: ${state_file}" >&2
            return 1
        fi
        IFS= read -r service_was_active <"$state_file"
        if [ "$service_was_active" != active ] &&
           [ "$service_was_active" != inactive ]; then
            echo "error: invalid irqbalance state: ${service_was_active}" >&2
            return 1
        fi
    else
        if systemctl is-active --quiet irqbalance; then
            service_was_active=active
        else
            service_was_active=inactive
        fi
        printf '%s\n' "$service_was_active" >"$state_file"
    fi
    systemctl stop irqbalance
    if systemctl is-active --quiet irqbalance; then
        echo "error: irqbalance did not stop" >&2
        return 1
    fi

    if [ ! -e "/sys/class/net/${interface}/device" ]; then
        echo "error: NIC not found or has no PCI device: ${interface}" >&2
        return 1
    fi
    bdf=$(basename -- "$(readlink -f -- "/sys/class/net/${interface}/device")")
    IFS=',' read -r -a cores <<<"$core_csv"
    if [ "${#cores[@]}" -eq 0 ]; then
        echo "error: empty IRQ core list" >&2
        return 1
    fi
    for core in "${cores[@]}"; do
        if ! [[ "$core" =~ ^[0-9]+$ ]] ||
           [ ! -d "/sys/devices/system/cpu/cpu${core}" ] ||
           [ ! -e "/sys/devices/system/cpu/cpu${core}/node${expected_numa}" ]; then
            echo "error: IRQ core ${core} is invalid or outside NUMA ${expected_numa}" >&2
            return 1
        fi
        if [ -r "/sys/devices/system/cpu/cpu${core}/online" ] &&
           [ "$(<"/sys/devices/system/cpu/cpu${core}/online")" != 1 ]; then
            echo "error: IRQ core ${core} is offline" >&2
            return 1
        fi
    done

    local msi_irqs_dir="/sys/class/net/${interface}/device/msi_irqs"
    if [ -d "$msi_irqs_dir" ]; then
        mapfile -t irqs < <(
            for irq in "$msi_irqs_dir"/*; do
                irq=${irq##*/}
                if [[ "$irq" =~ ^[0-9]+$ ]]; then
                    printf '%s\n' "$irq"
                fi
            done | sort -n | awk '
                FILENAME == "/proc/interrupts" { active[$1] = 1; next }
                ($1 ":") in active
            ' /proc/interrupts -
        )
    fi
    if [ "${#irqs[@]}" -eq 0 ]; then
        mapfile -t irqs < <(
            awk -v device="@pci:${bdf}" \
                'index($0, device) { gsub(":", "", $1); print $1 }' \
                /proc/interrupts
        )
    fi
    if [ "${#irqs[@]}" -eq 0 ]; then
        echo "error: no IRQ found for ${interface} PCI ${bdf}" >&2
        return 1
    fi

    for i in "${!irqs[@]}"; do
        irq=${irqs[$i]}
        core=${cores[$((i % ${#cores[@]}))]}
        before=$(<"/proc/irq/${irq}/effective_affinity_list")
        printf '%s\n' "$core" >"/proc/irq/${irq}/smp_affinity_list"
        requested=$(<"/proc/irq/${irq}/smp_affinity_list")
        effective=$(<"/proc/irq/${irq}/effective_affinity_list")
        if [ "$requested" != "$core" ]; then
            echo "error: IRQ ${irq} affinity expected ${core}, kernel kept ${requested}" >&2
            return 1
        fi
        if [ "$effective" = "$core" ]; then
            printf 'irq=%s before=%s after=%s\n' "$irq" "$before" "$effective"
        else
            printf 'irq=%s before=%s after=%s pending_next_interrupt=%s\n' \
                "$irq" "$before" "$effective" "$core"
        fi
    done
    sysctl -w net.ipv4.tcp_recovery=0
    sysctl -w net.ipv4.tcp_early_retrans=0
    printf 'IRQ affinity applied: interface=%s bdf=%s numa=%s cores=%s irq_count=%s irqbalance_before=%s tcp_recovery=0 tcp_early_retrans=0\n' \
        "$interface" "$bdf" "$expected_numa" "$core_csv" "${#irqs[@]}" \
        "$service_was_active"
}

if ! [[ "$nic_ifname" =~ ^[A-Za-z0-9_.:-]+$ ]] ||
   ! [[ "$numa_node" =~ ^[0-9]+$ ]]; then
    echo "error: invalid NIC or NUMA value in hardware profile" >&2
    exit 1
fi

node_irq_cores() {
    local node=$1 id
    if [ "$node" -eq "$main_node_id" ]; then
        printf '%s\n' "$primary_compute_node_irq_core_list"
        return
    fi
    for id in "${secondary_compute_node_list[@]}"; do
        [ "$node" -eq "$id" ] && {
            printf '%s\n' "$secondary_compute_node_irq_core_list"
            return
        }
    done
    for id in "${storage_node_list[@]}"; do
        [ "$node" -eq "$id" ] && {
            printf '%s\n' "$storage_node_irq_core_list"
            return
        }
    done
    if [[ "${YCSB_CLIENT_HOST:-}" =~ ^node([0-9]+)$ ]] && [ "$node" -eq "${BASH_REMATCH[1]}" ]; then
        printf '%s\n' "$standalone_client_irq_core_list"
        return
    fi
    echo "error: node${node} has no IRQ core policy" >&2
    return 1
}

if xz_cpu_lists_overlap "$primary_compute_node_irq_core_list" \
       "${primary_compute_node_core_list},${primary_compute_node_reactor_core_list},${primary_compute_node_app_core_list},${primary_compute_node_ycsb_core_list}"; then
    echo "error: primary IRQ cores overlap a busy SPDK/XzDK reactor" >&2
    exit 1
fi
if xz_cpu_lists_overlap "$secondary_compute_node_irq_core_list" \
       "${secondary_compute_node_core_list},${secondary_compute_node_reactor_core_list},${secondary_compute_node_app_core_list}"; then
    echo "error: secondary IRQ cores overlap a busy SPDK/XzDK reactor" >&2
    exit 1
fi
if xz_cpu_lists_overlap "$storage_node_irq_core_list" \
       "${storage_node_reactor_core_list},${storage_node_xz_rpc_reactor_core_list},${storage_node_app_core_list}"; then
    echo "error: storage IRQ cores overlap a busy SPDK/XzDK reactor" >&2
    exit 1
fi

worker_definition=$(declare -f remote_worker)
nodes=("${cluster_node_list[@]}")
if [[ "${YCSB_CLIENT_HOST:-}" =~ ^node([0-9]+)$ ]]; then
    nodes+=("${BASH_REMATCH[1]}")
    mapfile -t nodes < <(xz_unique_nodes "${nodes[@]}")
fi

pids=()
labels=()
mkdir -p "${SPDK_X_DIR}/xz_run_new/tmp"

run_remote_node() {
    local node=$1 cores=$2 log=$3
    # shellcheck disable=SC2029
    ssh "node${node}" "${worker_definition}; remote_worker '${mode}' '${nic_ifname}' '${cores}' '${numa_node}'" \
        >"$log" 2>&1
}

for node in "${nodes[@]}"; do
    cores=$(node_irq_cores "$node")
    cores=$(xz_expand_cpu_list "$cores" | paste -sd,)
    if ! [[ "$cores" =~ ^[0-9]+(,[0-9]+)*$ ]]; then
        echo "error: invalid IRQ core list for node${node}: ${cores}" >&2
        exit 1
    fi
    log="${SPDK_X_DIR}/xz_run_new/tmp/nic_irq_${mode}_node${node}.log"
    run_remote_node "$node" "$cores" "$log" &
    pids+=("$!")
    labels+=("node${node}:${log}")
done

irq_failed() {
    echo "error: IRQ affinity ${mode} failed on ${labels[$1]}" >&2
    cat "${labels[$1]#*:}" >&2
}
xz_wait_pids irq_failed "${pids[@]}" || exit 1
for label in "${labels[@]}"; do
    echo "${label%%:*}:"
    tail -1 "${label#*:}"
done
