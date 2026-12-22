#!/usr/bin/bash

if [ "${XZ_SSH_WRAPPER_LOADED:-0}" != 1 ]; then
  _xz_script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
  source "${_xz_script_dir}/load_config.sh"
fi

release_hugepage_pool_sh=$(
    cat <<'EOS'
release_hugepage_pool() {
    local mnt f total
    while IFS= read -r mnt; do
        [ -n "$mnt" ] && [ -d "$mnt" ] || continue
        find "$mnt" -maxdepth 1 -type f \( -name 'spdk*' -o -name 'rtemap_*' \) \
            -delete 2>/dev/null || true
    done < <(awk '$3=="hugetlbfs" { print $2 }' /proc/mounts)
    echo 0 >/proc/sys/vm/nr_hugepages
    for f in /sys/devices/system/node/node*/hugepages/hugepages-*/nr_hugepages; do
        [ -e "$f" ] || continue
        echo 0 >"$f"
    done
    total=$(awk '/^HugePages_Total:/ { print $2 }' /proc/meminfo)
    if [ "$total" != 0 ]; then
        echo "error: hugepages still reserved after release: HugePages_Total=${total}" >&2
        grep -i huge /proc/meminfo >&2
        for f in /sys/devices/system/node/node*/hugepages/hugepages-*/nr_hugepages; do
            echo "$f=$(cat "$f") free=$(cat "${f%nr_hugepages}free_hugepages")" >&2
        done
        awk '$3=="hugetlbfs" { print $2 }' /proc/mounts | while IFS= read -r mnt; do
            echo "hugetlbfs ${mnt}:" >&2
            ls -la "$mnt" >&2 || true
        done
        return 1
    fi
    echo "hugepage pool released: HugePages_Total=0"
}
EOS
)

unset_spdk_commands=$(
    cat <<EOF
cd $(printf '%q' "$SPDK_X_DIR") || exit
scripts/setup.sh reset
${release_hugepage_pool_sh}
release_hugepage_pool || exit 1
EOF
)

prepare_spdk_commands() {
    cat <<EOF
cd $(printf '%q' "$SPDK_X_DIR") || exit
scripts/setup.sh reset
python3 $(printf '%q' "${SPDK_X_DIR}/xz_run_new/tools/prepare_nvme.py") \
  $(xz_node_nvme_bdf "$1") $nvme_nsze $nvme_ncap $nvme_attach_controllers $nvme_lbads || exit 1
sudo ip link set dev $nic_ifname mtu $nic_mtu
${release_hugepage_pool_sh}
release_hugepage_pool || exit 1
HUGEMEM=$hugemem_mb HUGENODE=$numa_node scripts/setup.sh
modprobe ib_uverbs
modprobe rdma_ucm
modprobe rdma_cm
modprobe ib_cm
modprobe ib_core
modprobe mlx5_core 2>/dev/null || true
modprobe mlx5_ib 2>/dev/null || true
modprobe irdma 2>/dev/null || true
rdma link

function update_file {
    target_file=\$1
    data_to_remove=\$2
    new_data=\$3
    target_file_tmp="\${target_file}.tmp"
    sudo grep -v "\$data_to_remove" "\$target_file" | sudo tee "\$target_file_tmp" >/dev/null && sudo mv "\$target_file_tmp" "\$target_file"
    echo "\$new_data" | sudo tee -a "\$target_file" >/dev/null
}

base_dir=$(printf '%q' "$SPDK_X_DIR")
update_file /etc/ld.so.conf "\$base_dir/build/lib" "\$base_dir/build/lib"
update_file /etc/ld.so.conf "\$base_dir/dpdk/build/lib" "\$base_dir/dpdk/build/lib"
update_file /etc/ld.so.conf "\$base_dir/zk_install/lib" "\$base_dir/zk_install/lib"

sudo ldconfig
EOF
}

run_spdk_on_nodes() {
    local action=$1 node script
    local -a spdk_nodes=("${cluster_node_list[@]}" "${standby_compute_node_list[@]}")
    local -a pids=()
    for node in "${spdk_nodes[@]}"; do
        if [ "$action" = release ]; then
            script=$unset_spdk_commands
        else
            script=$(prepare_spdk_commands "$node")
        fi
        echo "--------------- node${node} ${action} spdk env ------------"
        ssh "node${node}" "$script" >"${SPDK_X_DIR}/xz_run_new/tmp/spdk_${action}_node${node}.log" 2>&1 &
        pids+=("$!")
    done
    spdk_failed() {
        local failed_node=${spdk_nodes[$1]}
        echo "error: node${failed_node} ${action} spdk env failed (see xz_run_new/tmp/spdk_${action}_node${failed_node}.log)" >&2
    }
    xz_wait_pids spdk_failed "${pids[@]}" || return 1
    for node in "${spdk_nodes[@]}"; do
        echo -e "\e[32m--------------- node${node} ${action} spdk env ok ---------\e[0m"
    done
}
