#!/usr/bin/bash

# First-time setup for a cluster of new machines. No arguments.
# Node list comes from cluster.sh via load_config.sh. Run once from any cluster
# controller; daily experiments use ./xz_run_new/run_exp/run_ycsb_experiment.sh.
#
# Internal: ELSMTREE_FIRST_TIME_LOCAL=1 runs only the per-node installer (set by
# this script over ssh). Do not set it yourself.

script_path="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/$(basename "${BASH_SOURCE[0]}")"
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/.." && pwd)"

install_deps_on_this_node() {
    cd "${SPDK_X_DIR}" || exit 1

    sudo apt-get update
    sudo DEBIAN_FRONTEND=noninteractive apt-get install -y \
        git rsync \
        uuid-dev libaio-dev bear libgoogle-perftools-dev \
        build-essential libpcre3-dev clang clang-11 numactl \
        fish ninja-build pkg-config libibverbs-dev librdmacm-dev cmake \
        ccache libboost-tools-dev libboost-all-dev libgsl-dev libcunit1-dev llvm \
        llvm-14-dev libclang-common-14-dev meson maven python3 zlib1g-dev \
        nvme-cli shfmt shellcheck \
        openjdk-11-jdk-headless autoconf automake libtool libcppunit-dev libssl-dev

    if [ ! -f "${SPDK_X_DIR}/GSL/CMakeLists.txt" ]; then
        echo "error: GSL submodule missing under ${SPDK_X_DIR}/GSL" >&2
        echo "error: on the controller run: git submodule update --init" >&2
        exit 1
    fi
    cmake -S "${SPDK_X_DIR}/GSL" -B "${SPDK_X_DIR}/build/gsl" -DGSL_TEST=OFF
    # Default generator here is Make, which builds single-job unless told otherwise.
    cmake --build "${SPDK_X_DIR}/build/gsl" --parallel "$(nproc)"
    sudo cmake --build "${SPDK_X_DIR}/build/gsl" --target install

    sudo -E bash "${SPDK_X_DIR}/scripts/pkgdep.sh" -r

    fish "${SPDK_X_DIR}/zookeeper_install.fish"

    sudo ip link set dev "${nic_ifname}" mtu "${nic_mtu}"
}

if [ "${ELSMTREE_FIRST_TIME_LOCAL:-0}" = 1 ]; then
    # shellcheck source=/dev/null
    source "${repo_root}/xz_run_new/tools/load_config.sh"
    set -e
    install_deps_on_this_node
    exit $?
fi

# shellcheck source=/dev/null
source "${repo_root}/xz_run_new/tools/load_config.sh"
mkdir -p "${SPDK_X_DIR}/xz_run_new/tmp"

mapfile -t all_nodes < <(xz_unique_nodes "${cluster_node_list[@]}" "${standby_compute_node_list[@]}")
echo "all_nodes:" "${all_nodes[@]}"
echo "all_node_cnt: ${#all_nodes[@]}"

echo -e "\e[33m 1 init submodules on controller\e[0m"
cd "${SPDK_X_DIR}" || exit 1
git submodule update --init || exit 1

echo -e "\e[33m 2 bootstrap rsync on all nodes\e[0m"
for node in "${all_nodes[@]}"; do
    echo "--------------- node${node} bootstrap rsync ------------"
    # shellcheck disable=SC2029
    if ! ssh "node${node}" "sudo apt-get update && sudo DEBIAN_FRONTEND=noninteractive apt-get install -y rsync git" \
        >"${SPDK_X_DIR}/xz_run_new/tmp/first_time_bootstrap_node${node}.log" 2>&1; then
        echo "error: bootstrap failed on node${node}; see xz_run_new/tmp/first_time_bootstrap_node${node}.log" >&2
        exit 1
    fi
    echo -e "\e[32m--------------- node${node} bootstrap rsync ok ---------\e[0m"
done

echo -e "\e[33m 3 rsync source to all nodes\e[0m"
rsync_pids=()
rsync_nodes=()
for node in "${all_nodes[@]}"; do
    if [ "$node" -eq "$controller_node_id" ]; then
        continue
    fi
    ssh "node${node}" "mkdir -p $(printf '%q' "$CODE_SET")" || exit 1
    rsync -s -e "$XZ_LOCAL_RSYNC_SSH" -avz --delete \
        --exclude='.git/' --exclude='.ccache_files/' --exclude='.cache/' \
        --exclude='build/' \
        --exclude='build-tmp/' --exclude='target/' \
        --exclude='*.o' --exclude='*.d' \
        --exclude='xz_run_new/tmp/' --exclude='xz_run_new/results/' \
        "${SPDK_X_DIR}/" "node${node}:${SPDK_X_DIR}/" &
    rsync_pids+=($!)
    rsync_nodes+=("$node")
done
rsync_failed() {
    echo "error: rsync failed on node${rsync_nodes[$1]}" >&2
}
xz_wait_pids rsync_failed "${rsync_pids[@]}" || exit 1

echo -e "\e[33m 4 install dependencies on all nodes (including ZooKeeper from source)\e[0m"
pids=()
for node in "${all_nodes[@]}"; do
    echo "--------------- node${node} install deps ------------"
    # shellcheck disable=SC2029
    ssh "node${node}" "ELSMTREE_FIRST_TIME_LOCAL=1 ELSMTREE_CLUSTER_PROFILE=$(printf '%q' "$cluster_profile") bash $(printf '%q' "$script_path")" \
        >"${SPDK_X_DIR}/xz_run_new/tmp/first_time_install_node${node}.log" 2>&1 &
    pids+=($!)
done

install_fail=0
for i in "${!pids[@]}"; do
    if ! wait "${pids[$i]}"; then
        echo "error: install failed on node${all_nodes[$i]}; see xz_run_new/tmp/first_time_install_node${all_nodes[$i]}.log" >&2
        install_fail=1
    else
        echo -e "\e[32m--------------- node${all_nodes[$i]} install deps ok ---------\e[0m"
    fi
done

if [ "$install_fail" -ne 0 ]; then
    exit 1
fi

echo "first-time cluster install finished"
echo "next: ./xz_run_new/run_exp/run_ycsb_experiment.sh"
