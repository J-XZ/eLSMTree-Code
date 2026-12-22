#!/usr/bin/bash

if [ "${XZ_SSH_WRAPPER_LOADED:-0}" != 1 ]; then
    _xz_script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
    source "${_xz_script_dir}/load_config.sh"
fi

sync_code_and_compile() {
    node_list=("$@")
    local sync_pids=()
    local sync_nodes=()
    for node in "${node_list[@]}"; do

        if [ "$node" -eq "$controller_node_id" ]; then
            continue
        fi
        ssh "node${node}" "mkdir -p $(printf '%q' "$CODE_SET")" || return 1

        rsync -s -e "$XZ_LOCAL_RSYNC_SSH" -avz --delete \
            --exclude='.git/' \
            --exclude='.ccache_files/' \
            --exclude='.cache/' \
            --exclude='build/' \
            --exclude='build-tmp/' \
            --exclude='target/' \
            --exclude='*.o' \
            --exclude='*.d' \
            --exclude='compile_commands.json' \
            --exclude='compile_commands.events.json' \
            --exclude='xz_run_new/tmp/' \
            --exclude='xz_run_new/results/' \
            "$SPDK_X_DIR/" "node${node}:$SPDK_X_DIR/" &
        sync_pids+=($!)
        sync_nodes+=("$node")
    done
    sync_failed() {
        echo "error: sync failed on node${sync_nodes[$1]}" >&2
    }
    xz_wait_pids sync_failed "${sync_pids[@]}" || return 1

    local build_pids=()
    printf -v q_spdk '%q' "$SPDK_X_DIR"
    for node in "${node_list[@]}"; do
        echo "--------------- node${node} sync and build ------------"
        ssh "node${node}" "
	cd ${q_spdk};
	rebuild_code=$rebuild_code build_type=$build_type fish ${q_spdk}/scripts/configure_and_build.fish
" >"${SPDK_X_DIR}/xz_run_new/tmp/sync_and_build_node${node}.log" 2>&1 &
        build_pids+=($!)
        echo -e "\e[32m--------------- node${node} sync and build started ----\e[0m"
    done

    build_failed() {
        echo "error: build failed on node${node_list[$1]} (see xz_run_new/tmp/sync_and_build_node${node_list[$1]}.log)" >&2
    }
    xz_wait_pids build_failed "${build_pids[@]}"
}
