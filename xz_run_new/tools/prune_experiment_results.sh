#!/usr/bin/bash

# Keep local experiment archives bounded without touching source files or
# arbitrary user directories. Only timestamped direct children of results/
# are eligible.

set -euo pipefail

usage() {
    cat <<'EOF'
usage: prune_experiment_results.sh [--dry-run|--apply]

Environment:
  ELSMTREE_RESULT_KEEP_COUNT  Number of newest timestamped archives to retain
                              (default: 8).
EOF
}

mode=dry-run
case "${1:---dry-run}" in
    --dry-run) ;;
    --apply) mode=apply ;;
    -h|--help)
        usage
        exit 0
        ;;
    *)
        usage >&2
        exit 2
        ;;
esac
if [ "$#" -gt 1 ]; then
    usage >&2
    exit 2
fi

keep_count="${ELSMTREE_RESULT_KEEP_COUNT:-8}"
if ! [[ "$keep_count" =~ ^[0-9]+$ ]]; then
    echo "error: ELSMTREE_RESULT_KEEP_COUNT must be a non-negative integer" >&2
    exit 2
fi
script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
repo_root="$(cd -- "${script_dir}/../.." && pwd -P)"

results_root="${repo_root}/xz_run_new/results"
if [ ! -e "$results_root" ]; then
    echo "experiment results directory does not exist: ${results_root}"
    exit 0
fi
if [ -L "$results_root" ] || [ ! -d "$results_root" ]; then
    echo "error: results path must be a real directory: ${results_root}" >&2
    exit 1
fi
resolved_results_root="$(realpath -e -- "$results_root")"
if [ "$resolved_results_root" != "$results_root" ]; then
    echo "error: unexpected results path resolution: ${resolved_results_root}" >&2
    exit 1
fi

validate_direct_child() {
    local target="$1"
    local expected_parent="$2"
    local resolved_target

    if [ -L "$target" ] || [ ! -d "$target" ]; then
        echo "error: cleanup target must be a real directory: ${target}" >&2
        return 1
    fi
    resolved_target="$(realpath -e -- "$target")"
    if [ "$(dirname -- "$resolved_target")" != "$expected_parent" ]; then
        echo "error: cleanup target escaped expected parent: ${resolved_target}" >&2
        return 1
    fi
    if find "$resolved_target" -mindepth 1 -type l -print -quit | grep -q .; then
        echo "error: refusing recursive cleanup because a symlink exists under ${resolved_target}" >&2
        return 1
    fi
    printf '%s\n' "$resolved_target"
}

remove_validated_dir() {
    local target="$1"
    local reason="$2"

    if [ "$mode" = dry-run ]; then
        echo "would remove (${reason}): ${target}"
    else
        echo "remove (${reason}): ${target}"
        rm -rf -- "${target:?}"
    fi
}

# Sort newest first by the UTC timestamp in the name, not directory mtime.
archive_records=()
while IFS= read -r -d '' archive; do
    archive_name="$(basename -- "$archive")"
    if [[ "$archive_name" =~ ^[A-Za-z0-9._-]+_(20[0-9]{6}T[0-9]{4}([0-9]{2})?Z)$ ]]; then
        archive_records+=("${BASH_REMATCH[1]}"$'\t'"${archive}")
    else
        echo "skip unmanaged result directory: ${archive}"
    fi
done < <(find "$resolved_results_root" -mindepth 1 -maxdepth 1 -type d -print0)

sorted_archive_records=()
if [ "${#archive_records[@]}" -gt 0 ]; then
    while IFS= read -r -d '' record; do
        sorted_archive_records+=("$record")
    done < <(printf '%s\0' "${archive_records[@]}" | sort -z -t $'\t' -k1,1r)
fi

managed_index=0
for record in "${sorted_archive_records[@]}"; do
    archive="${record#*$'\t'}"
    archive="$(validate_direct_child "$archive" "$resolved_results_root")"
    if [ "$managed_index" -ge "$keep_count" ]; then
        remove_validated_dir "$archive" "older than newest ${keep_count} archives"
    fi
    managed_index=$((managed_index + 1))
done

echo "result pruning complete: mode=${mode}, managed=${managed_index}, keep=${keep_count}"
