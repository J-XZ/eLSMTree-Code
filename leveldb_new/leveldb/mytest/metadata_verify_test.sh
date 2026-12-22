#!/usr/bin/env bash
set -euo pipefail
dir=$(mktemp -d)
trap 'rm -rf -- "$dir"' EXIT
cd "$dir"
row=$'/a/b0/p1/base.sst\tdisk\tbase.sst\t1048576\t42\t2048'
target=/a/b0/p1/t.sst
printf '%s\n' "$row" >base
printf '%s\n' "$row" "$target"$'\tdisk\tt.sst\t1048576\t0\t4096' >added
printf '%s\n' "${row%2048}6144" >changed
printf '%s\n' 'blobfs_audit_ok /b0/p1' 'blobfs_audit_ok /b1/p1' \
	'blobfs_reconcile partition= 1  quiesced_gc= 1  deferred_preserved= 0  gc_reclaimed= 0  orphan_gc_paused= 0  undecodable= 0' >metadata_daemon.log
inspect=$1
verify() {
	"$inspect" metadata-verify --before "$1" --after "$2" --expect "$3" \
		--only-partitions 1 --copy-cnt 2 --proxy-logs . "${@:4}"
}
reject() {
	if verify "$@"; then exit 1; else [[ $? == 1 ]]; fi
}
verify base base equal
sed 's/\tbase.sst\t/\twrong.sst\t/' base >wrong
reject wrong wrong equal
printf '%s\n' "$row" $'/a/b1/p1/base.sst\tdisk2\tbase.sst\t1048576\t42\t2048' \
	$'/a/c0/diskL1\tdisk\tL1\t1048576\t0\t4096' >pool
verify pool pool equal
sed 's/\tL1\t/\tL2\t/' pool >wrong
reject wrong wrong equal
sed 's/\t4096$/\t2048/' pool >overlap
reject overlap overlap equal
sed 's/\t42\t/\t1048577\t/' base >overused
reject overused overused equal
verify base added added --target "$target"
verify added base removed --target "$target"
reject base changed equal
reject changed added added --target "$target"
reject added base removed --target /a/b0/p1/base.sst
sed -i 's|/b1/p1$|/b1/p10|' metadata_daemon.log
reject base base equal
sed -i 's|/b1/p10$|/b1/p1|' metadata_daemon.log
echo 'blobfs_reconcile partition=1 quiesced_gc=0 orphan_gc_paused=0 undecodable=0' >>metadata_daemon.log
reject base base equal

expect_fail() {
	local expected=$1
	shift
	local out="" rc=0
	out=$("$inspect" "$@" 2>&1) || rc=$?
	[[ $rc -eq 1 && "$out" == *"$expected"* ]] || {
		printf 'unexpected rc=%s output=%s (expected %s)\n' "$rc" "$out" "$expected" >&2
		exit 1
	}
}
expect_fail "unknown topology option" topology --zk 10.10.1.5:2181 --bogus 1
expect_fail "unknown topology option" topology --zk 10.10.1.5:2181,10.10.1.6:2181,10.10.1.7:2181 --bogus 1
expect_fail "expected private IPv4:port" topology --zk "" --bogus 1
expect_fail "expected private IPv4:port" topology --zk 10.10.1.5 --bogus 1
expect_fail "expected private IPv4:port" topology --zk 10.10.1.5:2181, --bogus 1
expect_fail "expected private IPv4:port" topology --zk ,10.10.1.5:2181 --bogus 1
expect_fail "expected private IPv4:port" topology --zk 10.10.1.5:2181,,10.10.1.6:2181 --bogus 1
expect_fail "expected experiment network" topology --zk 10.10.1.5:2181,8.8.8.8:2181 --bogus 1
expect_fail "mismatched ZooKeeper experiment networks" topology --zk 10.10.1.5:2181,10.10.2.6:2181 --bogus 1
expect_fail "invalid port" topology --zk 10.10.1.5:2181,10.10.1.6:70000 --bogus 1
expect_fail "invalid number" file-op --op create --proxy 10.10.1.5:2181,10.10.1.6:2181 --slot 0 --partition 0 --partitions 1 --name a.sst
