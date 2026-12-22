#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
lib=../../zk_install/lib
tmp=$(mktemp -d "$PWD/.build.XXXXXXXX")
trap 'rm -rf -- "$tmp"' EXIT
asm=(--add-exports java.base/jdk.internal.org.objectweb.asm=ALL-UNNAMED
	--add-exports java.base/jdk.internal.org.objectweb.asm.tree=ALL-UNNAMED)
javac "${asm[@]}" -d "$tmp/tools" PatchLog.java
javac --release 11 -cp "$lib/*" -d "$tmp/classes" ZkWalHook.java
java "${asm[@]}" -cp "$tmp/tools:$lib/zookeeper-3.9.5.jar" PatchLog "$tmp/classes"
jar cf "$tmp/zk_wal_hook.jar" -C "$tmp/classes" .
if [[ ${1:-} == --test ]]; then
	cp="$tmp/zk_wal_hook.jar:$tmp/tools:$lib/*"
	javac --release 11 -cp "$cp" -d "$tmp/tools" ZkWalHookTest.java
	env -u ELSM_ZK_FAULT_CONTROL_FILE WAL_TEST_DIR="$tmp/off" java -cp "$cp" ZkWalHookTest "$tmp/off"
	WAL_TEST_DIR="$tmp/on" ELSM_ZK_FAULT_CONTROL_FILE="$tmp/on/control" java -cp "$cp" ZkWalHookTest "$tmp/on"
fi
mv "$tmp/zk_wal_hook.jar" .
