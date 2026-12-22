# Copyright 2023 Chengye YU <yuchengye2013 AT outlook.com>.
# SPDX-License-Identifier: Apache-2.0

cmake_minimum_required(VERSION 3.12)
project(ycsb-cpp LANGUAGES C CXX)
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON CACHE BOOL
  "Generate compile_commands.json" FORCE)
set(CompilerFlags CMAKE_CXX_FLAGS CMAKE_CXX_FLAGS_DEBUG CMAKE_CXX_FLAGS_RELEASE
  CMAKE_C_FLAGS CMAKE_C_FLAGS_DEBUG CMAKE_C_FLAGS_RELEASE)

option(ENABLE_ASAN "Enable AddressSanitizer" OFF)
option(YCSB_KV_LOG "Build YCSB with append-only KV log and verifier" OFF)

if(ENABLE_ASAN)
  set(CMAKE_C_FLAGS
    "${CMAKE_C_FLAGS} -fsanitize=address -fno-omit-frame-pointer")
  set(CMAKE_CXX_FLAGS
    "${CMAKE_CXX_FLAGS} -fsanitize=address -fno-omit-frame-pointer")
  set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=address")
  set(CMAKE_SHARED_LINKER_FLAGS
    "${CMAKE_SHARED_LINKER_FLAGS} -fsanitize=address")
endif()

if(MSVC)
  foreach(CompilerFlag ${CompilerFlags})
    string(REPLACE "/MD" "/MT" ${CompilerFlag} "${${CompilerFlag}}")
  endforeach()
endif()

file(GLOB_RECURSE YCSB_CORE_SRC "core/*.cc")

set(YCSB_CLIENT_INCLUDES
  ${PROJECT_SOURCE_DIR}
  ${PROJECT_SOURCE_DIR}/../leveldb_new/leveldb/include
  ${PROJECT_SOURCE_DIR}/../leveldb_new/leveldb
  ${PROJECT_SOURCE_DIR}/../thread_safe_print/include
  ${PROJECT_SOURCE_DIR}/HdrHistogram_c/include)

list(APPEND CMAKE_PREFIX_PATH "${PROJECT_SOURCE_DIR}/../build/grpc_install/install")
find_package(Threads REQUIRED)
find_package(Protobuf REQUIRED CONFIG)
find_package(gRPC CONFIG REQUIRED)
find_package(ZLIB REQUIRED)

add_subdirectory(HdrHistogram_c)
set(YCSB_CLIENT_LIBRARIES
  hdr_histogram_static
  tcmalloc
  ${PROJECT_SOURCE_DIR}/../build/leveldb_new/build/libelsm_client.a
  protobuf::libprotobuf
  gRPC::grpc++
  Threads::Threads
  ${PROJECT_SOURCE_DIR}/../thread_safe_print/build/libthread_safe_print.so
  ZLIB::ZLIB)

add_library(ycsb_core OBJECT ${YCSB_CORE_SRC})
target_include_directories(ycsb_core PUBLIC ${YCSB_CLIENT_INCLUDES})
target_compile_definitions(ycsb_core PUBLIC HDRMEASUREMENT)
target_link_libraries(ycsb_core PUBLIC ${YCSB_CLIENT_LIBRARIES})

add_executable(ycsb leveldb/leveldb_db.cc)
target_link_libraries(ycsb PRIVATE ycsb_core)

enable_testing()
add_executable(ycsb_outcome_test EXCLUDE_FROM_ALL tests/outcome_unknown.cc)
target_link_libraries(ycsb_outcome_test PRIVATE ycsb_core)
foreach(phase load run)
  add_test(NAME outcome_unknown_${phase} COMMAND bash -c
    [=[output=$("$1" "-$2" -db ambiguous -p recordcount=10 -p operationcount=10 -p requestdistribution=uniform -p readproportion=0 -p updateproportion=0 -p insertproportion=1 2>&1)
       rc=$?
       echo "$output"
       [[ $rc == 4 && $output == *"YCSB_ABORT_OUTCOME_UNKNOWN phase=$2 worker=0"* ]]]=]
    ycsb-test $<TARGET_FILE:ycsb_outcome_test> ${phase})
  set_tests_properties(outcome_unknown_${phase} PROPERTIES LABELS "project;unit" TIMEOUT 10)
endforeach()

add_executable(ycsb_trace_test EXCLUDE_FROM_ALL tests/mixgraph_trace_test.cc)
target_link_libraries(ycsb_trace_test PRIVATE ycsb_core)
add_test(NAME mixgraph_trace_reader COMMAND bash -c
  [=[set -euo pipefail
     bin="$1"
     tmp=$(mktemp -d)
     trap 'rm -rf "$tmp"' EXIT
     printf 'p 000000000000000100000000000000000000000000000000 33\np 000000000000000300000000000000000000000000000000 1024\n' >"$tmp/put_0"
     printf 'p 000000000000000200000000000000000000000000000000 10\np 000000000000000400000000000000000000000000000000 77\n' >"$tmp/put_1"
     printf 'g 000000000000000100000000000000000000000000000000\ng 000000000000000300000000000000000000000000000000\n' >"$tmp/get_0"
     printf 'g 000000000000000200000000000000000000000000000000\ng 000000000000000400000000000000000000000000000000\n' >"$tmp/get_1"

     load_out=$("$bin" -load -db recording -p threadcount=2 -p recordcount=4 -p operationcount=4 -p trace=on -p "trace_files=$tmp/put" -p skip_sleep_after_load=true 2>&1)
     grep -Fxq 'TRACE_REC p 000000000000000100000000000000000000000000000000 33' <<<"$load_out"
     grep -Fxq 'TRACE_REC p 000000000000000200000000000000000000000000000000 10' <<<"$load_out"
     grep -Fxq 'TRACE_REC p 000000000000000300000000000000000000000000000000 1024' <<<"$load_out"
     grep -Fxq 'TRACE_REC p 000000000000000400000000000000000000000000000000 77' <<<"$load_out"
     grep -Fxq 'Load operations(ops): 4' <<<"$load_out"

     run_out=$("$bin" -run -db recording -p threadcount=2 -p recordcount=4 -p operationcount=4 -p trace=on -p "trace_files=$tmp/put,$tmp/get" -p readproportion=0 -p updateproportion=1 2>&1)
     grep -Fxq 'TRACE_REC p 000000000000000100000000000000000000000000000000 33' <<<"$run_out"
     grep -Fxq 'TRACE_REC p 000000000000000400000000000000000000000000000000 77' <<<"$run_out"
     grep -Fxq 'TRACE_REC g 000000000000000100000000000000000000000000000000' <<<"$run_out"
     grep -Fxq 'TRACE_REC g 000000000000000400000000000000000000000000000000' <<<"$run_out"
     grep -Fq 'change_hotspot 0' <<<"$run_out"
     grep -Fxq 'Run operations(ops): 8' <<<"$run_out"
     grep -Fxq 'Run failed_operations(ops): 0' <<<"$run_out"
     ! grep -Fq 'reshard_segment' <<<"$run_out"

     printf 'bad_key bad_val\n' >"$tmp/bad_0"
     if "$bin" -run -db recording -p threadcount=1 -p recordcount=1 -p operationcount=1 -p trace=on -p "trace_files=$tmp/bad" >/dev/null 2>&1; then
       echo "expected malformed trace line to fail" >&2
       exit 1
     fi]=]
  ycsb-trace-test $<TARGET_FILE:ycsb_trace_test>)
set_tests_properties(mixgraph_trace_reader PROPERTIES LABELS "project;unit" TIMEOUT 15)

if(YCSB_KV_LOG)
  add_executable(ycsb_kvlog ${YCSB_CORE_SRC} leveldb/leveldb_db.cc kvlog/kv_log.cc)
  target_include_directories(ycsb_kvlog PRIVATE ${YCSB_CLIENT_INCLUDES})
  target_compile_definitions(ycsb_kvlog PRIVATE HDRMEASUREMENT YCSB_KV_LOG=1)
  target_link_libraries(ycsb_kvlog PRIVATE ${YCSB_CLIENT_LIBRARIES})

  add_executable(kv_log_verify kvlog/kv_log_verify.cc kvlog/kv_log.cc)
  target_include_directories(kv_log_verify PRIVATE
    ../leveldb_new/leveldb ../leveldb_new/leveldb/include)
  target_link_libraries(kv_log_verify PRIVATE
    ${PROJECT_SOURCE_DIR}/../build/leveldb_new/build/libelsm_client.a
    gRPC::grpc++ protobuf::libprotobuf Threads::Threads)

  add_executable(kv_log_test kvlog/kv_log_test.cc kvlog/kv_log.cc)
  target_link_libraries(kv_log_test PRIVATE Threads::Threads)
  add_test(NAME kv_log_test COMMAND kv_log_test)
  set_tests_properties(kv_log_test PROPERTIES LABELS "project;unit" TIMEOUT 30)
endif()
