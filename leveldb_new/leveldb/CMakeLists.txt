# Copyright 2017 The LevelDB Authors. All rights reserved. Use of this source
# code is governed by a BSD-style license that can be found in the LICENSE file.
# See the AUTHORS file for names of contributors.

get_filename_component(CURRENT_LIST_DIR "${CMAKE_CURRENT_LIST_FILE}" DIRECTORY)
set(SPDK_DIR ${CURRENT_LIST_DIR}/../..)
message("SPDK_DIR: ${SPDK_DIR}")
set(LIB_BLOOM_DIR ${CURRENT_LIST_DIR}/../../libbloom)

cmake_minimum_required(VERSION 3.9)

# Keep the version below in sync with the one in db.h
project(
  leveldb
  VERSION 1.23.0
  LANGUAGES C CXX)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON CACHE BOOL
  "Generate compile_commands.json" FORCE)

# C standard can be overridden when this is used as a sub-project.
if(NOT CMAKE_C_STANDARD)
  # This project can use C11, but will gracefully decay down to C89.
  set(CMAKE_C_STANDARD 11)
  set(CMAKE_C_STANDARD_REQUIRED OFF)
  set(CMAKE_C_EXTENSIONS OFF)
endif(NOT CMAKE_C_STANDARD)

# C++ standard can be overridden when this is used as a sub-project.
if(NOT CMAKE_CXX_STANDARD)
  # This project requires C++11.
  set(CMAKE_CXX_STANDARD 20)
  set(CMAKE_CXX_STANDARD_REQUIRED ON)
  set(CMAKE_CXX_EXTENSIONS OFF)
endif(NOT CMAKE_CXX_STANDARD)

if(WIN32)
  set(LEVELDB_PLATFORM_NAME LEVELDB_PLATFORM_WINDOWS)

  # TODO(cmumford): Make UNICODE configurable for Windows.
  add_definitions(-D_UNICODE -DUNICODE)
else(WIN32)
  set(LEVELDB_PLATFORM_NAME LEVELDB_PLATFORM_POSIX)
endif(WIN32)

option(LEVELDB_BUILD_TESTS "Build LevelDB's unit tests" ON)
option(LEVELDB_BUILD_BENCHMARKS "Build LevelDB's benchmarks" ON)
option(LEVELDB_INSTALL "Install LevelDB's header and library" ON)

include(CheckIncludeFile)
check_include_file("unistd.h" HAVE_UNISTD_H)

include(CheckLibraryExists)
check_library_exists(crc32c crc32c_value "" HAVE_CRC32C)

# check_library_exists(snappy snappy_compress "" HAVE_SNAPPY)
check_library_exists(zstd zstd_compress "" HAVE_ZSTD)
check_library_exists(tcmalloc malloc "" HAVE_TCMALLOC)

include(CheckCXXSymbolExists)

# Using check_cxx_symbol_exists() instead of check_c_symbol_exists() because
# we're including the header from C++, and feature detection should use the same
# compiler language that the project will use later. Principles aside, some
# versions of do not expose fdatasync() in <unistd.h> in standard C mode
# (-std=c11), but do expose the function in standard C++ mode (-std=c++11).
check_cxx_symbol_exists(fdatasync "unistd.h" HAVE_FDATASYNC)
check_cxx_symbol_exists(F_FULLFSYNC "fcntl.h" HAVE_FULLFSYNC)
check_cxx_symbol_exists(O_CLOEXEC "fcntl.h" HAVE_O_CLOEXEC)

option(ENABLE_ASAN "Enable AddressSanitizer" OFF)

if(ENABLE_ASAN)
  set(CMAKE_C_FLAGS
    "${CMAKE_C_FLAGS} -fsanitize=address -fno-omit-frame-pointer")
  set(CMAKE_CXX_FLAGS
    "${CMAKE_CXX_FLAGS} -fsanitize=address -fno-omit-frame-pointer")
  set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=address")
  set(CMAKE_SHARED_LINKER_FLAGS
    "${CMAKE_SHARED_LINKER_FLAGS} -fsanitize=address")
endif()

if(CMAKE_CXX_COMPILER_ID STREQUAL "MSVC")
  # Disable C++ exceptions.
  string(REGEX REPLACE "/EH[a-z]+" "" CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS}")
  set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} /EHs-c-")
  add_definitions(-D_HAS_EXCEPTIONS=0)

  # Disable RTTI.
  string(REGEX REPLACE "/GR" "" CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS}")
  set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} /GR-")
else(CMAKE_CXX_COMPILER_ID STREQUAL "MSVC")
  # Enable strict prototype warnings for C code in clang and gcc.
  if(NOT CMAKE_C_FLAGS MATCHES "-Wstrict-prototypes")
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -Wstrict-prototypes")
  endif(NOT CMAKE_C_FLAGS MATCHES "-Wstrict-prototypes")

  # Disable C++ exceptions.
  string(REGEX REPLACE "-fexceptions" "" CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS}")
  set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fno-exceptions")

  # Disable RTTI.
  string(REGEX REPLACE "-frtti" "" CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS}")

  # set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fno-rtti")
endif(CMAKE_CXX_COMPILER_ID STREQUAL "MSVC")

set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -fexceptions -mavx -mavx2")

# Test whether -Wthread-safety is available. See
# https://clang.llvm.org/docs/ThreadSafetyAnalysis.html
include(CheckCXXCompilerFlag)
check_cxx_compiler_flag(-Wthread-safety HAVE_CLANG_THREAD_SAFETY)

# Used by googletest.
check_cxx_compiler_flag(-Wno-missing-field-initializers
  LEVELDB_HAVE_NO_MISSING_FIELD_INITIALIZERS)

include(CheckCXXSourceCompiles)

# Test whether C++17 __has_include is available.
check_cxx_source_compiles(
  "
#if defined(__has_include) &&  __has_include(<string>)
#include <string>
#endif
int main() { std::string str; return 0; }
"
  HAVE_CXX17_HAS_INCLUDE)

set(LEVELDB_PUBLIC_INCLUDE_DIR "include/leveldb")
set(LEVELDB_PORT_CONFIG_DIR "include/port")

# set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -march=native") set(CMAKE_C_FLAGS
# "${CMAKE_C_FLAGS} -march=native")
configure_file("port/port_config.h.in"
  "${PROJECT_BINARY_DIR}/${LEVELDB_PORT_CONFIG_DIR}/port_config.h")

include_directories("${PROJECT_BINARY_DIR}/include" "." ${LIB_BLOOM_DIR})

include_directories(
  ${SPDK_DIR}/build/include ${SPDK_DIR}/dpdk/build/include
  ${SPDK_DIR}/thread_safe_print/include ${SPDK_DIR}/my_signal/include
  ${SPDK_DIR}/thread_pool
  ${SPDK_DIR}/module/bdev/nvme ${SPDK_DIR}/lib/nvme ${SPDK_DIR}/include)

link_directories(
  ${SPDK_DIR}/build/lib ${SPDK_DIR}/dpdk/build/lib
  ${SPDK_DIR}/thread_safe_print/build ${SPDK_DIR}/my_signal/build
  ${SPDK_DIR}/thread_pool/build
  ${LIB_BLOOM_DIR}/build)

if(BUILD_SHARED_LIBS)
  # Only export LEVELDB_EXPORT symbols from the shared library.
  add_compile_options(-fvisibility=hidden)
endif(BUILD_SHARED_LIBS)

# Must be included before CMAKE_INSTALL_INCLUDEDIR is used.
include(GNUInstallDirs)

add_library(leveldb "")

file(GLOB PROTOBUF_OUT "${SPDK_DIR}/grpclib/proto_out/*.cc")
include_directories(leveldb PRIVATE ${SPDK_DIR}/grpclib/proto_out)
include_directories(leveldb PRIVATE ${SPDK_DIR}/grpclib)

target_sources(
  leveldb
  PRIVATE "${PROJECT_BINARY_DIR}/${LEVELDB_PORT_CONFIG_DIR}/port_config.h"
  "db/builder.cc"
  "db/builder.h"
  "db/c.cc"
  "db/db_impl.cc"
  "db/db_impl_authority.cc"
  "db/db_impl_compaction.cc"
  "db/db_impl_failover.cc"
  "db/db_impl_flush.cc"
  "db/db_impl_internal.h"
  "db/db_impl_read.cc"
  "db/db_impl_routing.cc"
  "db/db_impl_version.cc"
  "db/db_impl_write.cc"
  "db/replica_slot_owner.cc"
  "db/db_impl.h"
  "db/db_iter.cc"
  "db/db_iter.h"
  "db/dbformat.cc"
  "db/dbformat.h"
  "db/dumpfile.cc"
  "db/filename.cc"
  "db/filename.h"
  "db/log_format.h"
  "db/log_reader.cc"
  "db/log_reader.h"
  "db/log_writer.cc"
  "db/log_writer.h"
  "db/memtable.cc"
  "db/memtable.h"
  "db/repair.cc"
  "db/skiplist.h"
  "db/snapshot.h"
  "db/table_cache.cc"
  "db/table_cache.h"
  "db/compaction_reservation.cc"
  "db/compaction_reservation.h"
  "db/compaction_ledger.cc"
  "db/compaction_ledger.h"
  "db/planner_shard.cc"
  "db/planner_shard.h"
  "db/compaction_plan_digest.h"
  "db/file_number_lease.cc"
  "db/file_number_lease.h"
  "db/compaction_authority.cc"
  "db/compaction_authority.h"
  "db/membership.cc"
  "db/membership.h"
  "db/credit_policy.h"
  "db/compaction_io_gate.cc"
  "db/compaction_io_gate.h"
  "db/l0_bloom.cc"
  "db/l0_bloom.h"
  "db/version_edit.cc"
  "db/version_edit.h"
  "db/version_edit_outbox.cc"
  "db/version_edit_outbox.h"
  "db/version_edit_stream.cc"
  "db/version_edit_stream.h"
  "db/version_set.cc"
  "db/version_block_gc.cc"
  "db/version_block_gc.h"
  "db/version_set.h"
  "db/write_batch_internal.h"
  "db/write_batch.cc"
  "port/port_stdcxx.h"
  "port/port.h"
  "port/thread_annotations.h"
  "table/block_builder.cc"
  "table/block_builder.h"
  "table/block.cc"
  "table/block.h"
  "table/filter_block.cc"
  "table/filter_block.h"
  "table/format.cc"
  "table/format.h"
  "table/iterator_wrapper.h"
  "table/iterator.cc"
  "table/merger.cc"
  "table/merger.h"
  "table/table_builder.cc"
  "table/table_builder_async.cc"
  "table/table.cc"
  "table/two_level_iterator.cc"
  "table/two_level_iterator.h"
  "util/arena.cc"
  "util/arena.h"
  "util/bloom.cc"
  "util/cache.cc"
  "util/coding.cc"
  "util/coding.h"
  "util/comparator.cc"
  "util/crc32c.cc"
  "util/crc32c.h"
  "util/env.cc"
  "util/filter_policy.cc"
  "util/hash.cc"
  "util/hash.h"
  "util/logging.cc"
  "util/logging.h"
  "util/mutexlock.h"
  "util/no_destructor.h"
  "util/options.cc"
  "util/random.h"
  "util/status.cc"

  # Only CMake 3.3+ supports PUBLIC sources in targets exported by
  # "install".
  $<$<VERSION_GREATER:CMAKE_VERSION,3.2>:PUBLIC>
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/c.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/cache.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/comparator.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/db.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/dumpfile.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/env.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/export.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/filter_policy.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/iterator.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/options.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/client_types.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/slice.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/status.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/table_builder.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/table_builder_async.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/table.h"
  "${LEVELDB_PUBLIC_INCLUDE_DIR}/write_batch.h"

  "distributed_env_util/distributed_env_server.cc"
  "distributed_env_util/block_alloc_store.cc"
  "distributed_env_util/distributed_env_client.cc"
  "distributed_env_util/nvme_fail_io.c"
  "distributed_env_util/nvmf_pool_manager.cc"
  "distributed_env_util/zookeeper_client.cc"
  "distributed_env_util/storage_node_manager.cc"
  "distributed_env_util/blobfs_proxy_reconcile.cc"
  "distributed_env_util/blobfs_layout.cc"
  "distributed_env_util/blobfs_proxy_routing.cc"
  "distributed_env_util/blobfs_subvolume.cc"
  "distributed_env_util/distributed_env_app.cc"
  "distributed_env_util/send_request_to_core.cc"
  "distributed_env_util/blobfs_distributed_file.cc"
  "distributed_env_util/large_binary_file_manager.cc"
  "distributed_env_util/const_value.cc"
  "distributed_env_util/xz_wait_simple_rpc.cc"
  "distributed_env_util/xz_rpc.cc"
  "distributed_env_util/xz_rpc_while_thread.cc"
  "distributed_env_util/xz_rpc_workers.cc"
  "distributed_env_util/xz_sock_wrapper.cc"
  "distributed_env_util/xz_ib_wrap.cc"
  ${PROTOBUF_OUT})

if(WIN32)
  target_sources(leveldb PRIVATE "util/env_windows.cc" "util/windows_logger.h")
else(WIN32)
  target_sources(leveldb PRIVATE "util/env_posix.cc" "util/posix_logger.h"
    "distributed_env_impl/env_distributed.cc")
endif(WIN32)

target_sources(leveldb PRIVATE "mytest/xz_config.cc")  # runtime -p / env cluster config

# MemEnv is not part of the interface and could be pulled to a separate library.
target_sources(leveldb PRIVATE "helpers/memenv/memenv.cc"
  "helpers/memenv/memenv.h")

target_include_directories(
  leveldb PUBLIC $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)

set_target_properties(leveldb PROPERTIES VERSION ${PROJECT_VERSION}
  SOVERSION ${PROJECT_VERSION_MAJOR})

target_compile_definitions(
  leveldb
  PRIVATE # Used by include/export.h when building shared libraries.
  LEVELDB_COMPILE_LIBRARY

  # Used by port/port.h.
  ${LEVELDB_PLATFORM_NAME}=1)

if(NOT HAVE_CXX17_HAS_INCLUDE)
  target_compile_definitions(leveldb PRIVATE LEVELDB_HAS_PORT_CONFIG_H=1)
endif(NOT HAVE_CXX17_HAS_INCLUDE)

if(BUILD_SHARED_LIBS)
  target_compile_definitions(leveldb PUBLIC # Used by include/export.h.
    LEVELDB_SHARED_LIBRARY)
endif(BUILD_SHARED_LIBS)

if(HAVE_CLANG_THREAD_SAFETY)
  target_compile_options(leveldb PUBLIC -Werror -Wthread-safety)
endif(HAVE_CLANG_THREAD_SAFETY)

target_compile_options(leveldb PRIVATE -fPIE)

if(HAVE_CRC32C)
  target_link_libraries(leveldb crc32c)
endif(HAVE_CRC32C)

if(HAVE_SNAPPY)
  target_link_libraries(leveldb snappy)
endif(HAVE_SNAPPY)

if(HAVE_ZSTD)
  target_link_libraries(leveldb zstd)
endif(HAVE_ZSTD)

if(HAVE_TCMALLOC)
  message("tcmalloc")
  target_link_libraries(leveldb tcmalloc)
endif(HAVE_TCMALLOC)

# Needed by port_stdcxx.h
find_package(Threads REQUIRED)

list(APPEND CMAKE_PREFIX_PATH "${SPDK_DIR}/build/grpc_install/install")
find_package(Protobuf REQUIRED CONFIG)
find_package(gRPC CONFIG REQUIRED)

set(_PROTOBUF_LIBPROTOBUF protobuf::libprotobuf)
set(_REFLECTION gRPC::grpc++_reflection)
set(_GRPC_GRPCPP gRPC::grpc++)

target_link_libraries(leveldb ${_PROTOBUF_LIBPROTOBUF} ${_REFLECTION}
  ${_GRPC_GRPCPP})
target_link_libraries(leveldb Threads::Threads)

add_executable(leveldbutil "db/leveldbutil.cc")

set(DPDK_LIB_DIR "${SPDK_DIR}/dpdk/build/lib")
file(GLOB DPDK_LIB_FILES "${DPDK_LIB_DIR}/*.so")

add_definitions(-DTHREADED)

set(ZOOKEEPER_PREFIX "${SPDK_DIR}/zk_install")
if(NOT EXISTS "${ZOOKEEPER_PREFIX}/include/zookeeper/zookeeper.h")
  message(FATAL_ERROR
    "ZooKeeper C client not found at ${ZOOKEEPER_PREFIX}. "
    "Run: fish ${SPDK_DIR}/zookeeper_install.fish")
endif()
find_path(ZOOKEEPER_INCLUDE_DIR zookeeper/zookeeper.h
  HINTS "${ZOOKEEPER_PREFIX}/include"
  NO_DEFAULT_PATH)
find_library(ZOOKEEPER_MT_LIB zookeeper_mt
  HINTS "${ZOOKEEPER_PREFIX}/lib"
  NO_DEFAULT_PATH)
if(NOT ZOOKEEPER_INCLUDE_DIR OR NOT ZOOKEEPER_MT_LIB)
  message(FATAL_ERROR
    "ZooKeeper C client not found at ${ZOOKEEPER_PREFIX}. "
    "Run: fish ${SPDK_DIR}/zookeeper_install.fish")
endif()
target_include_directories(leveldb PUBLIC ${ZOOKEEPER_INCLUDE_DIR})
list(APPEND CMAKE_BUILD_RPATH "${ZOOKEEPER_PREFIX}/lib")
list(APPEND CMAKE_INSTALL_RPATH "${ZOOKEEPER_PREFIX}/lib")

find_package(PkgConfig REQUIRED)
pkg_check_modules(IBVERBS REQUIRED libibverbs)

target_link_libraries(
  leveldb
  spdk
  spdk_env_dpdk
  ${DPDK_LIB_FILES}
  uuid
  ${ZOOKEEPER_MT_LIB}
  libthread_safe_print.so
  libmy_signal.so
  boost_system
  libthread_pool.so
  ${IBVERBS_LIBRARIES}
  ${LIB_BLOOM_DIR}/build/libbloom.so)

target_link_libraries(leveldbutil leveldb)

# metadata_daemon is the blobfs file-create/delete process. Never add_test.
add_executable(metadata_daemon
  "${PROJECT_BINARY_DIR}/${LEVELDB_PORT_CONFIG_DIR}/port_config.h"
  "mytest/env_proxy.cc")
target_link_libraries(metadata_daemon PRIVATE leveldb)
target_compile_definitions(metadata_daemon PRIVATE ${LEVELDB_PLATFORM_NAME}=1)

if(NOT HAVE_CXX17_HAS_INCLUDE)
  target_compile_definitions(metadata_daemon PRIVATE LEVELDB_HAS_PORT_CONFIG_H=1)
endif(NOT HAVE_CXX17_HAS_INCLUDE)

add_executable(cluster_ctl
  "${PROJECT_BINARY_DIR}/${LEVELDB_PORT_CONFIG_DIR}/port_config.h"
  "mytest/cluster_ctl.cc")
target_link_libraries(cluster_ctl PRIVATE leveldb)
target_compile_definitions(cluster_ctl PRIVATE ${LEVELDB_PLATFORM_NAME}=1)

if(NOT HAVE_CXX17_HAS_INCLUDE)
  target_compile_definitions(cluster_ctl PRIVATE LEVELDB_HAS_PORT_CONFIG_H=1)
endif(NOT HAVE_CXX17_HAS_INCLUDE)

add_executable(elsm_inspect
  "${PROJECT_BINARY_DIR}/${LEVELDB_PORT_CONFIG_DIR}/port_config.h"
  "mytest/elsm_inspect.cc")
target_link_libraries(elsm_inspect PRIVATE leveldb)
target_compile_definitions(elsm_inspect PRIVATE ${LEVELDB_PLATFORM_NAME}=1)

if(NOT HAVE_CXX17_HAS_INCLUDE)
  target_compile_definitions(elsm_inspect PRIVATE LEVELDB_HAS_PORT_CONFIG_H=1)
endif(NOT HAVE_CXX17_HAS_INCLUDE)

add_library(elsm_client STATIC client/elsm_client.cc util/status.cc util/coding.cc ${PROTOBUF_OUT})
target_include_directories(elsm_client PUBLIC "${PROJECT_SOURCE_DIR}/include" "${PROJECT_SOURCE_DIR}")
target_compile_definitions(elsm_client PRIVATE ${LEVELDB_PLATFORM_NAME}=1)
target_link_libraries(elsm_client PUBLIC gRPC::grpc++ protobuf::libprotobuf Threads::Threads)

add_executable(eLSM_daemon mytest/elsm_compute.cc)
target_compile_definitions(eLSM_daemon PRIVATE ${LEVELDB_PLATFORM_NAME}=1)
target_link_libraries(eLSM_daemon PRIVATE leveldb)

if(LEVELDB_BUILD_TESTS)
  enable_testing()

  add_test(NAME metadata_verify_test
    COMMAND bash "${CMAKE_CURRENT_SOURCE_DIR}/mytest/metadata_verify_test.sh" $<TARGET_FILE:elsm_inspect>)
  set_tests_properties(metadata_verify_test PROPERTIES LABELS "project;unit" TIMEOUT 30)

  # Prevent overriding the parent project's compiler/linker settings on Windows.
  set(gtest_force_shared_crt
    ON
    CACHE BOOL "" FORCE)
  set(install_gtest OFF)
  set(install_gmock OFF)
  set(build_gmock ON)

  # This project is tested using GoogleTest.
  add_subdirectory("third_party/googletest")

  # GoogleTest triggers a missing field initializers warning.
  if(LEVELDB_HAVE_NO_MISSING_FIELD_INITIALIZERS)
    set_property(
      TARGET gtest
      APPEND
      PROPERTY COMPILE_OPTIONS -Wno-missing-field-initializers)
    set_property(
      TARGET gmock
      APPEND
      PROPERTY COMPILE_OPTIONS -Wno-missing-field-initializers)
  endif(LEVELDB_HAVE_NO_MISSING_FIELD_INITIALIZERS)

  add_executable(leveldb_tests "")
  target_sources(
    leveldb_tests
    PRIVATE # "db/fault_injection_test.cc" "issues/issue178_test.cc"

    # "issues/issue200_test.cc" "issues/issue320_test.cc"
    "${PROJECT_BINARY_DIR}/${LEVELDB_PORT_CONFIG_DIR}/port_config.h"

    # "util/env_test.cc"
    "util/status_test.cc"
    "util/no_destructor_test.cc"
    "util/testutil.cc"
    "util/testutil.h")

  if(NOT BUILD_SHARED_LIBS)
    target_sources(
      leveldb_tests
      PRIVATE "db/autocompact_test.cc"
      "db/corruption_test.cc"
      "db/db_test.cc"
      "db/dbformat_test.cc"
      "db/filename_test.cc"
      "db/log_test.cc"
      "db/recovery_test.cc"
      "db/skiplist_test.cc"
      "db/version_edit_test.cc"
      "db/version_set_test.cc"
      "db/write_batch_test.cc"
      "helpers/memenv/memenv_test.cc"
      "table/filter_block_test.cc"
      "table/table_test.cc"
      "util/arena_test.cc"
      "util/bloom_test.cc"
      "util/cache_test.cc"
      "util/coding_test.cc"
      "util/crc32c_test.cc"
      "util/hash_test.cc"
      "util/logging_test.cc")
  endif(NOT BUILD_SHARED_LIBS)

  target_link_libraries(leveldb_tests leveldb gmock gtest gtest_main)
  target_compile_definitions(leveldb_tests PRIVATE ${LEVELDB_PLATFORM_NAME}=1)

  if(NOT HAVE_CXX17_HAS_INCLUDE)
    target_compile_definitions(leveldb_tests
      PRIVATE LEVELDB_HAS_PORT_CONFIG_H=1)
  endif(NOT HAVE_CXX17_HAS_INCLUDE)

  # The distributed fork no longer implements the standalone DB lifecycle and
  # manual-compaction contracts assumed by several upstream DB suites.  Keep
  # the complete binary available for explicit maintenance work, but make the
  # default CTest entry a positive list of compatible core unit suites.
  string(CONCAT LEVELDB_CORE_TEST_FILTER
    "Status.*:NoDestructorTest.*:FormatTest.*:FileNameTest.*:LogTest.*:"
    "SkipTest.*:VersionEditTest.*:FindFileTest.*:AddBoundaryInputsTest.*:"
    "VersionGetLatestTest.*:VersionSetL0SeedTest.*:MergingIteratorTest.*:"
    "VersionSetGcTest.ReclaimsRetiredSuperVersionWhileIdle:"
    "WriteBatchTest.*:MemEnvTest.Basics:MemEnvTest.ReadWrite:"
    "MemEnvTest.Locks:MemEnvTest.Misc:MemEnvTest.LargeWrite:"
    "MemEnvTest.OverwriteOpenFile:FilterBlockTest.*:MemTableTest.*:"
    "ArenaTest.*:BloomTest.*:CacheTest.*:Coding.*:CRC.*:HASH.*:Logging.*")
  add_test(
    NAME leveldb_core_tests
    COMMAND leveldb_tests "--gtest_filter=${LEVELDB_CORE_TEST_FILTER}")
  set_tests_properties(leveldb_core_tests PROPERTIES
    LABELS "project;unit"
    TIMEOUT 60)

  function(add_leveldb_unit_test test_file)
    get_filename_component(test_target_name "${test_file}" NAME_WE)

    add_executable("${test_target_name}" "")
    target_sources(
      "${test_target_name}"
      PRIVATE "${PROJECT_BINARY_DIR}/${LEVELDB_PORT_CONFIG_DIR}/port_config.h"
      "util/testutil.cc" "util/testutil.h" "${test_file}")

    target_link_libraries("${test_target_name}" leveldb gmock gtest)

    target_compile_definitions("${test_target_name}"
      PRIVATE ${LEVELDB_PLATFORM_NAME}=1)
    target_compile_options("${test_target_name}" PRIVATE -frtti)

    if(NOT HAVE_CXX17_HAS_INCLUDE)
      target_compile_definitions("${test_target_name}"
        PRIVATE LEVELDB_HAS_PORT_CONFIG_H=1)
    endif(NOT HAVE_CXX17_HAS_INCLUDE)

    add_test(NAME "${test_target_name}" COMMAND "${test_target_name}")
    set_tests_properties("${test_target_name}" PROPERTIES
      LABELS "project;unit"
      TIMEOUT 60)
  endfunction(add_leveldb_unit_test)

  if(NOT BUILD_SHARED_LIBS)
    # TODO(costan): This test also uses "util/env_{posix|windows}_test_helper.h"
    if(WIN32)
      add_leveldb_unit_test("util/env_windows_test.cc")
    else(WIN32)
      add_leveldb_unit_test("util/env_posix_test.cc")
    endif(WIN32)
    add_leveldb_unit_test("db/l0_bloom_test.cc")
    add_leveldb_unit_test("db/tombstone_gc_test.cc")
    add_leveldb_unit_test("db/compaction_schedule_test.cc")
    add_leveldb_unit_test("db/compaction_reservation_test.cc")
    add_leveldb_unit_test("db/compaction_ledger_test.cc")
    add_leveldb_unit_test("db/planner_shard_test.cc")
    add_leveldb_unit_test("db/file_number_lease_test.cc")
    add_leveldb_unit_test("db/compaction_authority_test.cc")
    add_leveldb_unit_test("db/membership_test.cc")
    add_leveldb_unit_test("db/credit_policy_test.cc")
    add_leveldb_unit_test("db/flush_status_gate_test.cc")
    add_leveldb_unit_test("db/compaction_io_gate_test.cc")
    add_leveldb_unit_test("db/write_rpc_status_test.cc")
    add_leveldb_unit_test("db/dispatched_writer_queue_test.cc")
    add_leveldb_unit_test("db/xz_grpc_retry_test.cc")
    add_leveldb_unit_test("db/xz_grpc_deferred_test.cc")
    set_tests_properties(xz_grpc_deferred_test PROPERTIES LABELS "project;unit;loopback")
    add_leveldb_unit_test("db/deferred_version_install_test.cc")
    add_leveldb_unit_test("db/resharding_drain_test.cc")
    add_leveldb_unit_test("db/shard_epoch_test.cc")
    add_leveldb_unit_test("db/reshard_window_test.cc")
    add_leveldb_unit_test("db/reshard_plan_test.cc")
    add_leveldb_unit_test("db/cluster_join_test.cc")
    add_leveldb_unit_test("db/rpc_object_registry_test.cc")
    add_leveldb_unit_test("db/session_lease_test.cc")
    add_executable(elsm_client_test client/elsm_client_test.cc)
    target_link_libraries(elsm_client_test PRIVATE elsm_client gtest_main)
    add_test(NAME elsm_client_test COMMAND elsm_client_test)
    set_tests_properties(elsm_client_test PROPERTIES LABELS "project;unit" TIMEOUT 60)
    add_leveldb_unit_test("db/version_edit_outbox_test.cc")
    add_leveldb_unit_test("db/version_edit_stream_test.cc")
    add_leveldb_unit_test("db/version_block_gc_test.cc")
    add_leveldb_unit_test("db/zookeeper_session_test.cc")
    add_leveldb_unit_test("db/mem_replica_gc_test.cc")
    add_leveldb_unit_test("db/replica_publish_state_test.cc")
    add_leveldb_unit_test("db/replica_ha_recovery_test.cc")
    target_link_options(replica_ha_recovery_test PRIVATE -Wl,--wrap=spdk_dma_free)
    add_leveldb_unit_test("distributed_env_util/block_allocator_client_test.cc")
    add_leveldb_unit_test("distributed_env_util/block_alloc_ha_test.cc")
    add_leveldb_unit_test("distributed_env_util/blobfs_distributed_file_test.cc")
    add_leveldb_unit_test("distributed_env_util/blobfs_proxy_reconcile_test.cc")
    add_leveldb_unit_test("distributed_env_util/blobfs_layout_test.cc")
    add_leveldb_unit_test("distributed_env_util/blobfs_proxy_routing_test.cc")
    add_leveldb_unit_test("distributed_env_util/storage_node_manager_test.cc")
    add_leveldb_unit_test("distributed_env_util/xz_rpc_error_handling_test.cc")
    set_tests_properties(xz_rpc_error_handling_test PROPERTIES TIMEOUT 5)
    add_leveldb_unit_test("distributed_env_util/xz_rpc_lifecycle_test.cc")
    set_tests_properties(xz_rpc_lifecycle_test PROPERTIES TIMEOUT 5)
  endif(NOT BUILD_SHARED_LIBS)

  add_leveldb_unit_test("mytest/xz_config_test.cc")
endif(LEVELDB_BUILD_TESTS)

if(LEVELDB_BUILD_BENCHMARKS)
  # This project uses Google benchmark for benchmarking.
  set(BENCHMARK_ENABLE_TESTING
    OFF
    CACHE BOOL "" FORCE)
  set(BENCHMARK_ENABLE_EXCEPTIONS
    OFF
    CACHE BOOL "" FORCE)
  add_subdirectory("third_party/benchmark")

  function(leveldb_benchmark bench_file)
    get_filename_component(bench_target_name "${bench_file}" NAME_WE)

    add_executable("${bench_target_name}" "")
    target_sources(
      "${bench_target_name}"
      PRIVATE "${PROJECT_BINARY_DIR}/${LEVELDB_PORT_CONFIG_DIR}/port_config.h"
      "util/histogram.cc" "util/histogram.h" "util/testutil.cc"
      "util/testutil.h" "${bench_file}")
    target_link_libraries("${bench_target_name}" leveldb gmock gtest benchmark)
    target_compile_definitions("${bench_target_name}"
      PRIVATE ${LEVELDB_PLATFORM_NAME}=1)

    if(NOT HAVE_CXX17_HAS_INCLUDE)
      target_compile_definitions("${bench_target_name}"
        PRIVATE LEVELDB_HAS_PORT_CONFIG_H=1)
    endif(NOT HAVE_CXX17_HAS_INCLUDE)
  endfunction(leveldb_benchmark)

  if(NOT BUILD_SHARED_LIBS)
    leveldb_benchmark("benchmarks/db_bench.cc")
  endif(NOT BUILD_SHARED_LIBS)

  check_library_exists(sqlite3 sqlite3_open "" HAVE_SQLITE3)

  if(HAVE_SQLITE3)
    leveldb_benchmark("benchmarks/db_bench_sqlite3.cc")
    target_link_libraries(db_bench_sqlite3 sqlite3)
  endif(HAVE_SQLITE3)

  # check_library_exists is insufficient here because the library names have
  # different manglings when compiled with clang or gcc, at least when installed
  # with Homebrew on Mac.
  set(OLD_CMAKE_REQURED_LIBRARIES ${CMAKE_REQUIRED_LIBRARIES})
  list(APPEND CMAKE_REQUIRED_LIBRARIES kyotocabinet)
  check_cxx_source_compiles(
    "
#include <kcpolydb.h>

int main() {
  kyotocabinet::TreeDB* db = new kyotocabinet::TreeDB();
  delete db;
  return 0;
}
  "
    HAVE_KYOTOCABINET)
  set(CMAKE_REQUIRED_LIBRARIES ${OLD_CMAKE_REQURED_LIBRARIES})

  if(HAVE_KYOTOCABINET)
    leveldb_benchmark("benchmarks/db_bench_tree_db.cc")
    target_link_libraries(db_bench_tree_db kyotocabinet)
  endif(HAVE_KYOTOCABINET)
endif(LEVELDB_BUILD_BENCHMARKS)

if(LEVELDB_INSTALL)
  install(
    TARGETS leveldb
    EXPORT leveldbTargets
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR})
  install(
    FILES "${LEVELDB_PUBLIC_INCLUDE_DIR}/c.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/cache.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/comparator.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/db.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/dumpfile.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/env.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/export.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/filter_policy.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/iterator.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/options.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/client_types.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/slice.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/status.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/table_builder.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/table.h"
    "${LEVELDB_PUBLIC_INCLUDE_DIR}/write_batch.h"
    DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}/leveldb")

  include(CMakePackageConfigHelpers)
  configure_package_config_file(
    "cmake/${PROJECT_NAME}Config.cmake.in"
    "${PROJECT_BINARY_DIR}/cmake/${PROJECT_NAME}Config.cmake"
    INSTALL_DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/${PROJECT_NAME}")
  write_basic_package_version_file(
    "${PROJECT_BINARY_DIR}/cmake/${PROJECT_NAME}ConfigVersion.cmake"
    COMPATIBILITY SameMajorVersion)
  install(
    EXPORT leveldbTargets
    NAMESPACE leveldb::
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/${PROJECT_NAME}")
  install(FILES "${PROJECT_BINARY_DIR}/cmake/${PROJECT_NAME}Config.cmake"
    "${PROJECT_BINARY_DIR}/cmake/${PROJECT_NAME}ConfigVersion.cmake"
    DESTINATION "${CMAKE_INSTALL_LIBDIR}/cmake/${PROJECT_NAME}")
endif(LEVELDB_INSTALL)

option(ELSM_FAULT_INJECTION "Enable test-only crash fault injection hooks" OFF)
if(ELSM_FAULT_INJECTION)
  get_filename_component(spdk_root "${SPDK_DIR}" ABSOLUTE)
  set(blob_src "${spdk_root}/lib/blob")
  set(fault_blob "${CMAKE_CURRENT_BINARY_DIR}/lib/libspdk_blob")
  add_custom_target(fault_spdk_blob
    COMMAND ${CMAKE_COMMAND} -E make_directory blob
    COMMAND ${CMAKE_COMMAND} -E env CFLAGS=-DELSM_BLOBFS_FAULT_INJECTION
            make -C blob -f "${blob_src}/Makefile" "CC=ccache gcc" "CXX=ccache g++"
            "SPDK_ROOT_DIR=${spdk_root}" "SPDK_MAP_FILE=${blob_src}/spdk_blob.map"
            "--eval=vpath %.c ${blob_src}" "LIB=${fault_blob}.a"
            "${fault_blob}.so.10.0"
    BYPRODUCTS "${fault_blob}.so.10.0" "${fault_blob}.a"
    VERBATIM)
  add_dependencies(metadata_daemon fault_spdk_blob)
  target_link_options(metadata_daemon PRIVATE
    -Wl,--export-dynamic-symbol=elsm_blobfs_changelog_fault_hook
    -Wl,--export-dynamic-symbol=elsm_blobfs_swap_operation)
  # Consumers must see the same StorageNodeFsMetaManager layout.
  target_compile_definitions(leveldb PUBLIC ELSM_FAULT_INJECTION=1)
  target_sources(leveldb PRIVATE util/fault_injection.cc)
  add_executable(fault_injection_test util/fault_injection_test.cc)
  target_link_libraries(fault_injection_test PRIVATE leveldb)
  add_test(NAME fault_injection_test COMMAND fault_injection_test)
  set_tests_properties(fault_injection_test PROPERTIES LABELS "project;unit" TIMEOUT 30)
endif()
