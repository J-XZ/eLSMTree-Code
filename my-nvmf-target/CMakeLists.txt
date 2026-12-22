cmake_minimum_required(VERSION 3.10)
set(CMAKE_CXX_STANDARD 20)
project(my_nvmf_target)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON CACHE BOOL
  "Generate compile_commands.json" FORCE)

get_filename_component(CURRENT_LIST_DIR "${CMAKE_CURRENT_LIST_FILE}" DIRECTORY)
set(SPDK_DIR ${CURRENT_LIST_DIR}/..)
message("SPDK_DIR: ${SPDK_DIR}")

link_directories(
  ${SPDK_DIR}/build/lib
  ${SPDK_DIR}/dpdk/build/lib
  ${SPDK_DIR}/thread_safe_print/build
  ${SPDK_DIR}/build/leveldb_new/build
  ${SPDK_DIR}/thread_pool/build
  ${SPDK_DIR}/my_signal/build
)

include_directories(
  ${SPDK_DIR}/build/include
  ${SPDK_DIR}/dpdk/build/include
  ${SPDK_DIR}/
  ${SPDK_DIR}/include
  ${SPDK_DIR}/thread_safe_print/include
  ${SPDK_DIR}/leveldb_new/leveldb
  ${SPDK_DIR}/thread_pool/
  ${SPDK_DIR}/my_signal/include/
)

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
include_directories(${ZOOKEEPER_INCLUDE_DIR})
list(APPEND CMAKE_BUILD_RPATH "${ZOOKEEPER_PREFIX}/lib")
list(APPEND CMAKE_INSTALL_RPATH "${ZOOKEEPER_PREFIX}/lib")

set(DPDK_LIB_DIR "${SPDK_DIR}/dpdk/build/lib")
file(GLOB DPDK_LIB_FILES "${DPDK_LIB_DIR}/*.so")
message(STATUS "LIB_FILES: ${LIB_FILES}")

add_executable(my_nvmf_target
  my_nvmf_target.cc
)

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

find_package(PkgConfig REQUIRED)
pkg_check_modules(IBVERBS REQUIRED libibverbs)

# Full path so ninja relinks when libleveldb.a changes. A bare "libleveldb.a"
# via link_directories is not a file-level dependency; incremental rebuilds
# then ship a stale storage binary.
set(LEVELDB_STATIC_LIB "${SPDK_DIR}/build/leveldb_new/build/libleveldb.a")
if(NOT EXISTS "${LEVELDB_STATIC_LIB}")
  message(FATAL_ERROR "missing ${LEVELDB_STATIC_LIB}; build leveldb_new first")
endif()
add_library(leveldb_for_nvmf STATIC IMPORTED)
set_target_properties(leveldb_for_nvmf PROPERTIES
  IMPORTED_LOCATION "${LEVELDB_STATIC_LIB}")

target_link_libraries(my_nvmf_target
  leveldb_for_nvmf
  spdk
  spdk_rdma
  spdk_env_dpdk
  ${DPDK_LIB_FILES}
  pthread
  uuid
  libthread_safe_print.so
  thread_pool
  my_signal
  ${ZOOKEEPER_MT_LIB}
  ${IBVERBS_LIBRARIES}
  rdmacm
)
