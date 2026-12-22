cmake_minimum_required(VERSION 3.10)
set(CMAKE_CXX_STANDARD 20)
if (NOT DEFINED CMAKE_C_COMPILER)
    set(CMAKE_C_COMPILER clang)
endif()

if (NOT DEFINED CMAKE_CXX_COMPILER)
    set(CMAKE_CXX_COMPILER clang++)
endif()

project(thread_safe_print)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON CACHE BOOL
    "Generate compile_commands.json" FORCE)

include_directories(${CMAKE_SOURCE_DIR}/include)

add_library(thread_safe_print SHARED
  thread_safe_print.cc
)
