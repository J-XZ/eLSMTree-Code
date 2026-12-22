#!/usr/bin/fish

if not set -q working_dir
    set script_dir (realpath (dirname (status filename)))
    set working_dir (realpath "$script_dir/..")
end

cmake -G Ninja -DENABLE_ASAN=OFF -DLEVELDB_BUILD_BENCHMARKS=OFF -DCMAKE_C_COMPILER_LAUNCHER=ccache -DCMAKE_CXX_COMPILER_LAUNCHER=ccache -DCMAKE_C_COMPILER=/usr/bin/clang -DCMAKE_CXX_COMPILER=/usr/bin/clang++ -DCMAKE_BUILD_TYPE=$build_type -B $working_dir/build/leveldb_new/build $working_dir/leveldb_new/leveldb; or exit 1

# leveldb / metadata_daemon pull in libleveldb.a, which is what YCSB-cpp links against,
# so this covers everything the cluster deploys. The default `all` target would
# also compile and link gtest/gmock plus every unit test binary on each build; those
# belong to xz_run_new/tools/run_code_tests.sh, which builds them itself.
cmake --build $working_dir/build/leveldb_new/build --target leveldb elsm_client eLSM_daemon metadata_daemon cluster_ctl elsm_inspect -- -j$num_cores; or exit 1

cd $working_dir
