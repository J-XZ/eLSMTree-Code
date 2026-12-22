#!/usr/bin/fish

cmake -B $working_dir/thread_safe_print/build -G Ninja -DCMAKE_C_COMPILER_LAUNCHER=ccache -DCMAKE_CXX_COMPILER_LAUNCHER=ccache -DCMAKE_C_COMPILER=/usr/bin/clang-11 -DCMAKE_CXX_COMPILER=/usr/bin/clang++ -DCMAKE_BUILD_TYPE=$build_type $working_dir/thread_safe_print; or exit 1

cmake --build $working_dir/thread_safe_print/build -- -j$num_cores; or exit 1

cd $working_dir
