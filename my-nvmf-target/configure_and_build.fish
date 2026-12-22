#!/usr/bin/fish

cmake -B $working_dir/my-nvmf-target/build -G Ninja -DENABLE_ASAN=OFF -DCMAKE_C_COMPILER_LAUNCHER=ccache -DCMAKE_CXX_COMPILER_LAUNCHER=ccache -DCMAKE_C_COMPILER=/usr/bin/clang-11 -DCMAKE_CXX_COMPILER=/usr/bin/clang++ -DCMAKE_BUILD_TYPE=$build_type $working_dir/my-nvmf-target; or exit 1
cmake --build $working_dir/my-nvmf-target/build -- -j$num_cores; or exit 1
cd $working_dir
