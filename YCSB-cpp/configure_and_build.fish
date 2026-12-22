#!/usr/bin/fish


if not set -q working_dir
    set script_dir (realpath (dirname (status filename)))
    set working_dir (realpath "$script_dir/..")
end

# The linker only needs the unversioned name to exist; recreating it on every
# build costs a sudo round-trip for nothing.
if not test -e /usr/lib/x86_64-linux-gnu/libtcmalloc.so
    sudo ln -sf /usr/lib/x86_64-linux-gnu/libtcmalloc.so.4 /usr/lib/x86_64-linux-gnu/libtcmalloc.so; or exit 1
end
cmake -G Ninja -DENABLE_ASAN=OFF -B $working_dir/YCSB-cpp/build -DCMAKE_BUILD_TYPE=$build_type -DCMAKE_C_COMPILER_LAUNCHER=ccache -DCMAKE_CXX_COMPILER_LAUNCHER=ccache -DCMAKE_C_COMPILER=/usr/bin/clang -DCMAKE_CXX_COMPILER=/usr/bin/clang++ $working_dir/YCSB-cpp; or exit 1
cmake --build $working_dir/YCSB-cpp/build -- -j$num_cores; or exit 1

cd $working_dir
