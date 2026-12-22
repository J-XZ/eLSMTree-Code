#!/usr/bin/bash

grpc_install_path=build/grpc_install
mkdir -p $grpc_install_path
rm -rf $grpc_install_path
mkdir -p $grpc_install_path

pushd $grpc_install_path || exit

# ASAN: pass compiler/linker flags from this parent-repo script, do not
# patch grpc CMakeLists.txt. Example:
#   -DCMAKE_C_FLAGS="-fsanitize=address -fno-omit-frame-pointer" \
#   -DCMAKE_CXX_FLAGS="-fsanitize=address -fno-omit-frame-pointer" \
#   -DCMAKE_EXE_LINKER_FLAGS="-fsanitize=address" \
#   -DCMAKE_SHARED_LINKER_FLAGS="-fsanitize=address" \
cmake -DgRPC_INSTALL=ON \
  -DgRPC_BUILD_TESTS=OFF \
  -DCMAKE_INSTALL_PREFIX=install \
  -DCMAKE_BUILD_TYPE="$build_type" \
  -DCMAKE_C_COMPILER_LAUNCHER=ccache \
  -DCMAKE_CXX_COMPILER_LAUNCHER=ccache \
  -G Ninja \
  ../../grpc

cmake --build .
cmake --build . --target install
# cmake --build . --target clean

popd || exit
