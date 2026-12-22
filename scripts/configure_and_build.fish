#!/usr/bin/fish

# Configure and build the complete project. rebuild_code is supplied by
# xz_run_new/tools/config.sh or by the caller's environment.

functions -e make
functions -e ninja

set -x num_cores (nproc)
set -x CC clang
set -x CXX clang++
set script_dir (realpath (dirname (status filename)))
set -x working_dir (realpath "$script_dir/..")
set -x CCACHE_DIR $working_dir/.ccache_files/
cd $working_dir

if not set -q rebuild_code; or test -z "$rebuild_code"
    set -x rebuild_code (grep '^rebuild_code=' $working_dir/xz_run_new/tools/config.sh | tail -n 1 | cut -d= -f2)
end
if test -z "$rebuild_code"
    echo "error: rebuild_code is unset; set it in xz_run_new/tools/config.sh" >&2
    exit 1
end

if not set -q build_type; or test -z "$build_type"
    set -x build_type (grep '^build_type=' $working_dir/xz_run_new/tools/config.sh | tail -n 1 | cut -d= -f2)
end
switch "$build_type"
    case Debug
        set spdk_debug_option --enable-debug
        set expected_spdk_debug y
    case Release
        set spdk_debug_option --disable-debug
        set expected_spdk_debug n
    case '*'
        echo "error: build_type must be Debug or Release" >&2
        exit 1
end

if test "$rebuild_code" -ne 1
    if not test -s $working_dir/mk/config.mk
        echo "error: SPDK is not configured; set rebuild_code=1" >&2
        exit 1
    end
    set configured_spdk_debug (grep '^CONFIG_DEBUG' $working_dir/mk/config.mk | tail -n 1 | cut -d= -f2)
    if test "$configured_spdk_debug" != "$expected_spdk_debug"
        echo "error: build_type=$build_type does not match the existing SPDK build; set rebuild_code=1" >&2
        exit 1
    end
end
if test "$rebuild_code" -eq 2
    if not test -x $working_dir/build/grpc_install/install/bin/protoc
        echo "error: gRPC toolchain missing; set rebuild_code=1" >&2
        exit 1
    end
end

source $working_dir/scripts/build_util.fish

if test $rebuild_code -eq 1
    if test -s mk/config.mk; and test -d build
        sudo make clean -j"$num_cores"; or exit 1
    end
    clean_dir build; or exit 1
    clean_dir my-nvmf-target/build; or exit 1
    clean_dir thread_safe_print/build; or exit 1
    clean_dir thread_pool/build; or exit 1
    clean_dir my_signal/build; or exit 1
    clean_dir YCSB-cpp/build; or exit 1

    ./configure \
        $spdk_debug_option \
        --with-shared \
        --without-dpdk \
        --with-rdma \
        --without-uring \
        --without-idxd \
        --without-xnvme \
        --without-vfio-user \
        --without-crypto \
        --disable-apps \
        --disable-examples \
        --disable-tests \
        --disable-unit-tests; or exit 1
end

echo "make grpc"
if test $rebuild_code -eq 1
    bash ./scripts/grpc_xz_install.sh; or exit 1
end

mkdir -p ./grpclib/proto_out; or exit 1
./build/grpc_install/install/bin/protoc -I ./grpclib/proto_in --grpc_out=./grpclib/proto_out --plugin=protoc-gen-grpc=./build/grpc_install/install/bin/grpc_cpp_plugin ./grpclib/proto_in/xzxz.proto; or exit 1
./build/grpc_install/install/bin/protoc -I ./grpclib/proto_in --cpp_out=./grpclib/proto_out ./grpclib/proto_in/xzxz.proto; or exit 1

echo "make spdk"
ulimit -n 65536
if test $rebuild_code -eq 1
    bear -- make all CC="ccache gcc" CXX="ccache g++" -j"$num_cores"; or exit 1
    bear --append -- make -C test/blobfs/mkfs \
        CC="ccache gcc" CXX="ccache g++" -j"$num_cores"; or exit 1
end

echo "make libbloom"
cd $working_dir/libbloom/
make -j$num_cores; or exit 1

if not test -x $working_dir/zk_install/bin/zkServer.sh; or \
        not test -f $working_dir/zk_install/include/zookeeper/zookeeper.h; or \
        not test -e $working_dir/zk_install/lib/libzookeeper_mt.so
    echo "make zookeeper"
    fish $working_dir/zookeeper_install.fish; or exit 1
end

echo "make thread_safe_print"
cd $working_dir
thread_safe_print/configure_and_build.fish; or exit 1

echo "make thread_pool"
cd $working_dir
thread_pool/configure_and_build.fish; or exit 1

echo "make my_signal"
cd $working_dir
my_signal/configure_and_build.fish; or exit 1

echo "make leveldb_new, eLSM_daemon, metadata_daemon and client tools"
cd $working_dir
leveldb_new/configure_and_build.fish; or exit 1

echo "make YCSB-cpp"
cd $working_dir
YCSB-cpp/configure_and_build.fish; or exit 1

echo "make my-nvmf-target"
cd $working_dir
my-nvmf-target/configure_and_build.fish; or exit 1

echo "All builds completed."
