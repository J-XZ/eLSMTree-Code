#!/usr/bin/fish

# Build Apache ZooKeeper from the zookeeper/ submodule.
# Java server + C client are installed to $repo_root/zk_install (not the apt package,
# and not build/, which configure_and_build.fish deletes when rebuild_code=1).

set repo_root (dirname (realpath (status filename)))
set zk_src $repo_root/zookeeper
set zk_home $repo_root/zk_install

if not test -f $zk_src/zookeeper-assembly/pom.xml
    echo "error: ZooKeeper source not found at $zk_src" >&2
    echo "error: run: git submodule update --init zookeeper" >&2
    exit 1
end

sudo apt-get remove -y zookeeper zookeeperd \
    libzookeeper-mt2 libzookeeper-st2 \
    libzookeeper-mt-dev libzookeeper-st-dev \
    libzookeeper-java python3-zookeeper || true

sudo apt-get update
sudo apt-get install -y \
    openjdk-11-jdk-headless \
    maven \
    autoconf \
    automake \
    libtool \
    pkg-config \
    libcppunit-dev \
    libssl-dev

if not set -q JAVA_HOME; or test -z "$JAVA_HOME"
    for candidate in /usr/lib/jvm/java-11-openjdk-amd64 /usr/lib/jvm/java-11-openjdk /usr/lib/jvm/default-java
        if test -x $candidate/bin/java
            set -x JAVA_HOME $candidate
            break
        end
    end
end
if test -z "$JAVA_HOME"
    echo "error: JAVA_HOME is unset and Java 11 was not found" >&2
    exit 1
end
echo "JAVA_HOME=$JAVA_HOME"
set -x PATH $JAVA_HOME/bin $PATH

set -x MAVEN_OPTS "-Xmx2g -Dmavanagaiata.skip=true"
set num_cores (nproc)

echo "building ZooKeeper Java server from $zk_src"
pushd $zk_src
mvn clean install \
    -pl zookeeper-assembly \
    -am \
    -DskipTests \
    -Dspotless.check.skip=true \
    -Dcheckstyle.skip=true \
    -Dmaven.javadoc.skip=true
or begin
    echo "error: mvn failed" >&2
    popd
    exit 1
end
popd

set tarfile (find $zk_src/zookeeper-assembly/target -maxdepth 1 -name 'apache-zookeeper-*-bin.tar.gz' ! -name '*sources*' | head -n 1)
if test -z "$tarfile"; or not test -f "$tarfile"
    echo "error: apache-zookeeper-*-bin.tar.gz not found under zookeeper-assembly/target" >&2
    exit 1
end

rm -rf $zk_home
set unpack_dir (mktemp -d)
tar -xzf $tarfile -C $unpack_dir
set extracted (find $unpack_dir -maxdepth 1 -type d -name 'apache-zookeeper-*-bin' | head -n 1)
if test -z "$extracted"; or not test -d "$extracted"
    echo "error: failed to unpack $tarfile" >&2
    rm -rf $unpack_dir
    exit 1
end
mv $extracted $zk_home
rm -rf $unpack_dir
# Default server config so zkServer.sh stop/start work before init overwrites dataDir.
if test -f $repo_root/zookeeper.cfg
    cp $repo_root/zookeeper.cfg $zk_home/conf/zoo.cfg
else if test -f $zk_home/conf/zoo_sample.cfg
    cp $zk_home/conf/zoo_sample.cfg $zk_home/conf/zoo.cfg
end

echo "building ZooKeeper C client into $zk_home"
pushd $zk_src/zookeeper-jute
mvn compile
or begin
    echo "error: zookeeper-jute mvn compile failed" >&2
    popd
    exit 1
end
popd

pushd $zk_src/zookeeper-client/zookeeper-client-c
autoreconf -if
./configure --prefix=$zk_home --libdir=$zk_home/lib --includedir=$zk_home/include
or begin
    echo "error: C client ./configure failed" >&2
    popd
    exit 1
end
make -j$num_cores
or begin
    echo "error: C client make failed" >&2
    popd
    exit 1
end
make install
or begin
    echo "error: C client make install failed" >&2
    popd
    exit 1
end

make clean
or begin
    echo "error: C client make clean failed after install" >&2
    popd
    exit 1
end
popd

if test -e $zk_home/lib64/libzookeeper_mt.so; and not test -e $zk_home/lib/libzookeeper_mt.so
    mkdir -p $zk_home/lib
    cp -a $zk_home/lib64/libzookeeper_mt* $zk_home/lib/
end

if not test -x $zk_home/bin/zkServer.sh
    echo "error: $zk_home/bin/zkServer.sh missing after install" >&2
    exit 1
end
if not test -e $zk_home/lib/libzookeeper_mt.so; and not test -e $zk_home/lib/libzookeeper_mt.a
    echo "error: libzookeeper_mt missing under $zk_home/lib" >&2
    ls -l $zk_home/lib >&2
    exit 1
end
if not test -f $zk_home/include/zookeeper/zookeeper.h
    echo "error: $zk_home/include/zookeeper/zookeeper.h missing after install" >&2
    exit 1
end

set ld_conf /etc/ld.so.conf
set zk_lib $zk_home/lib
sudo grep -vF "$zk_lib" $ld_conf | sudo tee $ld_conf.tmp >/dev/null
and echo "$zk_lib" | sudo tee -a $ld_conf.tmp >/dev/null
and sudo mv $ld_conf.tmp $ld_conf
sudo ldconfig

echo "ZooKeeper installed to $zk_home"
echo "  server: $zk_home/bin/zkServer.sh"
echo "  cli:    $zk_home/bin/zkCli.sh"
echo "  c lib:  $zk_lib"
