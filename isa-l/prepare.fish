#!/usr/bin/fish
# just make makefile happy
./autogen.sh
./configure

set num_cores (nproc)
make clean -j"$num_cores"
make -j"$num_cores"
