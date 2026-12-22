DEFAULT_CC=clang
ifeq ($(origin CC),default)
CC=clang
endif

DEFAULT_CXX=clang++
ifeq ($(origin CXX),default)
CXX=clang++
endif

DEFAULT_LD=ld
ifeq ($(origin LD),default)
LD=ld
endif

CCAR=ar
CC_TYPE=clang
LD_TYPE=bfd
