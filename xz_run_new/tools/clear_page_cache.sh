#!/usr/bin/env bash

set -euo pipefail

sync
printf '3\n' > /proc/sys/vm/drop_caches
echo "page cache cleared"
