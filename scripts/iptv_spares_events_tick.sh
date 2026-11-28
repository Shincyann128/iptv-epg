#!/usr/bin/env bash
set -euo pipefail
HERE=$(cd -- "$(dirname -- "$0")" && pwd)
exec python3 -B "$HERE/iptv_spares_build.py" --events-only --max-seconds 22
