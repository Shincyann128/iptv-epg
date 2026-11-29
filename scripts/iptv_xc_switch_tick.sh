#!/usr/bin/env bash
set -euo pipefail

if [[ -f "$HOME/.hermes/.env" ]]; then
    set -a
    source "$HOME/.hermes/.env"
    set +a
fi
exec /usr/bin/python3 "$HOME/.hermes/profiles/code/scripts/iptv_xc_autoswitch.py"
