#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  cat <<HELP
Usage: ./test/smoke/smoke-message-order.sh

Start ./scripts/run-local-services.sh --cluster separately.
Requires ss, ip, tc, mysql, redis-cli and permission to configure tc.
(sudo -n is used for tc and ss process ownership when running as a non-root user).
Supports localhost routes over lo, loopback, or loopback with a numeric suffix.
Uses temporary clsact/IFB/netem while retaining the interface's root qdisc.
Writes temporary users/group/messages to the test database.
Delays M1 -> G2 and M2 -> G1 by 100ms.
Success means two independent receivers observe the same push order in all 10 attempts.
HELP
  exit 0
fi
if [[ "$#" -ne 0 ]]; then
  echo "Unknown argument: $1" >&2
  exit 2
fi
exec python3 "$ROOT_DIR/test/smoke/src/smoke_message_order.py"
