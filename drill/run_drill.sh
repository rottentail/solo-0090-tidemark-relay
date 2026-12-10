#!/usr/bin/env bash
# 潮痕换班交接演练一键入口：在仓库根目录运行三组演练并刷新证据报告。
set -euo pipefail
cd "$(dirname "$0")/.."
exec python3 drill/handover_drill.py all "$@"
