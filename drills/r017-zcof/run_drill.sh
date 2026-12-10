#!/usr/bin/env bash
# r017-zcof 诊断演练一键复现入口。
# 作用：播种独立样本归档 -> 以 profiles/conserve.json 启动唯一 relay 进程
#       -> 执行告警窗口/单变量对照/换序复核/原地处置/8 次最终复核
#       -> 全部观测写入 drills/r017-zcof/runs/run-<UTC>/ 并把规范化证据
#          复制到 drills/r017-zcof/observations/（仓库内提交的副本）。
# 仅依赖 Python 3.11+ 标准库与仓内 relay 包，无第三方依赖。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

cd "${REPO_ROOT}"
python3 -m compileall -q relay drills/r017-zcof/r017.py
exec python3 "${SCRIPT_DIR}/r017.py" run \
  --out "${SCRIPT_DIR}/runs/run-$(date -u +%Y%m%d-%H%M%S)" \
  --publish "${SCRIPT_DIR}/observations"
