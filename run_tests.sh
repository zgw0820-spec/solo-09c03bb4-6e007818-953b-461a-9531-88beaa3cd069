#!/usr/bin/env bash
# 以隔离模式（-I，忽略用户站点包与当前目录注入）运行全部测试。
# 处理不可信样本文件时这一点尤其重要：防止被植入的 json.py 等被 import。
set -euo pipefail

cd "$(dirname "$0")"

echo "== Python 版本 =="
python3 --version

status=0
for t in tests/test_*.py; do
  echo
  echo "== $t =="
  python3 -I "$t" || status=1
done

echo
if [ "$status" -eq 0 ]; then
  echo "全部测试通过 ✅"
else
  echo "存在失败测试 ❌"
fi
exit "$status"
