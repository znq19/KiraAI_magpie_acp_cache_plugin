#!/bin/sh
# 自检（与克隆目录名无关）
#
# 用法：
#   KIRAAI_ROOT=/path/to/KiraAI sh run_tests.sh      # 推荐：3.2.0 / 3.4.2 / 3.5.0 各跑一遍
#
# 没给 KIRAAI_ROOT 时会按仓库相对位置自动探测（放在 <KiraAI>/data/plugins/ 下时可用）。
set -e
cd "$(dirname "$0")"
[ -d data ] || mkdir -p data

# 本插件的测试直接 import core（Provider/插件基类），没有框架源码无法运行。
# 部署目录（<KiraAI>/data/plugins/<plugin>）下会自动探测；独立 clone 时请显式给 KIRAAI_ROOT。
if [ -z "$KIRAAI_ROOT" ] && [ ! -d "../../core" ]; then
  echo "未找到 KiraAI 框架源码：请设 KIRAAI_ROOT=/path/to/KiraAI 后再跑。"
  echo "  例：KIRAAI_ROOT=~/KiraAI sh run_tests.sh"
  exit 2
fi

fail=0
echo "── 主套件（22+1）──"
python3 tests/test_acp_cache.py || fail=1
echo "── v3.5.2 预存客户端 / 生命周期 ──"
python3 tests/test_v352_cached_client.py || fail=1
echo "── 读侧（3.5.0 TokenUsage 端到端）──"
python3 tests/test_stream_usage_read_35.py || fail=1
[ "$fail" -eq 0 ] && echo "ALL PASSED" || echo "SOME FAILED"
exit $fail
