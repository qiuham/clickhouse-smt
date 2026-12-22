#!/bin/bash
# 后台依次跑几轮（每轮 run.sh），日志在 /tmp/smt/stateless/full.log。
# 用法：full.sh "<模式> <轮名>" ["<模式> <轮名>" ...]
cd "$(dirname "$0")"
for spec in "$@"; do
    echo "$(date '+%F %T') 开始 $spec"
    bash run.sh $spec
    echo "$(date '+%F %T') 结束 $spec"
done
