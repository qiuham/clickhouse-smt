#!/bin/bash
# 同一二进制的对照：smt 模式和 plain 模式各跑一份全量（两个实例同时），再单独跑会拖住整台服务的一小组。
# 用法：run_ab.sh <轮名>   前提：setup.sh 已给 /tmp/smt/stateless 和 /tmp/smt/stateless-b（PORT_OFFSET=21000）铺好，s3local.sh 已起。
# 单独跑的一组：提到 Azure 的（没有 Azurite，建盘重试时官方代码占着 Context 的存储策略锁，全服务等它）和 tpcds/tpch（从公网读）。
set -u
N=${1:?轮名}; H=$(cd "$(dirname "$0")" && pwd); Q=/tmp/smt/work/ClickHouse-official/tests/queries/0_stateless; L=/tmp/smt/isolated.txt
( cd $Q; { grep -liE "azure|localhost:10000|127\.0\.0\.1:10000" 0*.sql 0*.sh 0*.py 0*.j2 0*.expect 2>/dev/null
  ls | grep -E "^0.*(azure|tpc_?ds|tpc_?h).*\.(sql|sh|py|j2)$"; } | sed -E 's/\.(sql\.j2|sql|sh|py|expect)$//' | sort -u ) > $L
( JOBS=${JOBS:-32} bash $H/run.sh smt smt-$N --skip $(cat $L); JOBS=8 bash $H/run.sh smt smt-iso-$N $(cat $L) ) > /tmp/smt/stateless/ab-$N.out 2>&1 &
( export SL_DIR=/tmp/smt/stateless-b PORT_OFFSET=21000; JOBS=${JOBS:-32} bash $H/run.sh plain plain-$N --skip $(cat $L); JOBS=8 bash $H/run.sh plain plain-iso-$N $(cat $L) ) > /tmp/smt/stateless-b/ab-$N.out 2>&1 &
wait; echo done > /tmp/smt/ab-$N.done
