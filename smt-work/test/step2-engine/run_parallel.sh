#!/bin/bash
# 并行跑 step2–step13、fix1、fixfull 和 blobs 六组：每组有自己的目录、端口段（96xx -> 13xxx 起，避开 SeaweedFS 的 11111）和 S3 前缀，断言和等待时间不改。
# 用法：run_parallel.sh <测试源目录> <二进制> <结果目录> [并发数，默认 8] [组名...]
# 组名：step2 step3 ... step13_gc fix1 fixfull，带 -blobs 后缀的是 blobs.list 模式。不给就全跑。
# 结果：<结果目录>/<组名>.out、<组名>.rc、summary.txt（每组必须有本轮的 PASS= 行，缺了记 NO-END）。
set -u
SRC=${1:?测试源目录}; BIN=${2:?二进制}; OUT=${3:?结果目录}; JOBS=${4:-8}; shift; shift; shift; [ $# -gt 0 ] && shift
ALL="step2 step3 step4 step5 step6 step7 step8 fix1 step9 step10 step11 step12 step13_gc step13_backup_freeze step13_cloud_engine step13_variants step13_parallel_replicas step13_backup_restore fixfull step4-blobs step5-blobs step7-blobs step8-blobs step9-blobs step11-blobs"
NAMES="${*:-$ALL}"
SECRETS=${SMT_TEST_CONFIG:-/tmp/smt/work/test-config-cloud}
mkdir -p "$OUT"; OUT=$(cd "$OUT" && pwd); STAMP=$(date +%m%d%H%M%S)
i=${START_IDX:-0}   # 几次同时跑时错开端口
one() {  # <组名> <序号>
    local name=$1 idx=$2 script=${1%-blobs} T=$OUT/work/$1
    rm -rf "$T"; mkdir -p "$T/cfg"
    cp "$SRC"/step2-engine/*.{sh,xml} "$T/cfg/"; find "$SRC" -name "${script}_test.sh" -exec cp {} "$T/cfg/" \;
    ln -s "$BIN" "$T/clickhouse"
    sed -i -e "s#/work/test-official-step2#$T#g" -e "s#/work/test-config-cloud#$SECRETS#g" \
        -e "s/19181/$((30000 + idx))/g" -E -e "s/\b96([0-9]{2}|[0-9]\\$|[0-9]\\\$\{?)/$((130 + idx))\1/g" "$T"/cfg/*
    [ "$name" != "$script" ] && export SMT_BLOBS=1
    export SMT_RUN=par-$STAMP-$name
    cd "$T/cfg"; local t0=$SECONDS
    timeout 3000 bash "${script}_test.sh" > "$OUT/$name.out" 2>&1 < /dev/null; echo "$? $((SECONDS - t0))" > "$OUT/$name.rc"
    ( . ./common.sh; stop_all ) > /dev/null 2>&1   # 只停本组 pid 文件里的进程。
}
for n in $NAMES; do
    while [ "$(jobs -rp | wc -l)" -ge "$JOBS" ]; do wait -n; done
    rm -f "$OUT/$n.out" "$OUT/$n.rc"; ( one "$n" $i ) & i=$((i + 1))
done
wait
for n in $NAMES; do
    e=$(grep -a '^PASS=' "$OUT/$n.out" | tail -1); read -r rc sec < "$OUT/$n.rc"
    echo "$n: ${e:-NO-END} (rc $rc, ${sec}s)"; grep -a '^FAIL' "$OUT/$n.out" | cut -c1-400
done > "$OUT/summary.txt"
echo ALLDONE >> "$OUT/summary.txt"; cat "$OUT/summary.txt"
