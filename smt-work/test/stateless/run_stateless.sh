#!/bin/bash
# 用官方 stateless .sql 测试比较 SharedMergeTree 和 MergeTree 的功能：把测试里的 MergeTree 家族表改写成 Shared 引擎再跑，结果和 .reference 比。
# 用法：run_stateless.sh <clickhouse 二进制> [清单文件] [--baseline]
#   清单文件：每行 "<测试名><TAB><plain|replicated>"，默认现场跑 select_tests.py 生成。
#   --baseline：不改写，跑原来的 SQL（对照组），找出因为环境原因本来就过不了的测试。
# 说明见同目录 README.md。只用本机端口 9181（Keeper）、9001（服务）；按端口清理进程，不用 pkill。
set -u
CH=""; LIST=""; BASELINE=0
for a in "$@"; do
    case "$a" in
        --baseline) BASELINE=1;;
        *) if [ -z "$CH" ]; then CH=$a; else LIST=$a; fi;;
    esac
done
[ -n "$CH" ] || { echo "用法：$0 <clickhouse 二进制> [清单文件] [--baseline]"; exit 2; }

HERE=$(cd "$(dirname "$0")" && pwd)
SRC=${SRC:-/work/ClickHouse-v1}
QDIR=$SRC/tests/queries/0_stateless
CFG=/work/test-config
T=/work/test-stateless                 # 与 server-stateless.xml 里的路径一致
PORT=9001
TEST_TIMEOUT=120
LOGS_LEVEL=${LOGS_LEVEL:-warning}      # 和 clickhouse-test 的默认 --server-logs-level 一样
if [ $BASELINE = 1 ]; then MODE=baseline; RES=/work/stateless-baseline; else MODE=shared; RES=/work/stateless-result; fi
RES=${RES_OVERRIDE:-$RES}   # 只重跑一部分时写到别的文件，不覆盖整轮结果
BASELINE_TSV=/work/stateless-baseline.tsv

# ---- 清理旧进程（按端口，不用 pkill），准备目录 ----
kill_ports() { local port pid; for port in 9181 $PORT; do for pid in $(lsof -t -iTCP:$port -sTCP:LISTEN 2>/dev/null); do kill -9 "$pid"; done; done; }
cleanup() { local f; for f in s1 keeper; do [ -f "$T/$f.pid" ] && kill -9 "$(cat "$T/$f.pid")" 2>/dev/null; done; kill_ports; }
kill_ports
trap cleanup EXIT
rm -rf "$T"; mkdir -p "$T/keeper" "$T/s1" "$T/cases" "$T/out"

if [ -z "$LIST" ]; then
    python3 "$HERE/select_tests.py" --src "$SRC" --out "$T/select" >/dev/null || { echo "选测试失败"; exit 1; }
    LIST=$T/select/selected.txt
fi
[ -f "$LIST" ] || { echo "清单 $LIST 不存在"; exit 1; }

# ---- S3：凭据在构建机的 s3.env，每次用桶里一个新前缀 ----
set -a; . "$CFG/s3.env"; set +a
BUCKET=clickhouse-smt-test
export SMT_S3_ENDPOINT="https://s3.brquant.com:9000/$BUCKET/stateless-$MODE-$(date +%Y%m%d-%H%M%S)/"
echo "== 模式：$MODE；S3 前缀：$SMT_S3_ENDPOINT"

# ---- Keeper 和服务 ----
sed "s#/work/test/keeper#$T/keeper#g" "$CFG/keeper.xml" > "$T/keeper.xml"
"$CH" keeper --config-file="$T/keeper.xml" --daemon --pid-file="$T/keeper.pid" >/dev/null 2>&1

q() { timeout "${2:-60}" "$CH" client --port $PORT -q "$1" 2>&1 < /dev/null; }
# 服务能答查询，并且连上了 Keeper（Replicated 测试库建库时就要 Keeper）
alive() { [ "$(q "SELECT count() > 0 FROM system.zookeeper WHERE path = '/'" 10)" = 1 ]; }
start_server() {
    CLICKHOUSE_WATCHDOG_ENABLE=0 "$CH" server --config-file="$HERE/server-stateless.xml" --daemon --pid-file="$T/s1.pid" >/dev/null 2>&1
    for _ in $(seq 1 120); do alive && return 0; sleep 0.5; done
    echo "服务 60 秒内没起来，见 $T/s1/server.err.log"; return 1
}
start_server || exit 1

# ---- 每个测试之后：停掉残留查询，删掉测试建的库和 default 库里的表 ----
SYSTEM_DBS="'system','default','INFORMATION_SCHEMA','information_schema'"
clean_after() {  # $1 = 测试库名；有删不掉的就输出一行说明
    local x out err=""
    q "KILL QUERY WHERE startsWith(current_database, '$1') SYNC" 30 >/dev/null
    for x in $(q "SELECT name FROM system.databases WHERE name NOT IN ($SYSTEM_DBS)"); do
        out=$(q "DROP DATABASE IF EXISTS \`$x\` SYNC" $TEST_TIMEOUT)
        [ -n "$out" ] && err="$err 删库 $x：$(echo "$out" | head -c 300)"
    done
    for x in $(q "SELECT name FROM system.tables WHERE database = 'default'"); do
        out=$(q "DROP TABLE IF EXISTS default.\`$x\` SYNC" $TEST_TIMEOUT)
        [ -n "$out" ] && err="$err 删表 default.$x：$(echo "$out" | head -c 300)"
    done
    echo "$err"
}

# ---- 跑一个测试：结果写 $T/out/<名>.{stdout,stderr,diff}，状态写 STATUS，说明写 NOTE ----
run_one() {
    local name=$1 origin=$2 db src cf rc opts out
    db=test_$(od -An -N4 -tx4 /dev/urandom | tr -d ' ')
    src=$QDIR/$name.sql
    if [ $BASELINE = 1 ]; then cf=$src; else cf=$T/cases/$name.sql; python3 "$HERE/rewrite.py" rewrite "$src" > "$cf"; fi
    STATUS=""; NOTE=""
    # 测试库用 Replicated 库（两组一样）：官方在云上用 Shared 库，不带参数的表才能用 {uuid} 路径
    out=$(q "CREATE DATABASE $db ENGINE = Replicated('/test/clickhouse/db/$db', '{shard}', '{replica}')") ; [ -n "$out" ] && { STATUS=ERROR; NOTE="建库失败：$(echo "$out" | head -c 300)"; return; }

    # clickhouse-test 跑 .sql 的方式：client --database --send_logs_level --multiquery < 测试 > stdout 2> stderr
    opts=(--port $PORT --database "$db" --send_logs_level="$LOGS_LEVEL" --multiquery
          --param_CLICKHOUSE_DATABASE="$db" --param_CLICKHOUSE_DATABASE_1="${db}_1" --param_CLICKHOUSE_DATABASE_2="${db}_2")
    # 原来全是 MergeTree / ReplacingMergeTree 的测试：MergeTree 不去重，Shared 默认去重，所以关掉插入去重
    [ "$origin" = plain ] && opts+=(--deduplicate_insert=disable)
    # 没写 ENGINE 的建表用 default_table_engine（默认 MergeTree），改写模式下让它也是 Shared
    [ $BASELINE = 0 ] && opts+=(--default_table_engine=SharedMergeTree)
    timeout -k 10 $TEST_TIMEOUT "$CH" client "${opts[@]}" < "$cf" > "$T/out/$name.stdout" 2> "$T/out/$name.stderr"
    rc=$?

    if [ $rc = 124 ] || [ $rc = 137 ]; then
        STATUS=TIMEOUT; NOTE="超过 $TEST_TIMEOUT 秒"
    elif [ $rc != 0 ]; then
        STATUS=ERROR; NOTE="退出码 $rc：$(grep -m3 -E 'Code: |Exception' "$T/out/$name.stderr" | cut -c1-300)"
        grep -q NOT_IMPLEMENTED "$T/out/$name.stderr" && NOTE="[NOT_IMPLEMENTED] $NOTE"
    elif [ -s "$T/out/$name.stderr" ]; then
        STATUS=FAIL; NOTE="stderr 不空：$(head -3 "$T/out/$name.stderr" | cut -c1-300)"
    else
        python3 "$HERE/rewrite.py" compare "$T/out/$name.stdout" "$QDIR/$name.reference" "$T/out/$name.diff" "$db" $PORT "$T/s1"
        case $? in
            0) STATUS=PASS;;
            3) STATUS=PASS_NORM;;
            *) STATUS=FAIL; NOTE="输出不同：$(grep -E '^[-+][^-+]' "$T/out/$name.diff" | head -8 | cut -c1-200)"
               grep -qE '^\+.*\b[0-9a-zA-Z]+_0_0_[0-9]+\b' "$T/out/$name.diff" && NOTE="[块名从 0 开始] $NOTE";;
        esac
    fi
    if ! alive; then
        STATUS=SERVER_DIED; NOTE="服务停了，见 $T/s1/server.err.log；$NOTE"
        kill -9 "$(cat "$T/s1.pid" 2>/dev/null)" 2>/dev/null
        start_server || { echo "服务重启失败，停止"; exit 1; }
    fi
    local cl; cl=$(clean_after "$db")
    [ -n "$cl" ] && NOTE="$NOTE [清理失败]$cl"
}

# ---- 主循环 ----
: > "$RES.tsv"
total=$(grep -c . "$LIST"); i=0; t0=$(date +%s)
while IFS=$'\t' read -r -u 3 name origin; do
    [ -z "$name" ] && continue
    i=$((i+1)); s=$(date +%s)
    run_one "$name" "${origin:-plain}"
    printf '%s\t%s\t%s\n' "$name" "$STATUS" "$(echo "$NOTE" | tr '\t\n' '  ')" >> "$RES.tsv"
    printf '[%d/%d] %-70s %-11s %3ds\n' $i $total "$name" "$STATUS" $(( $(date +%s) - s ))
done 3< "$LIST"

# ---- 汇总 ----
{
    echo "SharedMergeTree 官方 stateless 测试（模式 $MODE），$(date '+%Y-%m-%d %H:%M:%S %Z')，用时 $(( ($(date +%s) - t0) / 60 )) 分钟"
    echo "二进制 $CH；清单 $LIST（$total 个）；S3 前缀 $SMT_S3_ENDPOINT"
    for st in PASS PASS_NORM FAIL ERROR TIMEOUT SERVER_DIED; do printf '  %-12s %5d\n' $st "$(awk -F'\t' -v s=$st '$2==s' "$RES.tsv" | wc -l)"; done
    echo "  其中 ERROR 里报 NOT_IMPLEMENTED 的：$(awk -F'\t' '$2=="ERROR" && $3 ~ /NOT_IMPLEMENTED/' "$RES.tsv" | wc -l)"
    echo "  清理失败（删库、删表出错）的：$(grep -c '\[清理失败\]' "$RES.tsv")"
    if [ $BASELINE = 0 ] && [ -f "$BASELINE_TSV" ]; then
        echo "对照组结果 $BASELINE_TSV（$(date -r "$BASELINE_TSV" '+%Y-%m-%d %H:%M')）："
        echo "  没过的里面，对照组也没过（环境原因）：$(awk -F'\t' 'NR==FNR { if ($2!="PASS" && $2!="PASS_NORM") b[$1]=1; next } ($2!="PASS" && $2!="PASS_NORM") && ($1 in b)' "$BASELINE_TSV" "$RES.tsv" | wc -l)"
        echo "  对照组通过、Shared 没过（要看的）：$(awk -F'\t' 'NR==FNR { if ($2=="PASS" || $2=="PASS_NORM") b[$1]=1; next } ($2!="PASS" && $2!="PASS_NORM") && ($1 in b)' "$BASELINE_TSV" "$RES.tsv" | wc -l)"
    fi
    echo
    echo "没过的测试（每个的 stdout、stderr、diff 在 $T/out/）："
    if [ $BASELINE = 0 ] && [ -f "$BASELINE_TSV" ]; then
        echo "== 对照组通过、Shared 没过 =="
        awk -F'\t' 'NR==FNR { if ($2=="PASS" || $2=="PASS_NORM") b[$1]=1; next } ($2!="PASS" && $2!="PASS_NORM") && ($1 in b) { print $1 "  " $2 "\n    " $3 }' "$BASELINE_TSV" "$RES.tsv"
        echo "== 对照组也没过，或对照组没跑过 =="
        awk -F'\t' 'NR==FNR { if ($2=="PASS" || $2=="PASS_NORM") b[$1]=1; next } ($2!="PASS" && $2!="PASS_NORM") && !($1 in b) { print $1 "  " $2 "\n    " $3 }' "$BASELINE_TSV" "$RES.tsv"
    else
        awk -F'\t' '$2!="PASS" && $2!="PASS_NORM" { print $1 "  " $2 "\n    " $3 }' "$RES.tsv"
    fi
} > "$RES.txt"
cat "$RES.txt" | head -20
echo "== 汇总：$RES.txt；逐个结果：$RES.tsv"
