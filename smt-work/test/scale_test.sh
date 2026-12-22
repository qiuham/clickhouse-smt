#!/bin/bash
# 规模测试：同一套写入，换引擎对比。表结构照 ClickStack 默认的 otel_logs。
#   smt：SharedMergeTree，2 个服务，共用一份 S3 数据
#   rmt：ReplicatedMergeTree（官方多副本），2 个服务，每个服务在 S3 上各存一份
#   mt ：MergeTree，1 个服务，写入全压在它上面（基准线）
# 三段：A 补 30 天历史；B 持续写今天；C1 停合并堆积数据块；C2 恢复合并直到块数降下来。
# 每 10 秒采样 Keeper 和两个服务的指标；探针每 10 秒在一个服务写一行，量另一个服务多久能查到。
# 用法：scale_test.sh <clickhouse 二进制> [B 段秒数] [C 段目标块数] [smt|rmt|mt]
set -u
CH=${1:-/work/build/programs/clickhouse}
B_SECONDS=${2:-1200}
C_TARGET=${3:-3000}
ENGINE=${4:-smt}
T=/work/test
CFG=/work/test-config
OUT=/work/scale-out-$ENGINE
UUID=22222222-3333-4444-5555-666666666666
case $ENGINE in
    smt) ENGINE_SQL="SharedMergeTree('/clickhouse/tables/otel_logs', '{replica}')"; SERVERS="1 2" ;;
    rmt) ENGINE_SQL="ReplicatedMergeTree('/clickhouse/tables/otel_logs', '{replica}')"; SERVERS="1 2" ;;
    mt)  ENGINE_SQL="MergeTree"; SERVERS="1" ;;
    *) echo "引擎只能是 smt、rmt、mt"; exit 1 ;;
esac
srv() { [ "$ENGINE" = mt ] && echo 1 || echo "$1"; }   # mt 只有服务1，所有写入都发给它
q()  { timeout 120 "$CH" client --port "900$1" -q "$2" 2>&1; }
wait_port() { for _ in $(seq 1 120); do "$CH" client --port "$1" -q "SELECT 1" >/dev/null 2>&1 && return 0; sleep 0.5; done; echo "服务 $1 没起来"; return 1; }
CFG_SUFFIX=${CFG_SUFFIX:-}   # 例如 -v1：用 server1-v1.xml（第一版：盘打开 keep_objects_on_remove）
start_server() { CLICKHOUSE_WATCHDOG_ENABLE=0 "$CH" server --config-file="$CFG/server$1$CFG_SUFFIX.xml" --daemon --pid-file="$T/s$1.pid" >/dev/null 2>&1; wait_port "900$1"; }
mntr() { (exec 3<>/dev/tcp/127.0.0.1/9181; echo mntr >&3; timeout 5 cat <&3) 2>/dev/null; }
mval() { echo "$1" | awk -v k="$2" '$1==k {print $2}'; }
# 读一列排好序的数，输出“N 个，中位 x，p99 y，最大 z”
stats() { awk '{a[NR]=$1} END {if (!NR) exit; m=int(NR*0.5)+1; if (m>NR) m=NR; p=int(NR*0.99)+1; if (p>NR) p=NR; printf "%d 个，中位 %d，p99 %d，最大 %d\n", NR, a[m], a[p], a[NR]}' "$1"; }

for port in 9181 9001 9002; do for pid in $(lsof -t -iTCP:$port -sTCP:LISTEN 2>/dev/null); do kill -9 "$pid"; done; done
cleanup() { for p in ${SAMPLER:-} ${PROBER:-}; do kill "$p" 2>/dev/null; done
            for f in s1 s2 keeper; do [ -f "$T/$f.pid" ] && kill -9 "$(cat "$T/$f.pid")" 2>/dev/null; done
            for port in 9181 9001 9002; do for pid in $(lsof -t -iTCP:$port -sTCP:LISTEN 2>/dev/null); do kill -9 "$pid"; done; done; }
trap cleanup EXIT
set -a; . "$CFG/s3.env"; set +a
BUCKET=clickhouse-smt-test
export SMT_S3_ENDPOINT="https://s3.brquant.com:9000/$BUCKET/scale-$ENGINE-$(date +%Y%m%d-%H%M%S)/"
echo "== 引擎：$ENGINE；S3 前缀：$SMT_S3_ENDPOINT"
rm -rf "$T" "$OUT"; mkdir -p "$T/keeper" "$T/s1" "$T/s2" "$OUT"
"$CH" keeper --config-file="$CFG/keeper.xml" --daemon --pid-file="$T/keeper.pid" >/dev/null 2>&1
for _ in $(seq 1 120); do (exec 3<>/dev/tcp/127.0.0.1/9181) 2>/dev/null && break; sleep 0.5; done
for i in $SERVERS; do start_server $i || exit 1; done
echo "== 版本：$(q 1 'SELECT version()')"

# 照 ClickStack（HyperDX）默认 otel_logs；去掉 TTL（SharedMergeTree 原型还没实现）
DDL="CREATE TABLE otel_logs UUID '$UUID' (
  Timestamp DateTime64(9) CODEC(Delta(8), ZSTD(1)),
  TimestampTime DateTime DEFAULT toDateTime(Timestamp),
  TraceId String CODEC(ZSTD(1)),
  SpanId String CODEC(ZSTD(1)),
  TraceFlags UInt8,
  SeverityText LowCardinality(String) CODEC(ZSTD(1)),
  SeverityNumber UInt8,
  ServiceName LowCardinality(String) CODEC(ZSTD(1)),
  Body String CODEC(ZSTD(1)),
  ResourceSchemaUrl LowCardinality(String) CODEC(ZSTD(1)),
  ResourceAttributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),
  ScopeSchemaUrl LowCardinality(String) CODEC(ZSTD(1)),
  ScopeName String CODEC(ZSTD(1)),
  ScopeVersion LowCardinality(String) CODEC(ZSTD(1)),
  ScopeAttributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),
  LogAttributes Map(LowCardinality(String), String) CODEC(ZSTD(1)),
  INDEX idx_trace_id TraceId TYPE bloom_filter(0.001) GRANULARITY 1,
  INDEX idx_res_attr_key mapKeys(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
  INDEX idx_res_attr_value mapValues(ResourceAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
  INDEX idx_scope_attr_key mapKeys(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
  INDEX idx_scope_attr_value mapValues(ScopeAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
  INDEX idx_log_attr_key mapKeys(LogAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
  INDEX idx_log_attr_value mapValues(LogAttributes) TYPE bloom_filter(0.01) GRANULARITY 1,
  INDEX idx_body Body TYPE tokenbf_v1(32768, 3, 0) GRANULARITY 8
) ENGINE = $ENGINE_SQL
PARTITION BY toDate(TimestampTime)
PRIMARY KEY (ServiceName, TimestampTime)
ORDER BY (ServiceName, TimestampTime, Timestamp)
SETTINGS index_granularity = 8192, storage_policy = 'shared'"
for i in $SERVERS; do r=$(q $i "$DDL"); [ -z "$r" ] || { echo "服务$i 建表失败：$r"; exit 1; }; done

# 一批日志：$1 = 行数，$2 = 时间表达式
insert_sql() { echo "INSERT INTO otel_logs (Timestamp, TraceId, SpanId, TraceFlags, SeverityText, SeverityNumber, ServiceName, Body,
  ResourceSchemaUrl, ResourceAttributes, ScopeSchemaUrl, ScopeName, ScopeVersion, ScopeAttributes, LogAttributes)
SELECT $2, hex(randomString(16)), hex(randomString(8)), 1,
  ['INFO','WARN','ERROR','DEBUG'][number % 4 + 1], [9, 13, 17, 5][number % 4 + 1],
  concat('svc-', toString(number % 50)),
  concat('GET /api/v1/item/', toString(rand() % 100000), ' status=', toString(200 + rand() % 5), ' took=', toString(rand() % 1000), 'ms ', randomPrintableASCII(80)),
  '', map('k8s.namespace.name', concat('ns-', toString(number % 20)), 'k8s.pod.name', concat('pod-', toString(number % 500)), 'host.name', concat('node-', toString(number % 60))),
  '', 'otelcol', '0.120.0', map(), map('http.method', 'GET', 'http.status_code', toString(200 + number % 5), 'user.id', toString(rand() % 1000))
FROM numbers($1)"; }
TODAY_TS="now64(9) + toIntervalMillisecond(number % 1000)"
day_ts() { echo "toDateTime64(toStartOfDay(now()) - toIntervalDay($1), 9) + toIntervalMillisecond(rand() % 86400000)"; }

echo start > "$OUT/phase"
CSV="$OUT/samples.csv"
echo "epoch,phase,znodes,keeper_data_bytes,keeper_packets_recv,keeper_avg_lat_ms,keeper_max_lat_ms,parts1,parts2,zktx1,zktx2,zklist1,zklist2,zkget1,zkget2,merges1,merges2,rows1,rows2" > "$CSV"
qs() { if [[ " $SERVERS " == *" $1 "* ]]; then v=$(q $1 "$2"); [[ "$v" =~ ^[0-9]+$ ]] && echo "$v" || echo 0; else echo 0; fi; }
sampler() {
    while true; do
        m=$(mntr)
        line="$(date +%s),$(cat "$OUT/phase"),$(mval "$m" zk_znode_count),$(mval "$m" zk_approximate_data_size),$(mval "$m" zk_packets_received),$(mval "$m" zk_avg_latency),$(mval "$m" zk_max_latency)"
        for i in 1 2; do line="$line,$(qs $i "SELECT count() FROM system.parts WHERE table='otel_logs' AND active")"; done
        for ev in ZooKeeperTransactions ZooKeeperList ZooKeeperGet; do
            for i in 1 2; do line="$line,$(qs $i "SELECT sum(value) FROM system.events WHERE event='$ev'")"; done
        done
        for i in 1 2; do line="$line,$(qs $i "SELECT count() FROM system.merges WHERE table='otel_logs'")"; done
        for i in 1 2; do line="$line,$(qs $i "SELECT count() FROM otel_logs")"; done
        echo "$line" >> "$CSV"
        sleep 10
    done
}
sampler & SAMPLER=$!

# 探针：每 10 秒轮流在一个服务写一行（ServiceName 唯一），量另一个服务多久能查到（毫秒，最多等 600 秒）
PROBE="$OUT/probe.csv"; echo "phase,from,to,ms" > "$PROBE"
prober() {
    local n=0
    while true; do
        n=$((n + 1)); from=$(( (n % 2) + 1 )); to=$((3 - from))
        q $from "INSERT INTO otel_logs (Timestamp, ServiceName, Body) VALUES (now64(9), 'probe-$n', 'probe')" >/dev/null
        t0=$(date +%s%N); ms=-1
        while [ $(( ($(date +%s%N) - t0) / 1000000000 )) -lt 600 ]; do
            [ "$(q $to "SELECT count() FROM otel_logs WHERE ServiceName = 'probe-$n'")" = 1 ] && { ms=$(( ($(date +%s%N) - t0) / 1000000 )); break; }
            sleep 0.2
        done
        echo "$(cat "$OUT/phase"),$from,$to,$ms" >> "$PROBE"
        sleep 10
    done
}
[ "$ENGINE" != mt ] && { prober & PROBER=$!; }

# 写入循环：$1 服务，$2 截止时间（epoch），$3 行数，$4 模式（today/random），$5 记录文件；$6 停止标志文件
writer() {
    local s=$(srv $1) until=$2 rows=$3 mode=$4 log=$5 stopf=${6:-}
    while true; do
        [ "$(date +%s)" -ge "$until" ] && break
        [ -n "$stopf" ] && [ -f "$stopf" ] && break
        case $mode in
            today)  ts=$TODAY_TS ;;
            random) ts=$(day_ts $((RANDOM % 30 + 1))) ;;
        esac
        t0=$(date +%s%N); r=$(q $s "$(insert_sql $rows "$ts")"); t1=$(date +%s%N)
        if [ -z "$r" ]; then echo "$(( (t1 - t0) / 1000000 ))" >> "$log"; else echo "ERR $(echo "$r" | head -c 200)" >> "$log"; fi
    done
}
WRITERS=""
start_writers() { WRITERS=""; for s in 1 2; do for w in 1 2; do writer $s "$@" "$OUT/lat_${PH_LAT}_s${s}_w$w" ${STOPF:-} & WRITERS="$WRITERS $!"; done; done; }
wait_writers() { for p in $WRITERS; do wait "$p"; done; }
active_parts() { qs 1 "SELECT count() FROM system.parts WHERE table='otel_logs' AND active"; }
no_merges() { for i in $SERVERS; do [ "$(qs $i "SELECT count() FROM system.merges WHERE table='otel_logs'")" = 0 ] || return 1; done; }
mark_phase() { echo "$1" > "$OUT/phase"; date +%s > "$OUT/t_$1"
    for i in $SERVERS; do for w in Sync Cleanup; do cat "$T/s$i/server.log"* 2>/dev/null | grep -c "$w round took" > "$OUT/mark_${w}_${1}_s$i"; done; done
    echo "== $(date '+%H:%M:%S') 进入 $1"; }

mark_phase A
echo "   A：补 30 天历史，每天 8 批，每批 2 万行"
for d in $(seq 1 30); do
    for b in 1 2 3 4; do
        q $(srv 1) "$(insert_sql 20000 "$(day_ts $d)")" >/dev/null & p1=$!
        q $(srv 2) "$(insert_sql 20000 "$(day_ts $d)")" >/dev/null & p2=$!
        wait $p1 $p2
    done
done
for _ in $(seq 1 120); do no_merges && break; sleep 5; done

mark_phase B
echo "   B：4 个写入循环（smt、rmt 每个服务 2 个），写今天，每批 5000 行，持续 $B_SECONDS 秒"
PH_LAT=B STOPF= start_writers $(( $(date +%s) + B_SECONDS )) 5000 today; wait_writers

mark_phase C1
echo "   C1：停合并，4 个写入循环写随机 30 天里的某天，每批 2000 行，直到活跃数据块到 $C_TARGET 个（最多 20 分钟），再空转 5 分钟"
for i in $SERVERS; do q $i "SYSTEM STOP MERGES otel_logs" >/dev/null; done
rm -f "$OUT/stop_C"; end=$(( $(date +%s) + 1200 ))
PH_LAT=C STOPF="$OUT/stop_C" start_writers $end 2000 random
while [ "$(date +%s)" -lt "$end" ]; do [ "$(active_parts)" -ge "$C_TARGET" ] && break; sleep 5; done
touch "$OUT/stop_C"; wait_writers
sleep 300

mark_phase C2
echo "   C2：恢复合并，等两边活跃数据块都降到 300 以下、且没有合并在跑（最多 30 分钟）"
for i in $SERVERS; do q $i "SYSTEM START MERGES otel_logs" >/dev/null; done
for _ in $(seq 1 360); do
    ok=1; for i in $SERVERS; do [ "$(qs $i "SELECT count() FROM system.parts WHERE table='otel_logs' AND active")" -lt 300 ] || ok=0; done
    [ $ok = 1 ] && no_merges && break; sleep 5
done
mark_phase END

echo "== 正确性（$(date '+%H:%M:%S')）"
parts_of() { q $1 "SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.parts WHERE table='otel_logs' AND active"; }
if [ "$ENGINE" != mt ]; then
    t0=$(date +%s); same=0
    for _ in $(seq 1 120); do
        a=$(q 1 "SELECT count() FROM otel_logs"); b=$(q 2 "SELECT count() FROM otel_logs")
        p1=$(parts_of 1); p2=$(parts_of 2)
        if [ "$ENGINE" = smt ]; then
            # 第一版布局：parts/<分区>/<块>；跳过删除标记
            kids=$(q 1 "SELECT arrayStringConcat(groupArray(concat('''', '/clickhouse/tables/otel_logs/parts/', name, '''')), ',') FROM system.zookeeper WHERE path = '/clickhouse/tables/otel_logs/parts' FORMAT TSVRaw")
            # 还没做完的合并：分配时已删掉源块条目，本地仍用源块，所以算它的源块
            k=$(q 1 "SELECT arrayStringConcat(arraySort(arrayDistinct(arrayFlatten(groupArray(if(extract(value, 'part id: ([0-9A-Za-z_-]*)') != '', [name], arrayFilter(x -> x != '', splitByChar('\\n', extract(value, '(?s)source parts: [0-9]+\\n(.*?)source part ids:')))))))), ',') FROM system.zookeeper WHERE path IN (${kids:-''}) AND extract(value, 'type: ([a-z]+)') != 'drop'")
        else k=$p1; fi
        [ "$a" = "$b" ] && [ "$p1" = "$p2" ] && [ "$p1" = "$k" ] && { same=1; break; }
        sleep 5
    done
    echo "   行数：服务1 $a，服务2 $b"
    if [ $same = 1 ]; then echo "   两边一致（行数和活跃数据块$([ "$ENGINE" = smt ] && echo '，并与 Keeper 一致')），等了 $(( $(date +%s) - t0 )) 秒"
    else echo "   [不一致] 等了 10 分钟仍不一致"
        echo "   只在服务1：$(comm -23 <(echo "$p1" | tr , '\n' | sort) <(echo "$p2" | tr , '\n' | sort) | head -5 | tr '\n' ' ')"
        echo "   只在服务2：$(comm -13 <(echo "$p1" | tr , '\n' | sort) <(echo "$p2" | tr , '\n' | sort) | head -5 | tr '\n' ' ')"
        if [ "$ENGINE" = smt ]; then
            echo "   只在 Keeper：$(comm -13 <(echo "$p1" | tr , '\n' | sort) <(echo "$k" | tr , '\n' | sort) | head -5 | tr '\n' ' ')"
            echo "   只在服务1 不在 Keeper：$(comm -23 <(echo "$p1" | tr , '\n' | sort) <(echo "$k" | tr , '\n' | sort) | head -5 | tr '\n' ' ')"
            echo "   Keeper 里 parts 下各类条目数："
            q 1 "SELECT extract(value, 'type: ([a-z]+)') AS t, extract(value, 'part id: ([0-9A-Za-z_-]*)') != '' AS produced, count() FROM system.zookeeper WHERE path IN (${kids:-''}) GROUP BY t, produced FORMAT TSV" | sed 's/^/      /'
            x=$(comm -13 <(echo "$p1" | tr , '\n' | sort) <(echo "$k" | tr , '\n' | sort) | head -1)
            [ -n "$x" ] && { echo "   第一条只在 Keeper 的条目原文："; q 1 "SELECT value FROM system.zookeeper WHERE path IN (${kids:-''}) AND name = '$x'" | sed 's/^/      /'; }
        fi
    fi
else
    echo "   行数：$(q 1 "SELECT count() FROM otel_logs")"
fi
echo "   写入出错次数：$(cat "$OUT"/lat_* 2>/dev/null | grep -c ^ERR)"; grep -h ^ERR "$OUT"/lat_* 2>/dev/null | cut -c1-150 | sort | uniq -c | head -5
for i in $SERVERS; do echo "   服务$i 错误日志条数（不算停合并取消的）：$(grep '<Error>' $T/s$i/server.err.log | grep -vc 'Cancelled merging parts')"; done
[ "$ENGINE" = smt ] && echo "   清单大小（字节）：$(q 1 "SELECT concat('平均 ', toString(round(avg(length(value)))), '，最大 ', toString(max(length(value)))) FROM system.zookeeper WHERE path = '/clickhouse/tables/otel_logs/manifests'")"
echo "   活跃数据块占用：$(q 1 "SELECT formatReadableSize(sum(bytes_on_disk)) FROM system.parts WHERE table='otel_logs' AND active")（服务1 看到的）"
echo "   S3 上全部对象：$(q 1 "SELECT concat(toString(count()), ' 个，', formatReadableSize(sum(_size))) FROM s3(smt_s3, filename = '**', format = 'One')")（含还没到删除时间的旧块）"

echo "== 写入耗时（毫秒）"
for ph in B C; do cat "$OUT"/lat_${ph}_* 2>/dev/null | grep -v ^ERR | sort -n > "$OUT/lat_$ph.all"
    [ -s "$OUT/lat_$ph.all" ] && echo "   $ph：$(stats "$OUT/lat_$ph.all")"; done

if [ "$ENGINE" != mt ]; then
    echo "== 另一个服务多久能查到新写的一行（毫秒；-1 表示 600 秒内没查到）"
    for ph in A B C1 C2; do awk -F, -v ph=$ph '$1==ph {print $4}' "$PROBE" | sort -n > "$OUT/probe_$ph"
        [ -s "$OUT/probe_$ph" ] && echo "   $ph：$(stats "$OUT/probe_$ph")"; done
fi

if [ "$ENGINE" = smt ]; then
    for w in Sync Cleanup; do
        echo "== $w 一轮耗时（毫秒）"
        for ph in A B C1 C2; do
            next=$(case $ph in A) echo B;; B) echo C1;; C1) echo C2;; C2) echo END;; esac)
            for i in 1 2; do
                from=$(cat "$OUT/mark_${w}_${ph}_s$i"); to=$(cat "$OUT/mark_${w}_${next}_s$i")
                cat "$T/s$i/server.log"* | grep "$w round took" | sed -n "$((from+1)),${to}p" | grep -o 'took [0-9]*' | awk '{print $2}' | sort -n > "$OUT/${w}_${ph}_s$i"
                [ -s "$OUT/${w}_${ph}_s$i" ] && echo "   $ph 服务$i：$(stats "$OUT/${w}_${ph}_s$i")"
            done
        done
    done
fi

echo "== 每段指标（采样表 $CSV）"
for ph in A B C1 C2; do
    next=$(case $ph in A) echo B;; B) echo C1;; C1) echo C2;; C2) echo END;; esac)
    echo "   $ph 用时 $(( $(cat "$OUT/t_$next") - $(cat "$OUT/t_$ph") )) 秒"
    awk -F, -v ph=$ph 'NR>1 && $2==ph {n++; if(n==1){t0=$1;p0=$5;x0=$10+$11;l0=$12+$13;g0=$14+$15}; t=$1;p=$5;x=$10+$11;l=$12+$13;g=$14+$15;
        if($3>zn)zn=$3; if($4>db)db=$4; if($7>ml)ml=$7; if($8>pa)pa=$8; if($9>pb)pb=$9; al+=$6}
        END {if (n>1 && t>t0) printf "     Keeper：节点最多 %d，数据最多 %.1f MB，请求 %.0f 次/秒（其中列子节点 %.0f、读 %.0f），平均延迟 %.1f 毫秒，最大延迟 %d 毫秒\n     活跃数据块最多：服务1 %d，服务2 %d\n",
            zn, db/1048576, (p-p0)/(t-t0), (l-l0)/(t-t0), (g-g0)/(t-t0), al/n, ml, pa, pb}' "$CSV"
done

echo "== 每段 Keeper 请求来源（两个服务合计，次/秒，前 8）"
for i in $SERVERS; do q $i "SYSTEM FLUSH LOGS" >/dev/null; done
for ph in A B C1 C2; do
    next=$(case $ph in A) echo B;; B) echo C1;; C1) echo C2;; C2) echo END;; esac)
    t0=$(cat "$OUT/t_$ph"); t1=$(cat "$OUT/t_$next"); [ "$t1" -gt "$t0" ] || continue
    echo "   $ph："
    for i in $SERVERS; do q $i "SELECT toString(op_num) AS op, extract(path, '^/clickhouse/tables/otel_logs/(?:replicas/[^/]+/)?([a-z_]*)') AS node, count() AS c FROM system.zookeeper_log WHERE type = 'Request' AND event_time >= toDateTime($t0) AND event_time < toDateTime($t1) GROUP BY op, node FORMAT TSV"; done \
      | awk -F'\t' -v d=$((t1 - t0)) '{c[$1" "$2]+=$3} END {for (k in c) printf "%.1f\t%s\n", c[k]/d, k}' | sort -rn | head -8 | sed 's/^/      /'
done
echo "== 完成 $(date '+%H:%M:%S')"
