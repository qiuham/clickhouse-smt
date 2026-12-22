#!/bin/bash
# SharedMergeTree 第一版（v1）验收：1 个 Keeper + 2 个服务，表数据放在 S3 测试桶的同一个前缀下。
# 用法：v1_test.sh <clickhouse 二进制路径>
# 方案：docs/2026-12-16-smt-v1-design-r3.md + docs/2026-12-16-smt-v1-design-r4-delta.md（第四稿修订优先）。
# 说明见同目录 README-v1.md。整轮约 35 分钟：S3 对象删除有 300 秒的固定延迟（引擎里的常量 PARTS_KILL_DELAY_SECONDS）。
set -u
CH=${1:-/work/build/programs/clickhouse}
T=/work/test
CFG=/work/test-config
Z=/clickhouse/tables
TABLES="t tf tp"
declare -A TUUID=(
    [t]=11111111-2222-3333-4444-555555555555    # 原型那张表：照原型 38 项
    [tf]=11111111-2222-3333-4444-666666666666   # 去重、合并故障、合并分配后 kill：后台不分配新合并，只有 OPTIMIZE 分配
    [tp]=11111111-2222-3333-4444-777777777777   # 删分区、TRUNCATE：按 intDiv(k, 1000) 分区
)
UUID=${TUUID[t]}
OLD_PARTS_LIFETIME=10
KILL_DELAY=300                  # 待删 -> 删对象的固定延迟（秒），引擎常量，见 SharedMergeTreeCleanup.cpp
COLLECT_WAIT=$((KILL_DELAY + 150))   # 等“过期 -> 待删 -> 删完”走完的上限（秒）
EXTRA_PER_TABLE=4               # 每张表允许的、不在任何清单里的 S3 对象数（各服务自己写的 format_version.txt 等）
EXTRA_AFTER_KILLS=30            # kill -9 打断写入时，写入第 1、2 步之间的对象按设计会成为孤儿（第三稿第 14 节 O2-21）
pass=0; fail=0
KS=1                            # 查 Keeper、S3 用哪个服务（服务1 停着时切到 2）

ok()   { echo "  [通过] $*"; pass=$((pass+1)); }
bad()  { echo "  [失败] $*"; fail=$((fail+1)); }
info() { echo "    $*"; }
q()    { timeout 60 "$CH" client --port "900$1" -q "$2" 2>&1; }
# 执行一条语句，结果放 OUT，退出码放 RC（timeout 杀掉时 RC=124，不会被当成成功）
run_q() { OUT=$(timeout "${3:-60}" "$CH" client --port "900$1" -q "$2" 2>&1); RC=$?; }
zq()   { q "$KS" "$1"; }
is_err() { case "$1" in *Exception*|*Code:*|"") return 0;; esac; return 1; }
log_count() { local n; n=$(grep -cF -- "$2" "$T/s$1/server.log" 2>/dev/null); echo "${n:-0}"; }
fp_off() { local f; for f in "$@"; do q 1 "SYSTEM DISABLE FAILPOINT $f" >/dev/null; q 2 "SYSTEM DISABLE FAILPOINT $f" >/dev/null; done; }
csv_quote() { [ -z "$1" ] && { echo "''"; return; }; echo "$1" | sed "s/[^,][^,]*/'&'/g"; }

wait_port() { for _ in $(seq 1 120); do "$CH" client --port "$1" -q "SELECT 1" >/dev/null 2>&1 && return 0; sleep 0.5; done; echo "    服务 $1 没起来"; return 1; }
# 表能查询（副本初始化完、首次同步完）。kill -9 之后旧会话的 is_active 要等会话超时（keeper.xml 30 秒）才消失，最多等 120 秒
wait_ready() {
    local tb r
    for tb in $TABLES; do
        [ "$(q "$1" "EXISTS TABLE $tb")" = 1 ] || continue
        for _ in $(seq 1 240); do r=$(q "$1" "SELECT count() FROM $tb"); [[ "$r" =~ ^[0-9]+$ ]] && break; sleep 0.5; done
        [[ "$r" =~ ^[0-9]+$ ]] || { echo "    服务$1 的表 $tb 120 秒内不能查询：$(echo "$r" | head -c 300)"; return 1; }
    done
}
start_server() { CLICKHOUSE_WATCHDOG_ENABLE=0 "$CH" server --config-file="$CFG/server$1-v1.xml" --daemon --pid-file="$T/s$1.pid" >/dev/null 2>&1; wait_port "900$1" && wait_ready "$1"; }
stop_server()  { kill "$(cat "$T/s$1.pid")" 2>/dev/null; for _ in $(seq 1 120); do kill -0 "$(cat "$T/s$1.pid" 2>/dev/null)" 2>/dev/null || return 0; sleep 0.5; done; echo "    服务$1 60 秒内没停下"; }
kill9() { local pid; pid=$(cat "$T/s$1.pid"); kill -9 "$pid"; for _ in $(seq 1 40); do kill -0 "$pid" 2>/dev/null || break; sleep 0.25; done; rm -f "$T/s$1.pid"; }

# ---- Keeper ----
ENTRY_TYPE="extract(value, 'type: ([a-z]+)')"
ENTRY_ID="extract(value, 'part id: ([0-9A-Za-z_-]*)')"
zk_children() { zq "SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.zookeeper WHERE path = '$1'"; }
zk_count()    { zq "SELECT count() FROM system.zookeeper WHERE path = '$1'"; }
# 几个父节点的全部子节点路径，写成 SQL 的 IN 列表；一个也没有时是 ''
zk_child_paths() {
    local out="" p kids
    for p in "$@"; do
        kids=$(zk_children "$p")
        case "$kids" in *Exception*|*Code:*) echo "    [Keeper 查询出错] $p：$(echo "$kids" | head -c 200)" >&2; kids="";; esac
        [ -n "$kids" ] && out="${out:+$out,}$(echo "$kids" | sed "s#[^,][^,]*#'$p/&'#g")"
    done
    echo "${out:-''}"
}
# 已做出来的数据块（Insert 条目、已发布的 Merge 条目）；part id 为空的是还没做出来的合并，Drop 是删除标记
keeper_parts()    { zq "SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.zookeeper WHERE path IN ($(zk_child_paths "$Z/$1/parts")) AND $ENTRY_TYPE != 'drop' AND $ENTRY_ID != ''"; }
keeper_part_ids() { zq "SELECT arrayStringConcat(arraySort(groupArray($ENTRY_ID)), ',') FROM system.zookeeper WHERE path IN ($(zk_child_paths "$Z/$1/parts")) AND $ENTRY_TYPE != 'drop' AND $ENTRY_ID != ''"; }
unproduced()      { zq "SELECT count() FROM system.zookeeper WHERE path IN ($(zk_child_paths "$Z/$1/parts")) AND $ENTRY_TYPE = 'merge' AND $ENTRY_ID = ''"; }
unproduced_names(){ zq "SELECT arrayStringConcat(groupArray(name), ',') FROM system.zookeeper WHERE path IN ($(zk_child_paths "$Z/$1/parts")) AND $ENTRY_TYPE = 'merge' AND $ENTRY_ID = ''"; }
drop_markers()    { zq "SELECT count() FROM system.zookeeper WHERE path IN ($(zk_child_paths "$Z/$1/parts")) AND $ENTRY_TYPE = 'drop'"; }
# 块名（逗号分隔，同一分区 $2）对应的 part_id
ids_of_names()    { zq "SELECT arrayStringConcat(arraySort(groupArray($ENTRY_ID)), ',') FROM system.zookeeper WHERE path = '$Z/$1/parts/$2' AND name IN ($(csv_quote "$3"))"; }
in_dir()          { zq "SELECT count() FROM system.zookeeper WHERE path = '$Z/$1/$2' AND name IN ($(csv_quote "$3"))"; }
outdated_total()  { local n=0 tb; for tb in $TABLES; do n=$((n + $(zk_count "$Z/$tb/outdated"))); done; echo $n; }
condemned_total() { local n=0 tb; for tb in $TABLES; do n=$((n + $(zk_count "$Z/$tb/condemned"))); done; echo $n; }
all_pin_paths()   { local tb ps=(); for tb in $TABLES; do ps+=("$Z/$tb/pins"); done; zk_child_paths "${ps[@]}"; }
pins_of_replica() { zq "SELECT count() FROM system.zookeeper WHERE path IN ($(all_pin_paths)) AND startsWith(name, '$1-')"; }
# 表 $1 已做出来的块里，有多少个没有服务 $2 的占用
unpinned_by() {
    local ids paths
    ids=$(keeper_part_ids "$1"); [ -z "$ids" ] && { echo 0; return; }
    paths=$(echo "$ids" | sed "s#[^,][^,]*#'$Z/$1/pins/&'#g")
    echo $(( $(echo "$ids" | tr ',' '\n' | wc -l) - $(zq "SELECT uniqExact(path) FROM system.zookeeper WHERE path IN ($paths) AND startsWith(name, '$2-')") ))
}

# ---- 服务上的数据 ----
active_parts() { q "$1" "SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.parts WHERE database = currentDatabase() AND table = '$2' AND active"; }
same_count() {  # 等两个服务上表 $1 的行数都等于 $2，最多 ${3:-60} 秒
    local a b
    for _ in $(seq 1 $(( ${3:-60} * 2 ))); do
        a=$(q 1 "SELECT count() FROM $1"); b=$(q 2 "SELECT count() FROM $1")
        [ "$a" = "$2" ] && [ "$b" = "$2" ] && return 0; sleep 0.5
    done; echo "    表 $1：服务1=$(echo "$a" | head -c 200) 服务2=$(echo "$b" | head -c 200) 期望=$2"; return 1; }
wait_count() {  # 服务 $1 上表 $2 的行数等于 $3，最多 $4 秒
    local a
    for _ in $(seq 1 $(( $4 * 2 ))); do a=$(q "$1" "SELECT count() FROM $2"); [ "$a" = "$3" ] && return 0; sleep 0.5; done
    echo "    服务$1 表 $2：$(echo "$a" | head -c 200)，期望 $3"; return 1; }
diag() {  # 表 $1 的诊断
    local i
    echo "    —— 诊断：表 $1 ——"
    echo "      Keeper 条目（块名 类型 part_id 创建者）："
    zq "SELECT name, $ENTRY_TYPE, $ENTRY_ID, extract(value, 'creator: ([^\\n]*)') FROM system.zookeeper WHERE path IN ($(zk_child_paths "$Z/$1/parts")) ORDER BY name" | head -40 | sed 's/^/        /'
    echo "      /outdated $(zk_count "$Z/$1/outdated") 个，/condemned $(zk_count "$Z/$1/condemned") 个，/manifests $(zk_count "$Z/$1/manifests") 个，/block_number=$(zq "SELECT value FROM system.zookeeper WHERE path = '$Z/$1' AND name = 'block_number'")"
    for i in 1 2; do
        echo "      服务$i 活跃块：$(active_parts $i "$1" | head -c 600)"
        echo "      服务$i 正在合并：$(q $i "SELECT groupArray((result_part_name, round(elapsed, 1))) FROM system.merges WHERE table = '$1'" | head -c 300)"
        echo "      服务$i 最近的错误：$(grep -E 'Error|<Warning>' "$T/s$i/server.err.log" 2>/dev/null | grep -F "${TUUID[$1]}" | tail -3 | cut -c1-300)"
    done
}
parts_match_keeper() {  # 两个服务的活跃块集合 = Keeper 里已做出来的块，最多 ${2:-60} 秒
    local k a b
    for _ in $(seq 1 $(( ${2:-60} * 2 ))); do
        k=$(keeper_parts "$1"); a=$(active_parts 1 "$1"); b=$(active_parts 2 "$1")
        [ "$a" = "$k" ] && [ "$b" = "$k" ] && ! is_err "$k" && return 0; sleep 0.5
    done
    echo "    Keeper=$(echo "$k" | head -c 400)"; echo "    服务1=$(echo "$a" | head -c 400)"; echo "    服务2=$(echo "$b" | head -c 400)"
    echo "    Keeper 里还没做出来的合并：$(unproduced "$1") 个"
    return 1; }
wait_no_merges() {  # 两边 system.merges 都空、Keeper 里没有未做出来的合并，最多 $2 秒
    for _ in $(seq 1 "$2"); do
        [ "$(q 1 "SELECT count() FROM system.merges WHERE table = '$1'")" = 0 ] && [ "$(q 2 "SELECT count() FROM system.merges WHERE table = '$1'")" = 0 ] \
            && [ "$(unproduced "$1")" = 0 ] && return 0; sleep 1
    done; return 1; }
dups() { q 1 "SELECT count() FROM (SELECT k FROM $1 GROUP BY k HAVING count() > 1)"; }
pending_records() { find "$T/s$1/shared_merge_tree" -path '*/pending/*' -type f 2>/dev/null | wc -l; }

# ---- S3 对象 ----
man_paths() { local tb out=""; for tb in $TABLES; do out="${out:+$out,}'$Z/$tb/manifests'"; done; echo "$out"; }
# 全部清单里的对象键（清单每行 "object<TAB>键<TAB>字节数"）
MAN_SQL() { echo "SELECT splitByChar('\t', l)[2] AS key FROM (SELECT arrayJoin(arrayFilter(x -> startsWith(x, 'object\t'), splitByChar('\n', value))) AS l FROM system.zookeeper WHERE path IN ($(man_paths)))"; }
S3_SQL="SELECT _path FROM s3(smt_s3, filename = '**', format = 'One')"
s3_objects()      { zq "SELECT count() FROM ($S3_SQL)"; }
man_objects()     { zq "SELECT count() FROM ($(MAN_SQL))"; }
extra_objects()   { zq "SELECT count() FROM ($S3_SQL) WHERE _path NOT IN (SELECT concat('$BUCKET/', key) FROM ($(MAN_SQL)))"; }
missing_objects() { zq "SELECT count() FROM ($(MAN_SQL)) WHERE concat('$BUCKET/', key) NOT IN ($S3_SQL)"; }
# 清单 part_id 列表 $2（表 $1）里的对象有多少个不在 S3 上
missing_objects_of() { zq "SELECT count() FROM (SELECT splitByChar('\t', l)[2] AS key FROM (SELECT arrayJoin(arrayFilter(x -> startsWith(x, 'object\t'), splitByChar('\n', value))) AS l FROM system.zookeeper WHERE path = '$Z/$1/manifests' AND name IN ($(csv_quote "$2")))) WHERE concat('$BUCKET/', key) NOT IN ($S3_SQL)"; }
local_dirs() { ls "$T/s$1/disks/shared/store/111/$UUID/" 2>/dev/null | grep -cvE '^(detached|format_version.txt|tmp_|delete_tmp_)'; }
diagnose_objects() {
    local tb
    echo "    —— 诊断：S3 对象 ——"
    for tb in $TABLES; do echo "      表 $tb：/outdated $(zk_count "$Z/$tb/outdated")，/condemned $(zk_count "$Z/$tb/condemned")，/manifests $(zk_count "$Z/$tb/manifests")"; done
    echo "      S3 上 $(s3_objects) 个，清单里 $(man_objects) 个，不在清单里的 $(extra_objects) 个，例如：$(zq "SELECT groupArray(10)((_path, _size)) FROM s3(smt_s3, filename = '**', format = 'One') WHERE _path NOT IN (SELECT concat('$BUCKET/', key) FROM ($(MAN_SQL)))" | head -c 1200)"
    echo "      本地待定记录：服务1 $(pending_records 1) 个，服务2 $(pending_records 2) 个"
    echo "      负责回收的服务：$(for tb in $TABLES; do echo -n "$tb=$(zq "SELECT value FROM system.zookeeper WHERE path = '$Z/$tb' AND name = 'cleanup_leader'") "; done)"
}
wait_collected() {  # 全部表的 /outdated、/condemned 都清空，最多 $1 秒；返回用了多少秒
    local t0=$(date +%s) o c
    while [ $(( $(date +%s) - t0 )) -lt "$1" ]; do
        o=$(outdated_total); c=$(condemned_total)
        [ "$o" = 0 ] && [ "$c" = 0 ] && { WAITED=$(( $(date +%s) - t0 )); return 0; }
        [ $(( ($(date +%s) - t0) % 60 )) -lt 2 ] && info "等回收：/outdated $o 个，/condemned $c 个（已等 $(( $(date +%s) - t0 )) 秒）"
        sleep 2
    done; WAITED=$1; return 1; }

# ---- 起环境 ----
# 上一次留下的进程（按端口找 PID）先停掉，否则旧 Keeper 带着旧数据继续跑
for port in 9181 9001 9002; do for pid in $(lsof -t -iTCP:$port -sTCP:LISTEN 2>/dev/null); do kill -9 "$pid"; done; done
cleanup() { for f in s1 s2 keeper; do [ -f "$T/$f.pid" ] && kill -9 "$(cat "$T/$f.pid")" 2>/dev/null; done
            for port in 9181 9001 9002; do for pid in $(lsof -t -iTCP:$port -sTCP:LISTEN 2>/dev/null); do kill -9 "$pid"; done; done; }
trap cleanup EXIT
# S3：凭据在构建机的 s3.env（只给本用户读），每次测试用桶里一个新前缀
set -a; . "$CFG/s3.env"; set +a
BUCKET=clickhouse-smt-test
export SMT_S3_ENDPOINT="https://s3.brquant.com:9000/$BUCKET/run-$(date +%Y%m%d-%H%M%S)/"
echo "== S3 前缀：$SMT_S3_ENDPOINT"
rm -rf "$T"; mkdir -p "$T/keeper" "$T/s1" "$T/s2"
"$CH" keeper --config-file="$CFG/keeper.xml" --daemon --pid-file="$T/keeper.pid" >/dev/null 2>&1
for _ in $(seq 1 120); do (exec 3<>/dev/tcp/127.0.0.1/9181) 2>/dev/null && break; sleep 0.5; done
(exec 3<>/dev/tcp/127.0.0.1/9181) 2>/dev/null || { echo "Keeper 没起来"; exit 1; }
start_server 1 && start_server 2 || exit 1
echo "== 版本：$(q 1 'SELECT version()')"
T_START=$(date +%s)

SETTINGS="storage_policy = 'shared', old_parts_lifetime = $OLD_PARTS_LIFETIME, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
ddl() { echo "CREATE TABLE $1 UUID '${TUUID[$1]}' (k UInt64, v String) ENGINE = SharedMergeTree('$Z/$1', '{replica}') $2 ORDER BY k SETTINGS $SETTINGS$3"; }
DDL_T=$(ddl t "" "")
DDL_TF=$(ddl tf "" ", shared_merge_tree_disable_merges_and_mutations_assignment = 1")
DDL_TP=$(ddl tp "PARTITION BY intDiv(k, 1000)" "")

echo "== 1. 建表，两个服务各写入"
r=""; for d in "$DDL_T" "$DDL_TF" "$DDL_TP"; do r="$r$(q 1 "$d")$(q 2 "$d")"; done
[ -z "$r" ] && ok "两个服务建表成功（t、tf、tp）" || bad "建表：$(echo "$r" | head -c 500)"
q 1 "SHOW CREATE TABLE t" | grep -q 'SharedMergeTree' && ok "SHOW CREATE TABLE 显示 SharedMergeTree" || bad "引擎名不对：$(q 1 'SHOW CREATE TABLE t' | head -c 300)"
for i in 1 2 3; do q 1 "INSERT INTO t SELECT number + $((i*1000000)), 's1' FROM numbers(1000)" >/dev/null; done
for i in 1 2; do q 2 "INSERT INTO t SELECT number + $((i*1000000+500000)), 's2' FROM numbers(1000)" >/dev/null; done
same_count t 5000 && ok "两边都看到 5000 行（服务1 写 3 批，服务2 写 2 批）" || { bad "写入后行数不一致"; diag t; }
parts_match_keeper t && ok "两边数据块集合与 Keeper 里已做出来的块一致" || { bad "数据块集合与 Keeper 不一致"; diag t; }

echo "== 2. 服务1 合并（OPTIMIZE FINAL），服务2 看到合并结果"
run_q 1 "OPTIMIZE TABLE t FINAL"; [ "$RC" = 0 ] && [ -z "$OUT" ] && ok "OPTIMIZE 成功" || bad "OPTIMIZE：$(echo "$OUT" | head -c 300)"
same_count t 5000 && ok "合并后两边仍是 5000 行" || bad "合并后行数不对"
parts_match_keeper t && ok "合并后两边数据块集合与 Keeper 一致" || { bad "合并后不一致"; diag t; }
n=$(q 2 "SELECT count() FROM system.parts WHERE table='t' AND active"); [ "$n" = 1 ] && ok "服务2 只剩 1 个活跃数据块" || bad "服务2 活跃数据块数=$n"

echo "== 3. 两边同时持续写入，后台合并同时进行"
a0=$(log_count 1 'Assigned the merge'); b0=$(log_count 2 'Assigned the merge')
( for i in $(seq 1 40); do q 1 "INSERT INTO t SELECT number + $((10000000+i*10000)), 'c1' FROM numbers(500)" >/dev/null; done ) &
( for i in $(seq 1 40); do q 2 "INSERT INTO t SELECT number + $((20000000+i*10000)), 'c2' FROM numbers(500)" >/dev/null; done ) &
wait
same_count t 45000 && ok "并发写入后两边都是 45000 行" || { bad "并发写入后行数不对"; diag t; }
wait_no_merges t 120 || info "120 秒内合并没停下（继续比对）"
parts_match_keeper t 60 && ok "并发写入和合并后两边与 Keeper 一致" || { bad "并发后不一致"; diag t; }
d=$(dups t); [ "$d" = 0 ] && ok "没有重复的行" || bad "有 $d 个重复的键"
info "分配合并：服务1 $(( $(log_count 1 'Assigned the merge') - a0 )) 次，服务2 $(( $(log_count 2 'Assigned the merge') - b0 )) 次"
info "从清单加载别人的块：服务1 $(log_count 1 'from its manifest, it replaces') 次，服务2 $(log_count 2 'from its manifest, it replaces') 次"
info "合并分配冲突（预期会有）：服务1 $(log_count 1 'Cannot assign the merge') 次，服务2 $(log_count 2 'Cannot assign the merge') 次"

echo "== 4. 重启服务2，从 Keeper 恢复"
stop_server 2; q 1 "INSERT INTO t SELECT number + 30000000, 'while_s2_down' FROM numbers(1000)" >/dev/null
start_server 2
same_count t 46000 && ok "服务2 重启后看到 46000 行（含停机期间服务1 写的 1000 行）" || { bad "重启后行数不对"; diag t; }
parts_match_keeper t && ok "重启后与 Keeper 一致" || { bad "重启后不一致"; diag t; }

echo "== 5. 旧数据块回收：过期 -> 待删 -> 删对象（old_parts_lifetime=${OLD_PARTS_LIFETIME} 秒，删对象再等 ${KILL_DELAY} 秒）"
q 1 "OPTIMIZE TABLE t FINAL" >/dev/null
wait_no_merges t 120 || true
t0=$(date +%s)
for _ in $(seq 1 90); do
    [ "$(zk_count "$Z/t/outdated")" = 0 ] && [ "$(local_dirs 1)" -le 3 ] && [ "$(local_dirs 2)" -le 3 ] && break; sleep 1
done
info "用了 $(( $(date +%s) - t0 )) 秒；/outdated $(zk_count "$Z/t/outdated") 个，/condemned $(zk_count "$Z/t/condemned") 个"
[ "$(zk_count "$Z/t/outdated")" = 0 ] && [ "$(zk_count "$Z/t/condemned")" -gt 0 ] && ok "过期块在 90 秒内都进了待删（/outdated 清空，/condemned 有 $(zk_count "$Z/t/condemned") 个）" \
    || { bad "过期块没有进待删：/outdated $(zk_count "$Z/t/outdated") 个，/condemned $(zk_count "$Z/t/condemned") 个；s2 占用 $(pins_of_replica s2) 个"; diagnose_objects; }
[ "$(local_dirs 1)" -le 3 ] && [ "$(local_dirs 2)" -le 3 ] && ok "两边本地元数据里的旧数据块已删除" || bad "本地元数据还剩旧数据块：服务1 $(local_dirs 1) 个，服务2 $(local_dirs 2) 个"
# 待删的对象最早 300 秒后才删（引擎常量），所以这里要等满
info "等待删块的对象被删，最多 $COLLECT_WAIT 秒"
wait_collected $COLLECT_WAIT && ok "待删块的对象在 $WAITED 秒内删完（/condemned 清空）" || { bad "$COLLECT_WAIT 秒内待删没有走完"; diagnose_objects; }
so=$(s3_objects); mo=$(man_objects); ex=$(extra_objects); bound=$((EXTRA_PER_TABLE * 3))
info "活跃数据块：$(active_parts 1 t)"
info "S3 上的对象 $so 个，Keeper 清单里的对象 $mo 个，不在清单里的 $ex 个（上限 $bound）；本地元数据目录：服务1 $(local_dirs 1) 个，服务2 $(local_dirs 2) 个"
[ "$ex" -le "$bound" ] 2>/dev/null && ok "旧数据块的 S3 对象已删除（不在清单里的对象 $ex 个，上限 $bound）" || { bad "S3 上多出 $ex 个不在清单里的对象"; diagnose_objects; }
miss=$(missing_objects); [ "$miss" = 0 ] && ok "Keeper 清单里的对象都在 S3 上" || bad "有 $miss 个清单里的对象在 S3 上找不到"
[ "$(zk_count "$Z/t/manifests")" = "$(keeper_part_ids t | tr ',' '\n' | grep -c .)" ] && ok "清单数 = 已做出来的块数（回收完的块清单也删了）" \
    || bad "清单 $(zk_count "$Z/t/manifests") 个，已做出来的块 $(keeper_part_ids t | tr ',' '\n' | grep -c .) 个"

echo "== 6. 两个服务抢同一次合并：一个服务正在合并时，另一个服务对同一批块的 OPTIMIZE 必须分配失败"
# 每边写 300 万行，合并要跑几秒（读写都在 S3）；不依赖故障点
q 1 "INSERT INTO t SELECT number + 40000000, randomString(60) FROM numbers(3000000)" >/dev/null
q 2 "INSERT INTO t SELECT number + 50000000, randomString(60) FROM numbers(3000000)" >/dev/null
same_count t 6046000 || true
c0=$(( $(log_count 1 'published by another replica') + $(log_count 2 'published by another replica') ))
( q 1 "OPTIMIZE TABLE t FINAL" > "$T/opt1.out" ) &
opt1=$!
merging=""
for _ in $(seq 1 200); do
    for i in 1 2; do [ "$(q $i "SELECT count() FROM system.merges WHERE table = 't'")" != 0 ] && merging=$i && break 2; done
    sleep 0.05
done
if [ -z "$merging" ]; then
    bad "没看到正在进行的合并，测不了抢合并"
else
    other=$((3 - merging))
    run_q $other "OPTIMIZE TABLE t FINAL SETTINGS optimize_throw_if_noop = 1"
    info "服务$merging 正在合并（Keeper 里未做出来的合并：$(unproduced_names t)）；服务$other 的 OPTIMIZE 返回：$(echo "$OUT" | grep -o 'Cannot OPTIMIZE table: [^(]*' | head -1 | head -c 300)"
    echo "$OUT" | grep -q "CANNOT_ASSIGN_OPTIMIZE" && ok "服务$other 分配失败（这批块已被服务$merging 的合并替换）" || bad "服务$other 没有因为分配冲突而失败：$(echo "$OUT" | head -c 300)"
fi
wait $opt1
[ -s "$T/opt1.out" ] && bad "服务1 的 OPTIMIZE 出错：$(head -c 300 "$T/opt1.out")" || ok "服务1 的 OPTIMIZE 成功"
same_count t 6046000 && ok "抢合并之后两边都是 6046000 行" || { bad "抢合并之后行数不对"; diag t; }
t0=$(date +%s)
wait_no_merges t 180 || true
info "等两边合并结束用了 $(( $(date +%s) - t0 )) 秒；服务1 活跃数据块：$(active_parts 1 t)"
info "做完后发现别人已发布、丢掉自己结果的次数：$(( $(log_count 1 'published by another replica') + $(log_count 2 'published by another replica') - c0 ))"
parts_match_keeper t && ok "抢合并之后两边与 Keeper 一致" || { bad "抢合并之后不一致"; diag t; }
c=$(unproduced t); [ "$c" = 0 ] && ok "Keeper 里没有残留的未做出来的合并" || { bad "Keeper 里残留 $c 个未做出来的合并：$(unproduced_names t)"; diag t; date; }

echo "== 7. 别的服务上的慢查询还在读旧数据块时，旧块必须一直被占用、不能进待删"
for b in 0 1 2; do q 1 "INSERT INTO t SELECT number + 70000000 + $b * 10000, 'slow' FROM numbers(10000)" >/dev/null; done
same_count t 6076000 || true
wait_no_merges t 60 || true
parts_match_keeper t || true
slow_names=$(q 2 "SELECT arrayStringConcat(arraySort(groupUniqArray(_part)), ',') FROM t WHERE k >= 70000000")
slow_ids=$(ids_of_names t all "$slow_names")
info "慢查询要读的块：$slow_names（part_id：$slow_ids）"
# 服务2 一个线程按顺序读这 3 万行，每行停 4 毫秒，约 120 秒；查询开始时就定下了要读哪些数据块
( timeout 300 "$CH" client --port 9002 -q "SELECT count(), sum(sleepEachRow(0.004)) FROM t WHERE k >= 70000000 SETTINGS max_threads = 1, max_block_size = 1000, function_sleep_max_microseconds_per_block = 0" > "$T/slow.out" 2>&1 ) &
slow=$!
sleep 2
q 1 "OPTIMIZE TABLE t FINAL" >/dev/null
t_opt=$(date +%s)
info "服务1 已合并掉慢查询正在读的数据块"
checked=""
while kill -0 $slow 2>/dev/null; do
    el=$(( $(date +%s) - t_opt ))
    no=$(in_dir t outdated "$slow_ids"); nc=$(in_dir t condemned "$slow_ids"); np=$(pins_of_replica s2)
    info "慢查询进行中（合并后 $el 秒）：这些块在 /outdated $no 个、/condemned $nc 个；服务2 的占用共 $np 个"
    # 合并后过了 old_parts_lifetime + 20 秒：没有占用的话早该进待删了
    if [ -z "$checked" ] && [ "$el" -ge $((OLD_PARTS_LIFETIME + 20)) ]; then
        checked=1
        n=$(echo "$slow_ids" | tr ',' '\n' | grep -c .)
        pinned=$(zq "SELECT uniqExact(path) FROM system.zookeeper WHERE path IN ($(echo "$slow_ids" | sed "s#[^,][^,]*#'$Z/t/pins/&'#g")) AND startsWith(name, 's2-')")
        mo=$(missing_objects_of t "$slow_ids")
        [ "$n" -gt 0 ] && [ "$no" = "$n" ] && [ "$nc" = 0 ] && [ "$pinned" = "$n" ] && [ "$mo" = 0 ] \
            && ok "查询进行中：慢查询读的 $n 个旧块仍在 /outdated、都有服务2 的占用、对象都在 S3 上" \
            || { bad "查询进行中：旧块 $n 个，在 /outdated $no 个，在 /condemned $nc 个，有服务2 占用 $pinned 个，缺对象 $mo 个"; diagnose_objects; }
    fi
    sleep 10
done
wait $slow
[ -z "$checked" ] && bad "慢查询在合并后 $((OLD_PARTS_LIFETIME + 20)) 秒内就结束了，没测到占用"
r=$(cat "$T/slow.out")
[ "$(echo "$r" | cut -f1)" = 30000 ] && ok "服务2 的慢查询读完了 30000 行" || bad "服务2 的慢查询出错：$(echo "$r" | head -c 300)"
for _ in $(seq 1 90); do [ "$(in_dir t outdated "$slow_ids")" = 0 ] && break; sleep 1; done
no=$(in_dir t outdated "$slow_ids"); nc=$(in_dir t condemned "$slow_ids")
info "查询结束后：这些块在 /outdated $no 个，在 /condemned $nc 个（对象在进待删 ${KILL_DELAY} 秒后删，最后一节核对）"
[ "$no" = 0 ] && ok "慢查询结束后 90 秒内，旧块解除占用、进了待删或已删完" || { bad "慢查询结束后旧块还在 /outdated：$no 个"; diagnose_objects; }

echo "== 8. 提交到一半出故障（官方故障点 smt_commit_*；写入和删分区用 write，合并分配和发布用 merge_mutate）"
LOST='The connection with Keeper was lost during transaction'
base=$(q 1 "SELECT count() FROM t")

# 8a：写入在 Keeper 里提交成功，但服务收到连接断开：按 last_commit 判定为已提交，INSERT 成功返回
l0=$(log_count 1 "$LOST")
q 1 "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op" >/dev/null
run_q 1 "INSERT INTO t SELECT number + 80000000, 'a' FROM numbers(1000)"
[ "$RC" = 0 ] && [ -z "$OUT" ] && [ "$(log_count 1 "$LOST")" -gt "$l0" ] && ok "8a 提交后连接断开，判定为已提交，INSERT 成功返回" \
    || bad "8a INSERT 返回 $RC：$(echo "$OUT" | head -c 200)；日志里断线判定 $(( $(log_count 1 "$LOST") - l0 )) 次"
fp_off smt_commit_write_zk_fail_after_op
same_count t $((base + 1000)) && ok "8a 这批数据两边都看到，只有一份" || { bad "8a 行数不对"; diag t; }
parts_match_keeper t && ok "8a 两边与 Keeper 一致" || { bad "8a 不一致"; diag t; }

# 8b：写入在 Keeper 提交前就断开：判定为没提交（abandoned 写成功），用同一批对象重试，INSERT 成功返回
l0=$(log_count 1 "$LOST")
q 1 "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op" >/dev/null
run_q 1 "INSERT INTO t SELECT number + 81000000, 'b' FROM numbers(1000)"
[ "$RC" = 0 ] && [ -z "$OUT" ] && [ "$(log_count 1 "$LOST")" -gt "$l0" ] && ok "8b 提交前连接断开，判定为没提交后重试，INSERT 成功返回" \
    || bad "8b INSERT 返回 $RC：$(echo "$OUT" | head -c 200)；日志里断线判定 $(( $(log_count 1 "$LOST") - l0 )) 次"
fp_off smt_commit_write_zk_fail_before_op
same_count t $((base + 2000)) && ok "8b 重试后这批数据只有一份" || { bad "8b 行数不对"; diag t; }
[ "$(pending_records 1)" = 0 ] && ok "8a、8b 之后服务1 没有留下待定记录" || bad "服务1 还有 $(pending_records 1) 条待定记录"

# 8c：服务1 连续写入时被 kill -9（第一版没有“Keeper 提交后暂停”的故障点，改成写入中途随机杀；不是精确的位置）
# 每批 1000 行、键范围不同；一批要么全在、要么全不在；返回成功的批必须都在
rm -f "$T/8c.ok"
( for b in $(seq 0 39); do o=$(q 1 "INSERT INTO t SELECT number + $((82000000 + b*10000)), 'c' FROM numbers(1000)") && [ -z "$o" ] && echo $b >> "$T/8c.ok"; done ) &
ins=$!
sleep 1.5
kill9 1; wait $ins
info "kill -9 前返回成功的批：$(grep -c . "$T/8c.ok" 2>/dev/null || echo 0) 批（共 40 批）"
start_server 1 || bad "8c 服务1 重启后表不能查询"
per=$(q 1 "SELECT arrayStringConcat(groupArray(concat(toString(b), ':', toString(c))), ' ') FROM (SELECT intDiv(k - 82000000, 10000) AS b, count() AS c FROM t WHERE k >= 82000000 AND k < 83000000 GROUP BY b ORDER BY b)")
info "重启后每批的行数（批号:行数）：$per"
okb=1
for x in $per; do [ "${x#*:}" = 1000 ] || okb=""; done
for b in $(cat "$T/8c.ok" 2>/dev/null); do echo " $per " | grep -q " $b:1000 " || okb=""; done
[ -s "$T/8c.ok" ] || okb=""
[ -n "$okb" ] && ok "8c 每批要么全在要么全不在，返回成功的批都在" || bad "8c 有半批、丢了返回成功的批，或者 kill 前一批也没写成"
for _ in $(seq 1 60); do [ "$(pending_records 1)" = 0 ] && break; sleep 1; done
[ "$(pending_records 1)" = 0 ] && ok "8c 重启后服务1 的待定记录都判定完了" || bad "8c 服务1 还有 $(pending_records 1) 条待定记录"
n1=$(q 1 "SELECT count() FROM t")
same_count t "$n1" && ok "8c 两边行数一致（$n1）" || { bad "8c 两边行数不一致"; diag t; }
parts_match_keeper t && ok "8c 两边与 Keeper 一致" || { bad "8c 不一致"; diag t; }

# 8d、8e 用表 tf：后台不分配新合并，故障点只会被 OPTIMIZE 的合并用到；t 的合并先停掉，免得后台合并先用掉故障点
q 1 "SYSTEM STOP MERGES t" >/dev/null; q 2 "SYSTEM STOP MERGES t" >/dev/null
fbase=$(q 1 "SELECT count() FROM tf")
add_two_parts() { for b in 0 1; do q 1 "INSERT INTO tf SELECT number + $1 + $b * 10000, 'f' FROM numbers(1000)" >/dev/null; done; fbase=$((fbase + 2000)); same_count tf $fbase >/dev/null || true; parts_match_keeper tf >/dev/null || true; }

# 8d-1：合并分配在 Keeper 里提交成功，服务收到连接断开：判定为已分配，接着做合并
add_two_parts 83000000
l0=$(log_count 1 "$LOST")
q 1 "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op" >/dev/null
run_q 1 "OPTIMIZE TABLE tf FINAL" 120
[ "$RC" = 0 ] && [ -z "$OUT" ] && [ "$(log_count 1 "$LOST")" -gt "$l0" ] && ok "8d-1 合并分配后连接断开，判定为已分配，OPTIMIZE 成功" \
    || bad "8d-1 OPTIMIZE 返回 $RC：$(echo "$OUT" | head -c 200)；断线判定 $(( $(log_count 1 "$LOST") - l0 )) 次"
fp_off smt_commit_merge_mutate_zk_fail_after_op
same_count tf $fbase && ok "8d-1 行数不变" || { bad "8d-1 行数不对"; diag tf; }
parts_match_keeper tf && [ "$(unproduced tf)" = 0 ] && ok "8d-1 两边与 Keeper 一致，没有未做出来的合并" || { bad "8d-1 不一致"; diag tf; }

# 8d-2：合并分配前断开：判定为没分配（abandoned），重试分配
add_two_parts 83100000
l0=$(log_count 1 "$LOST")
q 1 "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_before_op" >/dev/null
run_q 1 "OPTIMIZE TABLE tf FINAL" 120
[ "$RC" = 0 ] && [ -z "$OUT" ] && [ "$(log_count 1 "$LOST")" -gt "$l0" ] && ok "8d-2 合并分配前连接断开，重试后 OPTIMIZE 成功" \
    || bad "8d-2 OPTIMIZE 返回 $RC：$(echo "$OUT" | head -c 200)；断线判定 $(( $(log_count 1 "$LOST") - l0 )) 次"
fp_off smt_commit_merge_mutate_zk_fail_before_op
same_count tf $fbase && parts_match_keeper tf && [ "$(unproduced tf)" = 0 ] && ok "8d-2 行数不变，两边与 Keeper 一致" || { bad "8d-2 不对"; diag tf; }

# 8d-3：合并结果在 Keeper 里发布成功，服务收到连接断开：判定为已发布，结果按清单加载
# 分配和发布用同一个故障点（ONCE），所以先让合并在准备阶段睡 5 秒，看到 Keeper 里有了分配再打开故障点，让它落在发布上
add_two_parts 83200000
l0=$(log_count 1 'was published before the connection with Keeper was lost')
q 1 "SYSTEM ENABLE FAILPOINT smt_merge_task_sleep_in_prepare" >/dev/null
( q 1 "OPTIMIZE TABLE tf FINAL" > "$T/opt8d3.out" ) &
opt=$!
got=""; for _ in $(seq 1 100); do [ "$(unproduced tf)" != 0 ] && got=1 && break; sleep 0.05; done
q 1 "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op" >/dev/null
wait $opt
fp_off smt_commit_merge_mutate_zk_fail_after_op smt_merge_task_sleep_in_prepare
[ -n "$got" ] || info "8d-3 5 秒内没看到 Keeper 里的分配，故障点可能落在了别处"
[ ! -s "$T/opt8d3.out" ] && [ "$(log_count 1 'was published before the connection with Keeper was lost')" -gt "$l0" ] && ok "8d-3 发布后连接断开，判定为已发布，OPTIMIZE 成功" \
    || bad "8d-3 OPTIMIZE：$(head -c 200 "$T/opt8d3.out")；发布后断线 $(( $(log_count 1 'was published before the connection with Keeper was lost') - l0 )) 次"
same_count tf $fbase && ok "8d-3 行数不变" || { bad "8d-3 行数不对"; diag tf; }
parts_match_keeper tf && [ "$(unproduced tf)" = 0 ] && ok "8d-3 两边与 Keeper 一致（服务1 按清单加载了结果）" || { bad "8d-3 不一致"; diag tf; }

# 8e：合并结果在 Keeper 里发布后，服务1 立即被 kill -9（第一版没有“发布后暂停”的故障点，改成轮询到发布就杀；位置不精确）
add_two_parts 84000000
q 1 "SYSTEM ENABLE FAILPOINT smt_merge_task_sleep_in_prepare" >/dev/null
( q 1 "OPTIMIZE TABLE tf FINAL" >/dev/null ) &
opt=$!
m=""; for _ in $(seq 1 100); do m=$(unproduced_names tf); [ -n "$m" ] && ! is_err "$m" && break; m=""; sleep 0.05; done
published=""
if [ -n "$m" ]; then
    for _ in $(seq 1 1200); do
        r=$(zq "SELECT $ENTRY_ID FROM system.zookeeper WHERE path = '$Z/tf/parts/all' AND name = '$m'")
        ! is_err "$r" && published=1 && break
        sleep 0.05
    done
fi
kill9 1; wait $opt
[ -n "$published" ] && info "8e 看到 $m 已发布后立即杀掉服务1" || info "8e 没等到发布（分配：${m:-无}），在合并途中杀掉服务1"
start_server 1 || bad "8e 服务1 重启后表不能查询"
same_count tf $fbase && ok "8e 发布后进程被杀，重启后行数不变" || { bad "8e 行数不对"; diag tf; }
wait_no_merges tf 120 || true
parts_match_keeper tf && [ "$(unproduced tf)" = 0 ] && ok "8e 两边与 Keeper 一致，没有未做出来的合并" || { bad "8e 不一致"; diag tf; }
q 1 "SYSTEM START MERGES t" >/dev/null; q 2 "SYSTEM START MERGES t" >/dev/null
d=$(( $(dups t) + $(dups tf) )); [ "$d" = 0 ] && ok "8 全部故障之后没有重复的行" || bad "有 $d 个重复的键"

echo "== 9. 写入去重（insert_deduplication_token；表 tf）"
fbase=$(q 1 "SELECT count() FROM tf")
dd0=$(( $(log_count 1 'already exists; ignoring it') + $(log_count 2 'already exists; ignoring it') ))
q 1 "INSERT INTO tf SETTINGS insert_deduplication_token = 'tok-a' SELECT number + 90000000, 'a' FROM numbers(100)" >/dev/null
run_q 2 "INSERT INTO tf SETTINGS insert_deduplication_token = 'tok-a' SELECT number + 90000000, 'a' FROM numbers(100)"
same_count tf $((fbase + 100)) && [ "$RC" = 0 ] && ok "同一令牌在两个服务各写一次，只留一份" || { bad "同一令牌写了两份（服务2 返回：$(echo "$OUT" | head -c 200)）"; diag tf; }
q 1 "INSERT INTO tf SETTINGS insert_deduplication_token = 'tok-a' SELECT number + 90000100, 'a2' FROM numbers(100)" >/dev/null
same_count tf $((fbase + 100)) && ok "同一令牌、不同数据：按令牌去重，不写入" || bad "同一令牌的不同数据被写入了"
q 1 "INSERT INTO tf SETTINGS insert_deduplication_token = 'tok-b' SELECT number + 90001000, 'b' FROM numbers(100)" >/dev/null
same_count tf $((fbase + 200)) || bad "令牌 tok-b 的写入行数不对"
run_q 1 "OPTIMIZE TABLE tf FINAL" 120
parts_match_keeper tf && [ "$(q 2 "SELECT count() FROM system.parts WHERE table = 'tf' AND active")" = 1 ] && ok "令牌 tok-a 的原块已被合并（tf 只剩 1 个块）" || { bad "tf 合并后不对：$(echo "$OUT" | head -c 200)"; diag tf; }
q 2 "INSERT INTO tf SETTINGS insert_deduplication_token = 'tok-a' SELECT number + 90000000, 'a' FROM numbers(100)" >/dev/null
same_count tf $((fbase + 200)) && ok "原块被合并之后，同一令牌再写仍然去重" || { bad "原块被合并之后去重失效"; diag tf; }
dd=$(( $(log_count 1 'already exists; ignoring it') + $(log_count 2 'already exists; ignoring it') - dd0 ))
[ "$dd" -ge 3 ] && ok "日志里有 $dd 次去重（期望至少 3 次）" || bad "日志里只有 $dd 次去重（期望至少 3 次）"

echo "== 10. DROP PARTITION 和 TRUNCATE（表 tp，按 intDiv(k, 1000) 分 4 个区）"
q 1 "INSERT INTO tp SELECT number, 'p' FROM numbers(4000) ORDER BY ALL" >/dev/null
same_count tp 4000 || bad "tp 写入后行数不对"
run_q 2 "ALTER TABLE tp DROP PARTITION 1"
[ "$RC" = 0 ] && [ -z "$OUT" ] && ok "服务2 DROP PARTITION 1 成功" || bad "DROP PARTITION：$(echo "$OUT" | head -c 300)"
same_count tp 3000 && ok "两边都看到 3000 行" || { bad "DROP PARTITION 后行数不对"; diag tp; }
[ "$(q 1 "SELECT count() FROM system.parts WHERE table = 'tp' AND active AND partition_id = '1'")" = 0 ] && \
[ "$(zq "SELECT count() FROM system.zookeeper WHERE path = '$Z/tp/parts/1' AND $ENTRY_TYPE != 'drop'")" = 0 ] \
    && ok "服务1 和 Keeper 里分区 1 都没有数据块了" || { bad "分区 1 还有数据块"; diag tp; }
# 原来那次写入里分区 1 的子块和下面这次的内容一样，去重编号相同；删分区时必须把它的去重编号删掉
q 1 "INSERT INTO tp SELECT number, 'p' FROM numbers(1000, 1000) ORDER BY ALL" >/dev/null
same_count tp 4000 && ok "删分区后再写同样的数据，没有被当成重复" || { bad "删分区后同样的数据被去重掉了"; diag tp; }
q 2 "INSERT INTO tp SELECT number, 'p' FROM numbers(1000, 1000) ORDER BY ALL" >/dev/null
same_count tp 4000 && ok "同样的数据第二次写入被去重（说明上一项确实测到了去重编号）" || bad "同样的数据写了两份"
parts_match_keeper tp && ok "删分区后两边与 Keeper 一致" || { bad "删分区后不一致"; diag tp; }
run_q 1 "TRUNCATE TABLE tp"
[ "$RC" = 0 ] && [ -z "$OUT" ] && ok "服务1 TRUNCATE 成功" || bad "TRUNCATE：$(echo "$OUT" | head -c 300)"
same_count tp 0 && [ -z "$(keeper_parts tp)" ] && ok "两边都是 0 行，Keeper 里没有已做出来的块" || { bad "TRUNCATE 后不对"; diag tp; }
q 2 "INSERT INTO tp SELECT number, 'p' FROM numbers(4000) ORDER BY ALL" >/dev/null
same_count tp 4000 && ok "TRUNCATE 后再写同样的 4000 行，没有被当成重复" || { bad "TRUNCATE 后同样的数据被去重掉了"; diag tp; }
parts_match_keeper tp && ok "TRUNCATE 后两边与 Keeper 一致" || { bad "TRUNCATE 后不一致"; diag tp; }
for _ in $(seq 1 60); do [ "$(drop_markers tp)" = 0 ] && break; sleep 1; done
[ "$(drop_markers tp)" = 0 ] && ok "删除标记在两个服务都处理后被清掉" || { bad "60 秒后还有 $(drop_markers tp) 个删除标记"; diag tp; }

echo "== 11. SYSTEM SYNC REPLICA"
n=$(q 1 "SELECT count() FROM t")
q 1 "INSERT INTO t SELECT number + 91000000, 'sync' FROM numbers(1000)" >/dev/null
run_q 2 "SYSTEM SYNC REPLICA t" 120
[ "$RC" = 0 ] && [ -z "$OUT" ] && ok "服务2 SYSTEM SYNC REPLICA t 返回" || bad "SYNC REPLICA 返回 $RC：$(echo "$OUT" | head -c 300)"
r=$(q 2 "SELECT count() FROM t"); [ "$r" = $((n + 1000)) ] && ok "SYNC 返回后服务2 立即看到服务1 刚写的数据" || bad "SYNC 返回后服务2 是 $r 行，期望 $((n + 1000))"
run_q 2 "SYSTEM SYNC REPLICA t LIGHTWEIGHT" 120
[ "$RC" = 0 ] && [ -z "$OUT" ] && ok "SYSTEM SYNC REPLICA t LIGHTWEIGHT 返回" || bad "LIGHTWEIGHT 返回 $RC：$(echo "$OUT" | head -c 300)"
run_q 1 "SYSTEM SYNC REPLICA t PULL" 120
[ "$RC" = 0 ] && [ -z "$OUT" ] && ok "SYSTEM SYNC REPLICA t PULL 返回" || bad "PULL 返回 $RC：$(echo "$OUT" | head -c 300)"

echo "== 12. 第一版不支持的功能返回 NOT_IMPLEMENTED"
n=$(q 1 "SELECT count() FROM t")
for s in "ALTER TABLE t ADD COLUMN x UInt8" \
         "ALTER TABLE t UPDATE v = 'x' WHERE k = 1000000" \
         "ALTER TABLE t DETACH PARTITION tuple()" \
         "SELECT count() FROM t SETTINGS select_sequential_consistency = 1"; do
    run_q 1 "$s"
    [ "$RC" != 0 ] && echo "$OUT" | grep -q NOT_IMPLEMENTED && ok "拒绝：$s" || bad "没有按 NOT_IMPLEMENTED 拒绝：$s -> $(echo "$OUT" | head -c 200)"
done
[ "$(q 1 "SELECT count() FROM t")" = "$n" ] && [ "$(q 1 "SELECT count() FROM system.columns WHERE table = 't' AND name = 'x'")" = 0 ] \
    && ok "被拒绝的语句没有改动表" || bad "被拒绝的语句改动了表"

echo "== 13. 合并分配后、做出来之前服务1 被 kill -9；服务2 之前没加载过来源"
# 服务2 先停：服务1 写的块服务2 从没加载过。服务1 分配合并后立即被杀，合并条目一直没做出来（第四稿 R1）
stop_server 2
# 服务1 上别的表的后台合并先停掉，免得它们用掉准备阶段的睡眠故障点（服务1 被杀后重启自然恢复）
q 1 "SYSTEM STOP MERGES t" >/dev/null; q 1 "SYSTEM STOP MERGES tp" >/dev/null
fbase=$(q 1 "SELECT count() FROM tf")
for b in 0 1; do q 1 "INSERT INTO tf SELECT number + 92000000 + $b * 10000, 'k' FROM numbers(1000)" >/dev/null; done
fbase=$((fbase + 2000))
q 1 "SYSTEM ENABLE FAILPOINT smt_merge_task_sleep_in_prepare" >/dev/null
( q 1 "OPTIMIZE TABLE tf FINAL" >/dev/null ) &
opt=$!
m=""; for _ in $(seq 1 100); do m=$(unproduced_names tf); [ -n "$m" ] && ! is_err "$m" && break; m=""; sleep 0.05; done
kill9 1; wait $opt
KS=2
[ -n "$m" ] && ok "服务1 在合并 $m 分配后、做出来之前被杀" || bad "5 秒内没看到 Keeper 里的合并分配，后面几项测的不是这个场景"
start_server 2 || bad "服务2 启动后表不能查询"
wait_count 2 tf $fbase 120 && ok "服务2 按来源的清单加载，看到全部 $fbase 行（不等接管）" || { bad "服务2 行数不全"; diag tf; }
run_q 2 "SYSTEM SYNC REPLICA tf LIGHTWEIGHT" 120
[ "$RC" = 0 ] && [ -z "$OUT" ] && ok "服务2 SYSTEM SYNC REPLICA tf LIGHTWEIGHT 返回（来源都已加载，不等合并结果）" || bad "LIGHTWEIGHT 返回 $RC：$(echo "$OUT" | head -c 300)"
info "Keeper 里未做出来的合并：$(unproduced_names tf)"
# 服务1 的会话超时（keeper.xml 30 秒）后，它的 is_active 和全部占用都必须消失
for _ in $(seq 1 90); do [ "$(zq "SELECT count() FROM system.zookeeper WHERE path = '$Z/tf/replicas/s1' AND name = 'is_active'")" = 0 ] && break; sleep 1; done
[ "$(zq "SELECT count() FROM system.zookeeper WHERE path = '$Z/tf/replicas/s1' AND name = 'is_active'")" = 0 ] || bad "90 秒后服务1 的 is_active 还在"
p=$(pins_of_replica s1); [ "$p" = 0 ] && ok "服务1 会话超时后，Keeper 里没有它的占用" || bad "服务1 会话超时后还剩 $p 个占用"
t0=$(date +%s)
for _ in $(seq 1 120); do [ "$(unproduced tf)" = 0 ] && break; sleep 1; done
[ "$(unproduced tf)" = 0 ] && info "服务2 接管并做完了合并（服务1 会话过期后 $(( $(date +%s) - t0 )) 秒内）" || info "120 秒内服务2 没接管（不计失败），交给服务1 重启后自己续做"
KS=1
start_server 1 || bad "服务1 重启后表不能查询"
same_count tf $fbase 120 && ok "服务1 重启后两边都是 $fbase 行" || { bad "服务1 重启后行数不对"; diag tf; }
wait_no_merges tf 180 && ok "未做出来的合并最终被做完（接管或服务1 续做）" || { bad "180 秒后还有未做出来的合并：$(unproduced_names tf)"; diag tf; }
parts_match_keeper tf && ok "两边与 Keeper 一致" || { bad "不一致"; diag tf; }
info "日志：服务1 续做 $(log_count 1 'Resuming the merge into') 次，服务2 接管 $(log_count 2 'Taking over the merge into') 次"
d=$(dups tf); [ "$d" = 0 ] && ok "没有重复的行" || bad "有 $d 个重复的键"

echo "== 14. 最后核对 Keeper 和 S3"
for tb in $TABLES; do wait_no_merges $tb 120 || true; done
mm=""; for tb in $TABLES; do parts_match_keeper $tb >/dev/null || mm="$mm $tb"; done
[ -z "$mm" ] && ok "全部表两边与 Keeper 一致" || { bad "不一致的表：$mm"; for tb in $mm; do diag $tb; done; }
up=""; for tb in $TABLES; do for r in s1 s2; do u=$(unpinned_by $tb $r); [ "$u" = 0 ] || up="$up $tb/$r:$u"; done; done
[ -z "$up" ] && ok "每个已做出来的块都有两个服务的占用" || bad "缺占用（表/服务:块数）：$up"
info "等全部过期块走完回收，最多 $COLLECT_WAIT 秒"
wait_collected $COLLECT_WAIT && ok "全部表的 /outdated、/condemned 在 $WAITED 秒内清空" || { bad "$COLLECT_WAIT 秒内回收没走完"; diagnose_objects; }
mf=""; for tb in $TABLES; do
    a=$(zk_children "$Z/$tb/manifests" | tr ',' '\n' | LC_ALL=C sort | paste -sd, -); b=$(keeper_part_ids $tb | tr ',' '\n' | LC_ALL=C sort | paste -sd, -)
    [ "$a" = "$b" ] || mf="$mf $tb(清单 $(echo "$a" | tr ',' '\n' | grep -c .) 个，块 $(echo "$b" | tr ',' '\n' | grep -c .) 个)"
done
[ -z "$mf" ] && ok "每张表的清单正好是已做出来的块的 part_id" || bad "清单和块对不上：$mf"
miss=$(missing_objects); [ "$miss" = 0 ] && ok "每个清单里的每个对象都在 S3 上" || { bad "有 $miss 个清单里的对象在 S3 上找不到"; diagnose_objects; }
so=$(s3_objects); mo=$(man_objects); ex=$(extra_objects); bound=$((EXTRA_PER_TABLE * 3 + EXTRA_AFTER_KILLS))
info "S3 上 $so 个对象，清单里 $mo 个，不在清单里的 $ex 个（上限 $bound：每表 $EXTRA_PER_TABLE 个 + kill -9 留下的孤儿 $EXTRA_AFTER_KILLS 个）"
[ "$ex" -le "$bound" ] 2>/dev/null && ok "不在清单里的 S3 对象有界（$ex 个）" || { bad "不在清单里的 S3 对象 $ex 个，超过 $bound"; diagnose_objects; }
[ "$ex" -gt $((EXTRA_PER_TABLE * 3)) ] 2>/dev/null && diagnose_objects
[ "$(pending_records 1)" = 0 ] && [ "$(pending_records 2)" = 0 ] && ok "两边都没有待定记录" || bad "待定记录：服务1 $(pending_records 1) 条，服务2 $(pending_records 2) 条"
stop_server 2
for _ in $(seq 1 60); do [ "$(pins_of_replica s2)" = 0 ] && break; sleep 1; done
p=$(pins_of_replica s2); a=$(zq "SELECT count() FROM system.zookeeper WHERE path = '$Z/t/replicas/s2' AND name = 'is_active'")
[ "$p" = 0 ] && [ "$a" = 0 ] && ok "服务2 正常停止后，Keeper 里没有它的占用和 is_active" || bad "服务2 停止后还剩 $p 个占用、is_active $a 个"

echo "== 15. 变体引擎（乙线 V1）：每个变体两个服务各写入、OPTIMIZE FINAL，结果符合该引擎的合并语义且两边相同"
# 查 Keeper 一律用 path = '…'（每个分区一条），不用 path IN (…)
start_server 2 || bad "服务2 重启后表不能查询"
declare -A VUUID=(
    [vs]=11111111-2222-3333-4444-888888888801 [va]=11111111-2222-3333-4444-888888888802
    [vc]=11111111-2222-3333-4444-888888888803 [vv]=11111111-2222-3333-4444-888888888804
    [vo]=11111111-2222-3333-4444-888888888805 [vg]=11111111-2222-3333-4444-888888888806
)
# 后台不分配合并（同表 tf），合并前的行数是确定的；合并只由 OPTIMIZE FINAL 分配
VSETTINGS="$SETTINGS, shared_merge_tree_disable_merges_and_mutations_assignment = 1"
vddl() { echo "CREATE TABLE $1 UUID '${VUUID[$1]}' ($2) ENGINE = $3 ORDER BY $4 SETTINGS $VSETTINGS"; }
# 表 $1 在分区 $2 里已做出来的块（Keeper）
vkeeper_parts() { zq "SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.zookeeper WHERE path = '$Z/$1/parts/$2' AND $ENTRY_TYPE != 'drop' AND $ENTRY_ID != ''"; }
vparts_match() {  # 两个服务的活跃块 = Keeper 里分区 all 已做出来的块，最多 60 秒
    local k a b
    for _ in $(seq 1 120); do
        k=$(vkeeper_parts "$1" all); a=$(active_parts 1 "$1"); b=$(active_parts 2 "$1")
        [ -n "$k" ] && [ "$a" = "$k" ] && [ "$b" = "$k" ] && ! is_err "$k" && return 0; sleep 0.5
    done
    echo "    Keeper=$(echo "$k" | head -c 300) 服务1=$(echo "$a" | head -c 300) 服务2=$(echo "$b" | head -c 300)"; return 1; }
csvq() { q "$1" "$2 FORMAT CSV" | paste -sd';' -; }
# 表 $1：等两边行数都是 $2；服务 $3 OPTIMIZE FINAL；两边与 Keeper 一致且只剩 1 个块；
# 两边查询 $4 的结果相同，并等于期望查询 $5 的结果
vcheck() {
    local tb=$1 rows=$2 on=$3 sel=$4 exp=$5 r1 r2 e
    same_count "$tb" "$rows" || { bad "$tb 写入后行数不对"; return; }
    run_q "$on" "OPTIMIZE TABLE $tb FINAL" 120
    [ "$RC" = 0 ] && [ -z "$OUT" ] && ok "$tb 服务$on OPTIMIZE FINAL 成功" || bad "$tb OPTIMIZE：$(echo "$OUT" | head -c 300)"
    vparts_match "$tb" && [ "$(q 1 "SELECT count() FROM system.parts WHERE table = '$tb' AND active")" = 1 ] \
        && [ "$(q 2 "SELECT count() FROM system.parts WHERE table = '$tb' AND active")" = 1 ] \
        && ok "$tb 两边与 Keeper 一致，只剩 1 个块" || { bad "$tb 合并后与 Keeper 不一致或不止 1 个块"; diag "$tb"; }
    r1=$(csvq 1 "$sel"); r2=$(csvq 2 "$sel"); e=$(csvq 1 "$exp")
    [ "$r1" = "$r2" ] && ok "$tb 两边合并后的内容相同" || { bad "$tb 两边内容不同"; info "服务1=$(echo "$r1" | head -c 300)"; info "服务2=$(echo "$r2" | head -c 300)"; }
    [ "$r1" = "$e" ] && ! is_err "$e" && ok "$tb 合并结果符合引擎语义" || { bad "$tb 合并结果不对"; info "实际=$(echo "$r1" | head -c 400)"; info "期望=$(echo "$e" | head -c 400)"; }
}
VDDL=(
    "$(vddl vs "k UInt64, a UInt64, b UInt64" "SharedSummingMergeTree('$Z/vs', '{replica}', (a))" k)"
    "$(vddl va "k UInt64, s AggregateFunction(sum, UInt64), u AggregateFunction(uniqExact, UInt64)" "SharedAggregatingMergeTree('$Z/va', '{replica}')" k)"
    "$(vddl vc "k UInt64, v UInt64, sign Int8" "SharedCollapsingMergeTree('$Z/vc', '{replica}', sign)" k)"
    "$(vddl vv "k UInt64, v UInt64, sign Int8, ver UInt32" "SharedVersionedCollapsingMergeTree('$Z/vv', '{replica}', sign, ver)" k)"
    "$(vddl vo "k UInt64, a Nullable(UInt64), b Nullable(String)" "SharedCoalescingMergeTree('$Z/vo', '{replica}')" k)"
    "$(vddl vg "Path String, Time DateTime('UTC'), Value Float64, Version UInt32" "SharedGraphiteMergeTree('$Z/vg', '{replica}', 'graphite_rollup')" "(Path, Time)")"
)
r=""; for d in "${VDDL[@]}"; do r="$r$(q 1 "$d")$(q 2 "$d")"; done
[ -z "$r" ] && ok "两个服务建 6 张变体表成功" || bad "建变体表：$(echo "$r" | head -c 500)"
for e in vs:SharedSummingMergeTree va:SharedAggregatingMergeTree vc:SharedCollapsingMergeTree vv:SharedVersionedCollapsingMergeTree vo:SharedCoalescingMergeTree vg:SharedGraphiteMergeTree; do
    n=$(q 2 "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = '${e%%:*}'")
    [ "$n" = "${e#*:}" ] || bad "表 ${e%%:*} 的引擎名是 $(echo "$n" | head -c 200)，期望 ${e#*:}"
done

# Summing：只求和列 a；服务1 每键 10 行 a=1，服务2 每键 5 行 a=2 -> 每键 a=20
q 1 "INSERT INTO vs SELECT number % 10, 1, 10 FROM numbers(100)" >/dev/null
q 2 "INSERT INTO vs SELECT number % 10, 2, 20 FROM numbers(50)" >/dev/null
vcheck vs 150 1 "SELECT k, a FROM vs ORDER BY k" "SELECT number, 20 FROM numbers(10)"
# 求和列不同的同路径建表必须被拒，且不登记服务
run_q 2 "CREATE TABLE vs_bad (k UInt64, a UInt64, b UInt64) ENGINE = SharedSummingMergeTree('$Z/vs', 's2b', (b)) ORDER BY k SETTINGS $VSETTINGS"
[ "$RC" != 0 ] && echo "$OUT" | grep -q INCOMPATIBLE_COLUMNS && [ "$(zq "SELECT count() FROM system.zookeeper WHERE path = '$Z/vs/replicas' AND name = 's2b'")" = 0 ] \
    && ok "求和列不同的同路径建表被拒（INCOMPATIBLE_COLUMNS），没有登记服务 s2b" || bad "求和列不同的建表没被拒或登记了：$(echo "$OUT" | head -c 300)"

# Aggregating：服务1 写 0..99 的状态，服务2 写 100..199 的状态 -> 每键 sum、uniqExact 合在一起
q 1 "INSERT INTO va SELECT number % 10, sumState(number), uniqExactState(number) FROM numbers(100) GROUP BY 1" >/dev/null
q 2 "INSERT INTO va SELECT number % 10, sumState(number), uniqExactState(number) FROM numbers(100, 100) GROUP BY 1" >/dev/null
vcheck va 20 2 "SELECT k, finalizeAggregation(s), finalizeAggregation(u) FROM va ORDER BY k" \
    "SELECT number % 10 AS k, sum(number), uniqExact(number) FROM numbers(200) GROUP BY k ORDER BY k"

# Collapsing：服务1 写 10 个键 v=1；服务2 对键 0..4 写取消行和新状态 v=2
q 1 "INSERT INTO vc SELECT number, 1, 1 FROM numbers(10)" >/dev/null
q 2 "INSERT INTO vc SELECT number, 1, -1 FROM numbers(5)" >/dev/null
q 2 "INSERT INTO vc SELECT number, 2, 1 FROM numbers(5)" >/dev/null
vcheck vc 20 1 "SELECT k, v, sign FROM vc ORDER BY k" "SELECT number, if(number < 5, 2, 1), 1 FROM numbers(10)"

# VersionedCollapsing：乱序写入——服务2 先写版本 2 的新状态，服务1 再写版本 1，服务2 最后写版本 1 的取消行
q 2 "INSERT INTO vv SELECT number, 2, 1, 2 FROM numbers(5)" >/dev/null
q 1 "INSERT INTO vv SELECT number, 1, 1, 1 FROM numbers(10)" >/dev/null
q 2 "INSERT INTO vv SELECT number, 1, -1, 1 FROM numbers(5)" >/dev/null
vcheck vv 20 2 "SELECT k, v, sign, ver FROM vv ORDER BY k" "SELECT number, if(number < 5, 2, 1), 1, if(number < 5, 2, 1) FROM numbers(10)"

# Coalescing：每列取最新的非 NULL 值；服务1 写 a，服务2 写 b，服务1 再改键 0..4 的 a
q 1 "INSERT INTO vo SELECT number, number, NULL FROM numbers(10)" >/dev/null
q 2 "INSERT INTO vo SELECT number, NULL, concat('x', toString(number)) FROM numbers(10)" >/dev/null
q 1 "INSERT INTO vo SELECT number, 100 + number, NULL FROM numbers(5)" >/dev/null
vcheck vo 25 1 "SELECT k, a, b FROM vo ORDER BY k" "SELECT number, if(number < 5, 100 + number, number), concat('x', toString(number)) FROM numbers(10)"

# Graphite：配置 graphite_rollup 按 60 秒精度求和；服务1 写第 0..59 秒值 1，服务2 写第 30..89 秒值 2
# -> 每个指标第 0 分钟 60 + 30*2 = 120，第 1 分钟 30*2 = 60（按合并时间算年龄，合并只做一次）
q 1 "INSERT INTO vg SELECT arrayJoin(['m1', 'm2']), toDateTime('2026-01-01 00:00:00', 'UTC') + number, 1, 1 FROM numbers(60)" >/dev/null
q 2 "INSERT INTO vg SELECT arrayJoin(['m1', 'm2']), toDateTime('2026-01-01 00:00:30', 'UTC') + number, 2, 2 FROM numbers(60)" >/dev/null
vcheck vg 240 2 "SELECT Path, Time, Value FROM vg ORDER BY Path, Time" \
    "SELECT p, toDateTime('2026-01-01 00:00:00', 'UTC') + m * 60, if(m = 0, 120, 60) FROM (SELECT arrayJoin(['m1', 'm2']) AS p, arrayJoin([0, 1]) AS m) ORDER BY p, m"
stop_server 2

echo
echo "== 用时 $(( ($(date +%s) - T_START) / 60 )) 分钟"
echo "== 结果：通过 $pass 项，失败 $fail 项"
stop_server 1
exit $fail
