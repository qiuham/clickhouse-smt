#!/bin/bash
# SharedMergeTree 原型验收：1 个 Keeper + 2 个服务，表数据放在同一个共享目录。
# 用法：prototype_test.sh <clickhouse 二进制路径>
set -u
CH=${1:-/work/build/programs/clickhouse}
T=/work/test
CFG=/work/test-config
UUID=11111111-2222-3333-4444-555555555555
pass=0; fail=0
ok()   { echo "  [通过] $*"; pass=$((pass+1)); }
bad()  { echo "  [失败] $*"; fail=$((fail+1)); }
q()    { "$CH" client --port "900$1" -q "$2" 2>&1; }
wait_port() { for _ in $(seq 1 120); do "$CH" client --port "$1" -q "SELECT 1" >/dev/null 2>&1 && return 0; sleep 0.5; done; echo "服务 $1 没起来"; return 1; }
start_server() { "$CH" server --config-file="$CFG/server$1.xml" --daemon --pid-file="$T/s$1.pid" >/dev/null 2>&1; wait_port "900$1"; }
stop_server()  { kill "$(cat "$T/s$1.pid")" 2>/dev/null; for _ in $(seq 1 60); do kill -0 "$(cat "$T/s$1.pid")" 2>/dev/null || return 0; sleep 0.5; done; }
same_count() {  # 等两个服务的行数都等于 $1
    for _ in $(seq 1 60); do
        a=$(q 1 "SELECT count() FROM t"); b=$(q 2 "SELECT count() FROM t")
        [ "$a" = "$1" ] && [ "$b" = "$1" ] && return 0; sleep 0.5
    done; echo "    服务1=$a 服务2=$b 期望=$1"; return 1; }
parts_match_keeper() {  # 两个服务的活跃数据块集合 = Keeper /parts
    k=$(q 1 "SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.zookeeper WHERE path = '/clickhouse/tables/t/parts'")
    for _ in $(seq 1 60); do
        a=$(q 1 "SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.parts WHERE table='t' AND active")
        b=$(q 2 "SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.parts WHERE table='t' AND active")
        [ "$a" = "$k" ] && [ "$b" = "$k" ] && return 0; sleep 0.5
        k=$(q 1 "SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.zookeeper WHERE path = '/clickhouse/tables/t/parts'")
    done; echo "    Keeper=$k"; echo "    服务1=$a"; echo "    服务2=$b"; return 1; }

rm -rf "$T"; mkdir -p "$T/keeper" "$T/s1" "$T/s2" "$T/shared"
"$CH" keeper --config-file="$CFG/keeper.xml" --daemon --pid-file="$T/keeper.pid" >/dev/null 2>&1
sleep 2; start_server 1 && start_server 2 || exit 1
echo "== 版本：$(q 1 'SELECT version()')"

DDL="CREATE TABLE t UUID '$UUID' (k UInt64, v String) ENGINE = SharedMergeTree('/clickhouse/tables/t', '{replica}') ORDER BY k SETTINGS storage_policy = 'shared', old_parts_lifetime = 10"
echo "== 1. 建表，两个服务各写入"
r1=$(q 1 "$DDL"); r2=$(q 2 "$DDL"); [ -z "$r1$r2" ] && ok "两个服务建表成功" || bad "建表：$r1 $r2"
q 1 "SHOW CREATE TABLE t" | grep -q 'SharedMergeTree' && ok "SHOW CREATE TABLE 显示 SharedMergeTree" || bad "引擎名不对"
for i in 1 2 3; do q 1 "INSERT INTO t SELECT number + $((i*1000000)), 's1' FROM numbers(1000)" >/dev/null; done
for i in 1 2; do q 2 "INSERT INTO t SELECT number + $((i*1000000+500000)), 's2' FROM numbers(1000)" >/dev/null; done
same_count 5000 && ok "两边都看到 5000 行（服务1 写 3 批，服务2 写 2 批）" || bad "写入后行数不一致"
parts_match_keeper && ok "两边数据块集合与 Keeper 清单一致" || bad "数据块集合与 Keeper 不一致"

echo "== 2. 服务1 合并（OPTIMIZE FINAL），服务2 看到合并结果"
r=$(q 1 "OPTIMIZE TABLE t FINAL"); [ -z "$r" ] && ok "OPTIMIZE 成功" || bad "OPTIMIZE：$r"
same_count 5000 && ok "合并后两边仍是 5000 行" || bad "合并后行数不对"
parts_match_keeper && ok "合并后两边数据块集合与 Keeper 一致" || bad "合并后不一致"
n=$(q 2 "SELECT count() FROM system.parts WHERE table='t' AND active"); [ "$n" = 1 ] && ok "服务2 只剩 1 个活跃数据块" || bad "服务2 活跃数据块数=$n"

echo "== 3. 两边同时持续写入，后台合并同时进行"
( for i in $(seq 1 40); do q 1 "INSERT INTO t SELECT number + $((10000000+i*10000)), 'c1' FROM numbers(500)" >/dev/null; done ) &
( for i in $(seq 1 40); do q 2 "INSERT INTO t SELECT number + $((20000000+i*10000)), 'c2' FROM numbers(500)" >/dev/null; done ) &
wait
same_count 45000 && ok "并发写入后两边都是 45000 行" || bad "并发写入后行数不对"
sleep 5; parts_match_keeper && ok "并发写入和合并后两边与 Keeper 一致" || bad "并发后不一致"
d=$(q 1 "SELECT count() FROM (SELECT k FROM t GROUP BY k HAVING count() > 1)"); [ "$d" = 0 ] && ok "没有重复的行" || bad "有 $d 个重复的键"
m1=$(grep -c 'Loaded part' "$T/s1/server.log"); m2=$(grep -c 'Loaded part' "$T/s2/server.log")
echo "    服务1 从共享目录加载别人的数据块 $m1 次，服务2 $m2 次"
c1=$(grep -c 'Cannot claim the merge' "$T/s1/server.log"); c2=$(grep -c 'Cannot claim the merge' "$T/s2/server.log"); echo "    合并领取被拒（预期会有）：服务1 $c1 次，服务2 $c2 次"

echo "== 4. 重启服务2，从 Keeper 恢复"
stop_server 2; q 1 "INSERT INTO t SELECT number + 30000000, 'while_s2_down' FROM numbers(1000)" >/dev/null
start_server 2
same_count 46000 && ok "服务2 重启后看到 46000 行（含停机期间服务1 写的 1000 行）" || bad "重启后行数不对"
parts_match_keeper && ok "重启后与 Keeper 一致" || bad "重启后不一致"

echo "== 5. 旧数据块文件由提交合并的服务删除（old_parts_lifetime=10 秒）"
q 1 "OPTIMIZE TABLE t FINAL" >/dev/null; sleep 25
q 1 "SYSTEM START MERGES t" >/dev/null
active=$(q 1 "SELECT groupArray(name) FROM system.parts WHERE table='t' AND active")
dirs=$(ls "$T/shared/store/111/$UUID/" | grep -vE '^(detached|format_version.txt|tmp_|delete_tmp_)' | sort | tr '\n' ' ')
echo "    活跃数据块：$active"; echo "    共享目录里的数据块目录：$dirs"
nd=$(ls "$T/shared/store/111/$UUID/" | grep -cvE '^(detached|format_version.txt)')
[ "$nd" -le 3 ] && ok "旧数据块目录已删除（剩 $nd 个目录）" || bad "共享目录还剩 $nd 个目录"
rem=$(q 1 "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/t/removed'"); echo "    Keeper /removed 里还有 $rem 条"

echo
echo "== 结果：通过 $pass 项，失败 $fail 项"
stop_server 1; stop_server 2; kill "$(cat "$T/keeper.pid")" 2>/dev/null
exit $fail
