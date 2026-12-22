#!/bin/bash
# Step 13 D: the 8 SharedMergeTree variants. Each one is created on both replicas (same UUID), written, merged with
# OPTIMIZE FINAL, read identically on both replicas, keeps its merging parameters, and survives a restart.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper

# A graphite_rollup section so the SharedGraphiteMergeTree variant can be created.
CFG13=$T/cfg13; rm -rf $CFG13; mkdir -p $CFG13; cp $CFG/*.xml $CFG13/
sed -i 's#</clickhouse>#<graphite_rollup><default><function>sum</function></default></graphite_rollup></clickhouse>#' $CFG13/server1.xml $CFG13/server2.xml
CFG=$CFG13
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"

S="SETTINGS async_insert = 0"
NOBG="max_bytes_to_merge_at_max_space_in_pool = 1, merge_selecting_sleep_ms = 300"
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"

n=0
mk() {  # mk <table> <columns> <engine-with-args> [extra settings] [order-by]
    n=$((n+1)); local u; u=$(printf "16161616-0000-4000-8000-%012d" $n)
    local cols=$2 eng=$3 st=${4:-""} ob=${5:-"k"}
    [ -n "$st" ] && st="$st, "
    q1 "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = $eng ORDER BY $ob SETTINGS ${st}$NOBG"
    q2 "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = $eng ORDER BY $ob SETTINGS ${st}$NOBG"
    Z="/clickhouse/tables/$u/default"
}
active() { q1 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.parts WHERE database = 'd' AND table = '$1' AND active ORDER BY name)"; }
active2() { q2 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.parts WHERE database = 'd' AND table = '$1' AND active ORDER BY name)"; }
ef() { q1 "SELECT engine_full FROM system.tables WHERE database = 'd' AND name = '$1'"; }
sameparts() {  # $1 = table: waits until s2 sees the same active parts as s1
    local a1; a1=$(active "$1")
    wait_eq 9602 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.parts WHERE database = 'd' AND table = '$1' AND active ORDER BY name)" "$a1" 60 >/dev/null
    [ "$(active2 "$1")" = "$a1" ] && echo 1 || echo 0
}
opt() { q1 "OPTIMIZE TABLE d.$1 FINAL"; }

echo "== 1. SharedMergeTree (base)"
mk base "(k UInt64, v String)" "SharedMergeTree"
q1 "INSERT INTO d.base $S VALUES (1, 'a'), (2, 'b')"
opt base
check "base engine" "SharedMergeTree" "$(q1 "SELECT engine FROM system.tables WHERE database = 'd' AND name = 'base'")"
check "base one active part after OPTIMIZE" "1" "$(q1 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'base' AND active")"
check "base both replicas see the same part" "1" "$(sameparts base)"
check "base rows on s2" "2" "$(q2 "SELECT count() FROM d.base")"

echo "== 2. SharedCollapsingMergeTree(sign)"
mk coll "(k UInt64, sign Int8)" "SharedCollapsingMergeTree(sign)"
q1 "INSERT INTO d.coll $S VALUES (1, 1), (1, -1), (2, 1)"
opt coll
check "coll engine + sign param" "1" "$(echo "$(ef coll)" | grep -q 'SharedCollapsingMergeTree.*sign' && echo 1 || echo 0)"
check "coll collapsed rows" "1" "$(q1 "SELECT count() FROM d.coll")"
check "coll surviving sign" "1" "$(q1 "SELECT sum(sign) FROM d.coll")"
check "coll both replicas see the same part" "1" "$(sameparts coll)"

echo "== 3. SharedReplacingMergeTree(ver, is_deleted)"
mk repl "(k UInt64, ver UInt64, is_deleted UInt8, v String)" "SharedReplacingMergeTree(ver, is_deleted)"
q1 "INSERT INTO d.repl $S VALUES (1, 1, 0, 'a'), (1, 2, 1, 'b'), (2, 1, 0, 'x'), (2, 2, 0, 'y')"
opt repl
check "repl engine + ver/is_deleted params" "1" "$(echo "$(ef repl)" | grep -q 'SharedReplacingMergeTree.*ver.*is_deleted' && echo 1 || echo 0)"
check "repl keeps the newest version per key" "y" "$(q1 "SELECT v FROM d.repl WHERE k = 2")"
check "repl count" "2" "$(q1 "SELECT count() FROM d.repl")"
check "repl is_deleted flag preserved" "1" "$(q1 "SELECT is_deleted FROM d.repl WHERE k = 1")"
check "repl both replicas see the same part" "1" "$(sameparts repl)"

echo "== 4. SharedAggregatingMergeTree"
mk agg "(k UInt64, v AggregateFunction(sum, UInt64))" "SharedAggregatingMergeTree"
q1 "INSERT INTO d.agg $S SELECT 1, sumState(toUInt64(10))"
q1 "INSERT INTO d.agg $S SELECT 1, sumState(toUInt64(20))"
opt agg
check "agg engine" "SharedAggregatingMergeTree" "$(q1 "SELECT engine FROM system.tables WHERE database = 'd' AND name = 'agg'")"
check "agg merged sum" "30" "$(q1 "SELECT sumMerge(v) FROM d.agg")"
check "agg both replicas see the same part" "1" "$(sameparts agg)"

echo "== 5. SharedSummingMergeTree(v)"
mk sum "(k UInt64, v UInt64)" "SharedSummingMergeTree(v)"
q1 "INSERT INTO d.sum $S VALUES (1, 10), (1, 20), (2, 5)"
opt sum
check "sum engine + column param" "1" "$(echo "$(ef sum)" | grep -q 'SharedSummingMergeTree.*v' && echo 1 || echo 0)"
check "sum summed rows" "30" "$(q1 "SELECT v FROM d.sum WHERE k = 1")"
check "sum untouched key" "5" "$(q1 "SELECT v FROM d.sum WHERE k = 2")"
check "sum both replicas see the same part" "1" "$(sameparts sum)"

echo "== 6. SharedCoalescingMergeTree(v)"
mk coal "(k UInt64, v String)" "SharedCoalescingMergeTree(v)"
q1 "INSERT INTO d.coal $S VALUES (1, 'a'), (1, 'b'), (2, 'x')"
opt coal
check "coal engine + column param" "1" "$(echo "$(ef coal)" | grep -q 'SharedCoalescingMergeTree.*v' && echo 1 || echo 0)"
check "coal keeps the last value" "b" "$(q1 "SELECT v FROM d.coal WHERE k = 1")"
check "coal untouched key" "x" "$(q1 "SELECT v FROM d.coal WHERE k = 2")"
check "coal both replicas see the same part" "1" "$(sameparts coal)"

echo "== 7. SharedGraphiteMergeTree(config_section)"
mk gr "(Path String, Value Float64, Time UInt32, Timestamp UInt32)" "SharedGraphiteMergeTree('graphite_rollup')" "" "(Path, Time)"
q1 "INSERT INTO d.gr $S VALUES ('a', 1.5, 0, 1)"
opt gr
check "gr engine + config_section param" "1" "$(echo "$(ef gr)" | grep -q "SharedGraphiteMergeTree.*graphite_rollup" && echo 1 || echo 0)"
check "gr rows on s2" "1" "$(q2 "SELECT count() FROM d.gr")"
check "gr both replicas see the same part" "1" "$(sameparts gr)"

echo "== 8. SharedVersionedCollapsingMergeTree(sign, version)"
mk vc "(k UInt64, sign Int8, version UInt64)" "SharedVersionedCollapsingMergeTree(sign, version)"
q1 "INSERT INTO d.vc $S VALUES (1, 1, 1), (1, -1, 1), (2, 1, 1)"
opt vc
check "vc engine + sign/version params" "1" "$(echo "$(ef vc)" | grep -q 'SharedVersionedCollapsingMergeTree.*sign.*version' && echo 1 || echo 0)"
check "vc collapsed same-version pair" "1" "$(q1 "SELECT count() FROM d.vc")"
check "vc surviving key" "2" "$(q1 "SELECT k FROM d.vc")"
check "vc both replicas see the same part" "1" "$(sameparts vc)"

echo "== 9. restart: both replicas still read the same data and can write"
dump() { "$CH" client --port "$1" -q "SELECT * FROM d.$2 ORDER BY 1 FORMAT TSV" 2>&1 < /dev/null | md5sum | cut -c1-16; }
declare -A BEFORE
for t in base coll repl agg sum coal gr vc; do BEFORE[$t]=$(dump 9601 $t); done
stop_pid $T/s1.pid; stop_pid $T/s2.pid
start_server 1 || exit 1; start_server 2 || exit 1
check "base rows after restart" "2" "$(wait_eq 9602 "SELECT count() FROM d.base" 2)"
check "repl rows after restart" "2" "$(wait_eq 9602 "SELECT count() FROM d.repl" 2)"
check "agg rows after restart" "30" "$(wait_eq 9602 "SELECT sumMerge(v) FROM d.agg" 30)"
check "insert after restart" "" "$(q1 "INSERT INTO d.base $S VALUES (3, 'c')")"
check "base sees the new row" "3" "$(wait_eq 9602 "SELECT count() FROM d.base" 3)"
for t in coll repl agg sum coal gr vc; do
    wait_eq 9602 "SELECT count() > 0 FROM d.$t" 1 60 >/dev/null
    check "$t: s1 data after restart equals before" "${BEFORE[$t]}" "$(dump 9601 $t)"
    check "$t: s2 data after restart equals s1 before" "${BEFORE[$t]}" "$(dump 9602 $t)"
done

echo "== 10. the other replica takes over: s2 writes and merges every variant, s1 sees the same part and the merged data"
q2 "INSERT INTO d.coll $S VALUES (3, 1), (3, -1), (4, 1)"
q2 "INSERT INTO d.repl $S VALUES (2, 9, 0, 'z')"
q2 "INSERT INTO d.agg $S SELECT 1, sumState(toUInt64(5))"
q2 "INSERT INTO d.sum $S VALUES (1, 7)"
q2 "INSERT INTO d.coal $S VALUES (2, 'w')"
q2 "INSERT INTO d.gr $S VALUES ('b', 2.5, 0, 2)"
q2 "INSERT INTO d.vc $S VALUES (2, -1, 1), (3, 1, 1)"
for t in coll repl agg sum coal gr vc; do
    q2 "OPTIMIZE TABLE d.$t FINAL"
    check "$t: one active part after s2's OPTIMIZE FINAL" "1" "$(q2 "SELECT count() FROM system.parts WHERE database = 'd' AND table = '$t' AND active")"
    check "$t: s1 sees s2's merged part" "1" "$(a2=$(active2 $t); wait_eq 9601 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.parts WHERE database = 'd' AND table = '$t' AND active ORDER BY name)" "$a2" 60 >/dev/null; [ "$(active $t)" = "$a2" ] && echo 1 || echo 0)"
done
check "coll: the new pair collapsed by s2's merge" "2|2" "$(q1 "SELECT count(), sum(sign) FROM d.coll" | tr '\t' '|')"
check "repl: s2's newer version wins" "z" "$(q1 "SELECT v FROM d.repl WHERE k = 2")"
check "agg: merged state" "35" "$(q1 "SELECT sumMerge(v) FROM d.agg")"
check "sum: summed by s2's merge" "37" "$(q1 "SELECT v FROM d.sum WHERE k = 1")"
check "coal: the new value of key 2 replaces, key 1 kept" "b|w" "$(q1 "SELECT v FROM d.coal ORDER BY k" | tr '\n' '|' | sed 's/|$//')"
check "gr: rows" "2" "$(q1 "SELECT count() FROM d.gr")"
check "vc: (2) cancelled by its sign -1 pair, (3) added" "3" "$(q1 "SELECT arrayStringConcat(groupArray(toString(k)), ',') FROM (SELECT k FROM d.vc ORDER BY k)")"

echo "PASS=$PASS FAIL=$FAIL"
stop_all
