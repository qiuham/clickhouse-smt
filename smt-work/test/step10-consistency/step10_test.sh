#!/bin/bash
# Design step 10 (consistent reads, OPTIMIZE, wait semantics, RESTART REPLICA, WAIT LOADING PARTS) tests.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"
S="SETTINGS async_insert = 0"
FAST="old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, reduce_blocking_parts_sleep_ms = 100, merge_selecting_sleep_ms = 300, shared_merge_tree_enable_coordinated_merges = 0"
n=0
mk() { n=$((n+1)); local u; u=$(printf "99999999-0000-4000-8008-%012d" $n); local cols=${3:-"(id UInt64, c1 UInt64)"} extra=${4:-"ORDER BY id"}; q1 "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"; q2 "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"; Z="/clickhouse/tables/$u/default"; }
fill() { for i in $(seq 0 9); do q1 "INSERT INTO d.$1 (id, c1) $S VALUES ($i, $i)"; done; wait_eq 9602 "SELECT count() FROM d.$1" 10 >/dev/null; }
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"

echo "== 1. select_sequential_consistency: a replica reads a change committed on the other"
mk t "$FAST"; ZT=$Z; fill t
q1 "ALTER TABLE d.t UPDATE c1 = c1 + 100 WHERE id % 2 = 0 SETTINGS mutations_sync = 2"
check "s2 reads the change with select_sequential_consistency" "5" "$(q2 "SELECT countIf(c1 = id + 100) FROM d.t SETTINGS select_sequential_consistency = 1")"
check "s2 totalRows also sees it" "10" "$(q2 "SELECT count() FROM d.t SETTINGS select_sequential_consistency = 1")"

echo "== 2. mutations_sync = 2 and 3 both wait for the target replicas"
mk m "$FAST"; ZM=$Z; fill m
q1 "ALTER TABLE d.m UPDATE c1 = c1 + 1 WHERE 1 SETTINGS mutations_sync = 2"
check "mutations_sync=2 applied on both" "10|10" "$(q1 "SELECT countIf(c1 = id + 1) FROM d.m")|$(q2 "SELECT countIf(c1 = id + 1) FROM d.m")"
q1 "ALTER TABLE d.m UPDATE c1 = c1 + 1 WHERE 1 SETTINGS mutations_sync = 3"
check "mutations_sync=3 applied on both" "10|10" "$(q1 "SELECT countIf(c1 = id + 2) FROM d.m")|$(q2 "SELECT countIf(c1 = id + 2) FROM d.m")"

echo "== 3. MODIFY COLUMN with alter_sync = 2 (structure + data rewrite)"
mk a "$FAST"; ZA=$Z; fill a
q1 "ALTER TABLE d.a MODIFY COLUMN c1 UInt32 SETTINGS alter_sync = 2"
check "type changed on both" "1|1" "$(q1 "SELECT count() FROM system.columns WHERE database = 'd' AND table = 'a' AND name = 'c1' AND type = 'UInt32'")|$(q2 "SELECT count() FROM system.columns WHERE database = 'd' AND table = 'a' AND name = 'c1' AND type = 'UInt32'")"
check "rows intact" "10" "$(q2 "SELECT count() FROM d.a")"

echo "== 4. DETACH PARTITION with alter_sync = 2"
mk dp "$FAST" "(id UInt64)" "PARTITION BY id % 2 ORDER BY id"; ZDP=$Z
for i in $(seq 0 9); do q1 "INSERT INTO d.dp (id) $S VALUES ($i)"; done; wait_eq 9602 "SELECT count() FROM d.dp" 10 >/dev/null
q1 "ALTER TABLE d.dp DETACH PARTITION 1 SETTINGS alter_sync = 2"
check "partition 1 gone on both" "0|5" "$(q1 "SELECT count() FROM d.dp WHERE id % 2 = 1")|$(q2 "SELECT count() FROM d.dp WHERE id % 2 = 0")"

echo "== 5. OPTIMIZE with alter_sync = 2"
mk o "$FAST"; ZO=$Z; fill o
q1 "OPTIMIZE TABLE d.o FINAL SETTINGS alter_sync = 2"
check "optimized and visible on both" "10" "$(q2 "SELECT count() FROM d.o")"

echo "== 6. lightweight_deletes_sync = 2"
mk l "$FAST"; ZL=$Z; fill l
q1 "DELETE FROM d.l WHERE id % 2 = 0 SETTINGS lightweight_deletes_sync = 2"
check "deleted on both" "5|5" "$(q1 "SELECT count() FROM d.l")|$(q2 "SELECT count() FROM d.l")"

echo "== 7. RESTART REPLICAS (plural): re-activation and INSERT work"
q1 "SYSTEM RESTART REPLICAS"
check "replica readable after restart" "10" "$(wait_eq 9601 "SELECT count() FROM d.t" 10 90)"
q1 "INSERT INTO d.t (id, c1) $S VALUES (100, 100)"
check "INSERT after restart works and is read on the other replica" "100" "$(wait_eq 9602 "SELECT c1 FROM d.t WHERE id = 100" 100 60)"

echo "== 8. a single-batch partition (only all_0_0_0) still reads with select_sequential_consistency (agy M1)"
mk z "$FAST"; ZZ=$Z
q1 "INSERT INTO d.z (id, c1) $S VALUES (1, 1), (2, 2)"; wait_eq 9602 "SELECT count() FROM d.z" 2 >/dev/null
q1 "ALTER TABLE d.z UPDATE c1 = c1 + 10 WHERE 1 SETTINGS mutations_sync = 2"
check "single batch rows visible" "2" "$(q2 "SELECT countIf(c1 = id + 10) FROM d.z SETTINGS select_sequential_consistency = 1")"

echo "== 9. OPTIMIZE without PARTITION and FINAL (agy M2)"
mk nf "$FAST"; fill nf
check "no-final optimize returns" "" "$(q1 "OPTIMIZE TABLE d.nf SETTINGS alter_sync = 2" 2>&1)"

echo "== 10. WAIT LOADING PARTS returns"
check "wait loading parts" "" "$(q1 "SYSTEM WAIT LOADING PARTS d.t" 2>&1)"

echo "info: LOGICAL_ERROR in logs: $(cat $T/s1/server.err.log $T/s2/server.err.log | grep -c LOGICAL_ERROR)"
echo "PASS=$PASS FAIL=$FAIL"
