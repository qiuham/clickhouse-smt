#!/bin/bash
# Design step 2 (engine skeleton) tests: create, register, activate, first block, write/read on two replicas, sync/async
# cross deduplication, partial duplicates, unknown outcomes (fail points), readonly on session loss, restart.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"

U1=11111111-0000-4000-8000-000000000001; ZP=/clickhouse/tables/$U1/default
U2=11111111-0000-4000-8000-000000000002
U3=11111111-0000-4000-8000-000000000003
U4=11111111-0000-4000-8000-000000000004; ZN=/clickhouse/tables/$U4/default
for q in q1 q2; do
    $q "CREATE DATABASE d ENGINE = Atomic"
    $q "CREATE TABLE d.t UUID '$U1' (k UInt64, v String) ENGINE = SharedMergeTree ORDER BY k"
    $q "CREATE TABLE d.dd UUID '$U2' (id UInt64, value String) ENGINE = SharedMergeTree ORDER BY id"
    $q "CREATE TABLE d.pd UUID '$U3' (k UInt64) ENGINE = SharedMergeTree ORDER BY k"
    $q "CREATE TABLE d.nd UUID '$U4' (k UInt64, v String) ENGINE = SharedMergeTree ORDER BY k SETTINGS replicated_deduplication_window = 0"
done

echo "== 1. create, register, activate"
check "engine" "SharedMergeTree" "$(q1 "SELECT engine FROM system.tables WHERE database = 'd' AND name = 't'")"
check "table nodes" "['alter_history','alter_partition_version','block_numbers','columns','condemned_parts','deduplication_hashes','lightweight_updates','memo_ids','merge_coordinator','metadata','mutations','outdated_parts','parts','parts_update_leaders','path_on_disk','replicas','snapshot_parts','virtual_parts']" \
    "$(q1 "SELECT arraySort(groupArray(name)) FROM system.zookeeper WHERE path = '$ZP'")"
check "path_on_disk is not the local path" "1" "$(q1 "SELECT value LIKE 'shared_merge_tree/%' FROM system.zookeeper WHERE path = '$ZP' AND name = 'path_on_disk'")"
check "replica nodes" "['creator_info','flags','host','is_active','metadata_version','mutations_pointer']" \
    "$(q1 "SELECT arraySort(groupArray(name)) FROM system.zookeeper WHERE path = '$ZP/replicas/s1'")"
check "replicas set 4 times (2 register + 2 activate)" "4" "$(q1 "SELECT version FROM system.zookeeper WHERE path = '$ZP' AND name = 'replicas'")"
check "system.replicas s1" "0	2	2" "$(q1 "SELECT is_readonly, total_replicas, active_replicas FROM system.replicas WHERE database = 'd' AND table = 't'")"
check "system.replicas s2" "0	2	2" "$(q2 "SELECT is_readonly, total_replicas, active_replicas FROM system.replicas WHERE database = 'd' AND table = 't'")"

echo "== 2. first block, write on one replica, read on both"
check "insert s1" "" "$(q1 "INSERT INTO d.t VALUES (1, 'a')")"
check "first part all_0_0_0" "all_0_0_0" "$(q1 "SELECT name FROM system.parts WHERE database = 'd' AND table = 't' AND active")"
check "s2 sees s1 write" "1" "$(wait_eq 9602 "SELECT count() FROM d.t" 1)"
check "s2 part all_0_0_0" "all_0_0_0" "$(q2 "SELECT name FROM system.parts WHERE database = 'd' AND table = 't' AND active")"
check "insert s2" "" "$(q2 "INSERT INTO d.t VALUES (2, 'b')")"
check "s1 sees s2 write" "3" "$(wait_eq 9601 "SELECT sum(k) FROM d.t" 3)"
check "parts on s1" "['all_0_0_0','all_1_1_0']" "$(q1 "SELECT arraySort(groupArray(name)) FROM system.parts WHERE database = 'd' AND table = 't' AND active")"
check "Keeper part records" "['all_0_0_0','all_1_1_0']" "$(q1 "SELECT arraySort(groupArray(name)) FROM system.zookeeper WHERE path = '$ZP/parts/all'")"
check "record has metadata_version" "1" "$(q1 "SELECT value = 'format version: 1\nmetadata_version: 0\n' FROM system.zookeeper WHERE path = '$ZP/parts/all' AND name = 'all_0_0_0'")"
check "no block number lock left" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZP/block_numbers/all'")"
check "2 memo ids" "2" "$(q1 "SELECT count() FROM system.zookeeper WHERE path IN (SELECT '$ZP/memo_ids/' || name FROM system.zookeeper WHERE path = '$ZP/memo_ids')")"
check "2 dedup hashes" "2" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZP/deduplication_hashes'")"
check "same insert again is deduplicated" "2" "$(q2 "INSERT INTO d.t VALUES (1, 'a')"; q2 "SELECT count() FROM d.t")"

echo "== 3. sync and async inserts deduplicate each other (05024 on two replicas)"
S="deduplicate_insert = 'enable', async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_min_ms = 500, async_insert_busy_timeout_max_ms = 500"
q1 "INSERT INTO d.dd SETTINGS $S, async_insert = 0 VALUES (1, 'one line')"
q2 "INSERT INTO d.dd SETTINGS $S, async_insert = 1, wait_for_async_insert = 1 VALUES (1, 'one line')"
q2 "INSERT INTO d.dd SETTINGS $S, async_insert = 1, wait_for_async_insert = 1 VALUES (2, 'other line')"
q1 "INSERT INTO d.dd SETTINGS $S, async_insert = 0 VALUES (2, 'other line')"
q1 "INSERT INTO d.dd SETTINGS $S, async_insert = 0, insert_deduplication_token = 'shared_token' VALUES (3, 'sync value')"
q2 "INSERT INTO d.dd SETTINGS $S, async_insert = 1, wait_for_async_insert = 1, insert_deduplication_token = 'shared_token' VALUES (4, 'async value')"
q1 "INSERT INTO d.dd SETTINGS $S, deduplicate_insert = 'disable', async_insert = 0 VALUES (5, 'one line')"
q2 "INSERT INTO d.dd SETTINGS $S, deduplicate_insert = 'disable', async_insert = 1, wait_for_async_insert = 1 VALUES (5, 'one line')"
check "cross dedup rows (s1)" "1,2,3,5,5" "$(wait_eq 9601 "SELECT arrayStringConcat(groupArray(toString(id)), ',') FROM (SELECT id FROM d.dd ORDER BY id)" "1,2,3,5,5")"
check "cross dedup rows (s2)" "1,2,3,5,5" "$(wait_eq 9602 "SELECT arrayStringConcat(groupArray(toString(id)), ',') FROM (SELECT id FROM d.dd ORDER BY id)" "1,2,3,5,5")"

echo "== 4. partial duplicate: one async batch [seen A, new B] keeps B"
q1 "INSERT INTO d.pd SETTINGS insert_deduplication_token = 'A' VALUES (10)"
A="async_insert = 1, wait_for_async_insert = 1, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_min_ms = 3000, async_insert_busy_timeout_max_ms = 3000"
q2 "INSERT INTO d.pd SETTINGS $A, insert_deduplication_token = 'A' VALUES (11)" & P1=$!
q2 "INSERT INTO d.pd SETTINGS $A, insert_deduplication_token = 'B' VALUES (12)" & P2=$!
wait $P1 $P2
check "partial duplicate rows" "10,12" "$(wait_eq 9601 "SELECT arrayStringConcat(groupArray(toString(k)), ',') FROM (SELECT k FROM d.pd ORDER BY k)" "10,12")"
echo "info: parts of d.pd: $(q2 "SELECT arraySort(groupArray(name)) FROM system.parts WHERE database = 'd' AND table = 'pd' AND active")"

echo "== 5. unknown outcomes (deduplication off, so a second commit would show as a duplicate row)"
n=0
for fp in smt_insert_fake_hardware_error smt_commit_write_zk_fail_after_op smt_throw_keeper_exception_after_successful_insert smt_commit_write_zk_fail_before_op; do
    n=$((n + 1))
    q1 "SYSTEM ENABLE FAILPOINT $fp"
    check "$fp: insert succeeds" "" "$(q1 "INSERT INTO d.nd VALUES ($n, '$fp')")"
    q1 "SYSTEM DISABLE FAILPOINT $fp"
    check "$fp: exactly one row on s1" "1" "$(q1 "SELECT count() FROM d.nd WHERE k = $n")"
    check "$fp: exactly one row on s2" "1" "$(wait_eq 9602 "SELECT count() FROM d.nd WHERE k = $n" 1)"
done
check "committed verdicts in log" "3" "$(grep -c 'was committed (memo id' $T/s1/server.log)"
check "not-committed verdicts in log" "1" "$(grep -c 'was not committed (memo id' $T/s1/server.log)"
q1 "SYSTEM ENABLE FAILPOINT smt_commit_exception_before_op"
check "exception before the commit fails the insert" "1" "$(q1 "INSERT INTO d.nd VALUES (99, 'x')" | grep -c FAULT_INJECTED)"
q1 "SYSTEM DISABLE FAILPOINT smt_commit_exception_before_op"
check "and leaves no row" "0" "$(q1 "SELECT count() FROM d.nd WHERE k = 99")"
check "parts of d.nd in Keeper = 4" "4" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZN/parts/all'")"
check "no block number lock left (nd)" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZN/block_numbers/all'")"

echo "== 5b. a part written again after another block number keeps its partition and rows (PARTITION BY, optimize_on_insert)"
for q in q1 q2; do
    $q "CREATE TABLE d.pk UUID '11111111-0000-4000-8000-000000000007' (k UInt64, v String) ENGINE = SharedMergeTree PARTITION BY k % 3 ORDER BY k SETTINGS replicated_deduplication_window = 0"
    $q "CREATE TABLE d.rp UUID '11111111-0000-4000-8000-000000000008' (k UInt64, v UInt64) ENGINE = SharedReplacingMergeTree(v) PARTITION BY k % 2 ORDER BY k SETTINGS replicated_deduplication_window = 0"
done
q1 "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
check "PARTITION BY: insert written again succeeds" "" "$(q1 "INSERT INTO d.pk SETTINGS async_insert = 0 VALUES (4, 'a'), (7, 'b')")"
q1 "SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op"
check "PARTITION BY: rows and partition" "1:4,7" "$(q1 "SELECT concat(_partition_id, ':', arrayStringConcat(groupArray(toString(k)), ',')) FROM (SELECT _partition_id, k FROM d.pk ORDER BY k) GROUP BY _partition_id")"
check "PARTITION BY: s2" "2" "$(wait_eq 9602 "SELECT count() FROM d.pk" 2)"
q1 "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
check "optimize_on_insert: insert written again succeeds" "" "$(q1 "INSERT INTO d.rp SETTINGS async_insert = 0, optimize_on_insert = 1 VALUES (2, 1), (2, 5), (4, 3)")"
q1 "SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op"
check "optimize_on_insert: rows" "2:5,4:3" "$(q1 "SELECT arrayStringConcat(groupArray(concat(toString(k), ':', toString(v))), ',') FROM (SELECT k, v FROM d.rp ORDER BY k)")"
check "rewrite happened" "1" "$(grep -c 'was not committed (memo id' $T/s1/server.log | awk '{print ($1 >= 3)}')"

echo "== 6. session loss: readonly, writes refused, reads served; back after reconnect"
KP=$(cat $T/keeper.pid)
kill -STOP "$KP"
sleep 12
check "s1 readonly" "1" "$(q1 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 't'")"
check "s1 reads local parts" "2" "$(q1 "SELECT count() FROM d.t")"
R=$(q1 "INSERT INTO d.t SETTINGS async_insert = 0, insert_keeper_max_retries = 0 VALUES (100, 'x')")
check "s1 refuses write with TABLE_IS_READ_ONLY" "1" "$(echo "$R" | grep -c 'TABLE_IS_READ_ONLY')"
echo "info: $(echo "$R" | head -c 300)"
kill -CONT "$KP"
check "s1 active again" "0" "$(wait_eq 9601 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 't'" 0 90)"
check "s2 active again" "0" "$(wait_eq 9602 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 't'" 0 90)"
check "write after reconnect" "" "$(q1 "INSERT INTO d.t VALUES (101, 'y')")"
check "s2 sees it" "3" "$(wait_eq 9602 "SELECT count() FROM d.t" 3)"

echo "== 7. restart both servers"
stop_pid $T/s1.pid; stop_pid $T/s2.pid
start_server 1 || exit 1; start_server 2 || exit 1
check "s1 active after restart" "0" "$(wait_eq 9601 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 't'" 0 60)"
check "s2 active after restart" "0" "$(wait_eq 9602 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 't'" 0 60)"
check "s1 rows after restart" "104" "$(q1 "SELECT sum(k) FROM d.t")"
check "s2 rows after restart" "104" "$(q2 "SELECT sum(k) FROM d.t")"
check "nd rows after restart" "4" "$(q2 "SELECT count() FROM d.nd")"
check "insert after restart" "" "$(q2 "INSERT INTO d.t VALUES (1000, 'z')")"
check "next block number" "all_3_3_0" "$(q2 "SELECT max(name) FROM system.parts WHERE database = 'd' AND table = 't' AND active")"
check "s1 sees it" "1104" "$(wait_eq 9601 "SELECT sum(k) FROM d.t" 1104)"

echo "== 8. drop: the replica first, the table with the last replica"
check "drop on s2" "" "$(q2 "DROP TABLE d.pd SYNC")"
check "s1 still reads after s2 dropped" "10,12" "$(q1 "SELECT arrayStringConcat(groupArray(toString(k)), ',') FROM (SELECT k FROM d.pd ORDER BY k)")"
check "table nodes kept" "['s1']" "$(q1 "SELECT arraySort(groupArray(name)) FROM system.zookeeper WHERE path = '/clickhouse/tables/$U3/default/replicas'")"
check "drop on s1" "" "$(q1 "DROP TABLE d.pd SYNC")"
check "table removed from Keeper" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/$U3'")"

echo "== 9. ATTACH without Keeper, two cycles: readonly, then the real shared directory and writes"
for cycle in 1 2; do
    q1 "DETACH TABLE d.t SYNC"
    KP=$(cat $T/keeper.pid); kill -STOP "$KP"
    R=$(q1 "ATTACH TABLE d.t" 60)
    check "cycle $cycle: attach without Keeper succeeds" "" "$R"
    check "cycle $cycle: readonly while Keeper is away" "1" "$(q1 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 't'")"
    check "cycle $cycle: no empty answer before the first load" "1" "$(q1 "SELECT count() FROM d.t" | grep -c NOT_INITIALIZED)"
    kill -CONT "$KP"
    check "cycle $cycle: active after Keeper is back" "0" "$(wait_eq 9601 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 't'" 0 90)"
    check "cycle $cycle: parts in the shared directory" "1" "$(q1 "SELECT min(path LIKE '%/shared_merge_tree/%') FROM system.parts WHERE database = 'd' AND table = 't' AND active")"
    check "cycle $cycle: rows" "$((cycle == 1 ? 1104 : 3105))" "$(q1 "SELECT sum(k) FROM d.t")"
    check "cycle $cycle: write" "" "$(q1 "INSERT INTO d.t SETTINGS async_insert = 0 VALUES ($((2000 + cycle)), 'c')")"
    check "cycle $cycle: s2 sees it" "1" "$(wait_eq 9602 "SELECT count() FROM d.t WHERE k = $((2000 + cycle))" 1)"
done
check "no store/ directory on the shared disk" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN' AND name = 'store'")"

echo "== 10. last DROP against a concurrent CREATE (5 rounds): the created table always works"
U6=11111111-0000-4000-8000-000000000006; Z6=/clickhouse/tables/$U6/default
for r in 1 2 3 4 5; do
    q1 "CREATE TABLE d.r UUID '$U6' (k UInt64) ENGINE = SharedMergeTree ORDER BY k"
    q2 "CREATE TABLE d.r UUID '$U6' (k UInt64) ENGINE = SharedMergeTree ORDER BY k"
    q2 "DROP TABLE d.r SYNC"
    q1 "DROP TABLE d.r SYNC" & P1=$!
    R=$(q2 "CREATE TABLE d.r UUID '$U6' (k UInt64) ENGINE = SharedMergeTree ORDER BY k")
    wait $P1
    [ -n "$R" ] && R=$(q2 "CREATE TABLE d.r UUID '$U6' (k UInt64) ENGINE = SharedMergeTree ORDER BY k")
    check "round $r: create" "" "$R"
    check "round $r: write and read" "1" "$(q2 "INSERT INTO d.r SETTINGS async_insert = 0 VALUES ($r)"; q2 "SELECT count() FROM d.r")"
    check "round $r: replica and directory in Keeper" "['s2']	1" "$(q2 "SELECT (SELECT arraySort(groupArray(name)) FROM system.zookeeper WHERE path = '$Z6/replicas'), (SELECT count() FROM system.zookeeper WHERE path = '$Z6' AND name = 'path_on_disk')")"
    check "round $r: no removal lock left" "0" "$(q2 "SELECT count() FROM system.zookeeper WHERE path = '$Z6' AND name = 'dropped'")"
    q2 "DROP TABLE d.r SYNC"
done
check "table gone after the last drop" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/tables/$U6'")"

echo "== 11. CREATE again after the last DROP: a new directory, no old rows"
q1 "CREATE TABLE d.e UUID '$U6' (k UInt64) ENGINE = SharedMergeTree ORDER BY k"
P_OLD=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z6' AND name = 'path_on_disk'")
q1 "INSERT INTO d.e SETTINGS async_insert = 0 VALUES (1)"
q1 "DROP TABLE d.e SYNC"
q1 "CREATE TABLE d.e UUID '$U6' (k UInt64) ENGINE = SharedMergeTree ORDER BY k"
check "new path_on_disk" "1" "$(q1 "SELECT value != '$P_OLD' FROM system.zookeeper WHERE path = '$Z6' AND name = 'path_on_disk'")"
D_OLD=${P_OLD%/}; D_OLD=${D_OLD#shared_merge_tree/}
check "old directory removed from the disk" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/shared_merge_tree' AND name = '$D_OLD'")"
check "no old rows" "0" "$(q1 "SELECT count() FROM d.e")"

echo "== 12. an unfinished removal (data already removed, marker not written yet): a CREATE on the same disk finishes it"
kc() { timeout 30 "$CH" keeper-client --host 127.0.0.1 --port 9681 -q "$1" 2>&1 < /dev/null; }
U9=11111111-0000-4000-8000-000000000009; Z9=/clickhouse/tables/$U9/default
q1 "CREATE TABLE d.lo UUID '$U9' (k UInt64) ENGINE = SharedMergeTree ORDER BY k"
q1 "INSERT INTO d.lo SETTINGS async_insert = 0 VALUES (1)"
P9=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z9' AND name = 'path_on_disk'")
q1 "DETACH TABLE d.lo SYNC"
kc "rmr '$Z9/replicas'" >/dev/null
kc "create '$Z9/dropped' '/$SMT_RUN'" >/dev/null
kc "rmr '/$SMT_RUN/${P9%/}'" >/dev/null
check "CREATE over the leftovers" "" "$(q2 "CREATE TABLE d.lo UUID '$U9' (k UInt64) ENGINE = SharedMergeTree ORDER BY k")"
check "leftovers finished, a new directory" "1" "$(q2 "SELECT value != '$P9' AND value != '' FROM system.zookeeper WHERE path = '$Z9' AND name = 'path_on_disk'")"
check "no removal marker left" "0" "$(q2 "SELECT count() FROM system.zookeeper WHERE path = '$Z9' AND name = 'dropped'")"
check "the new table works" "1" "$(q2 "INSERT INTO d.lo SETTINGS async_insert = 0 VALUES (2)"; q2 "SELECT count() FROM d.lo")"

echo "== logs"
echo "info: LOGICAL_ERROR in logs: $(cat $T/s1/server.err.log $T/s2/server.err.log | grep -c LOGICAL_ERROR)"
echo "PASS=$PASS FAIL=$FAIL"
