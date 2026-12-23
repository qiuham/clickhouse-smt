#!/bin/bash
# Design step 9 (lightweight update, patch parts) tests.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"
kc() { timeout 30 "$CH" keeper-client --host 127.0.0.1 --port 9681 -q "$1" 2>&1 < /dev/null; }
S="SETTINGS async_insert = 0"
LU="SETTINGS enable_lightweight_update = 1"
FAST="old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, reduce_blocking_parts_sleep_ms = 100"
WAYA="$FAST, shared_merge_tree_enable_coordinated_merges = 0, merge_selecting_sleep_ms = 300"
WAYB="$FAST, merge_selecting_sleep_ms = 300, shared_merge_tree_merge_coordinator_election_check_period_ms = 1000, shared_merge_tree_merge_coordinator_fetch_fresh_metadata_period_ms = 1000, shared_merge_tree_merge_coordinator_max_period_ms = 500, shared_merge_tree_merge_worker_regular_timeout_ms = 1000"
LWS="enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2'"
n=0
mk() { n=$((n+1)); local u; u=$(printf "99999999-0000-4000-8008-%012d" $n); local cols=${3:-"(id UInt64, c1 UInt64)"} extra=${4:-"ORDER BY id"}; q1 "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"; q2 "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"; Z="/clickhouse/tables/$u/default"; }
fill() { for i in $(seq 0 19); do q1 "INSERT INTO d.$1 (id, c1) $S VALUES ($i, $i)"; done; wait_eq 9602 "SELECT count() FROM d.$1" 20 >/dev/null; }
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"

echo "== 1. a basic lightweight UPDATE: patch part is written, both replicas read the result"
mk t "$WAYA, $LWS"; ZT=$Z; fill t
check "update" "" "$(q1 "UPDATE d.t SET c1 = c1 + 100 WHERE id % 2 = 0 $LU")"
check "result on s1" "10" "$(q1 "SELECT countIf(c1 = id + 100) FROM d.t SETTINGS apply_patch_parts = 1")"
check "result on s2" "10" "$(wait_eq 9602 "SELECT countIf(c1 = id + 100) FROM d.t SETTINGS apply_patch_parts = 1" 10 30)"
check "patch part in Keeper" "1" "$(q1 "SELECT count() > 0 FROM system.parts WHERE database = 'd' AND table = 't' AND active AND name LIKE 'patch-%'")"
check "row count" "20|20" "$(q1 "SELECT count() FROM d.t SETTINGS apply_patch_parts = 1")|$(q2 "SELECT count() FROM d.t SETTINGS apply_patch_parts = 1")"

echo "== 2. two updates stack on the same rows"
wait_eq 9601 "SELECT count() > 0 FROM system.parts WHERE database = 'd' AND table = 't' AND active AND name LIKE 'patch-%'" 1 30 >/dev/null
q1 "UPDATE d.t SET c1 = c1 + 1000 WHERE id % 3 = 0 $LU"
check "stacked result" "4" "$(q1 "SELECT countIf(c1 = id + 1100) FROM d.t SETTINGS apply_patch_parts = 1")"

echo "== 3. a concurrent DETACH of the updated partition: update of a detached source must not publish (two replicas)"
# A (s1) DETACHes partition all while B (s2) had its virtual parts update stopped and starts an UPDATE.
mk r "$WAYA, $LWS"; ZR=$Z; fill r
q2 "SYSTEM STOP VIRTUAL PARTS UPDATE d.r"
q1 "ALTER TABLE d.r DETACH PARTITION ID 'all'"
# B's update is against a source that A detached; it must fail or produce nothing, not publish a patch for the detached source.
out=$(q2 "UPDATE d.r SET c1 = c1 + 1 WHERE 1 $LU" 2>&1)
echo "update out: $out"
check "no patch published for the detached partition" "0" "$(q1 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'r' AND active AND name LIKE 'patch-%'")"

echo "== 4. two column sets in the same original partition; patch-patch merge"
mk p "$WAYA, $LWS" "(id UInt64, a UInt64, b UInt64)"; ZP=$Z; for i in $(seq 0 19); do q1 "INSERT INTO d.p (id, a, b) $S VALUES ($i, $i, $i)"; done; wait_eq 9602 "SELECT count() FROM d.p" 20 >/dev/null
q1 "UPDATE d.p SET a = a + 10 WHERE id % 2 = 0 $LU"
q1 "UPDATE d.p SET b = b + 100 WHERE id % 3 = 0 $LU"
check "two patch partitions (different column sets)" "2" "$(wait_eq 9601 "SELECT count(DISTINCT partition_id) FROM system.parts WHERE database = 'd' AND table = 'p' AND active AND name LIKE 'patch-%'" 2 30)"
check "both updates read" "10|7" "$(wait_eq 9601 "SELECT countIf(a = id + 10) FROM d.p SETTINGS apply_patch_parts = 1" 10 30)|$(wait_eq 9601 "SELECT countIf(b = id + 100) FROM d.p SETTINGS apply_patch_parts = 1" 7 30)"
q1 "UPDATE d.p SET a = a + 1 WHERE id % 2 = 0 $LU"
q1 "UPDATE d.p SET a = a + 1 WHERE id % 2 = 0 $LU"
q1 "OPTIMIZE TABLE d.p FINAL"   # applies the patches on merge (apply_patches_on_merge = 1)
sleep 3
check "patches applied by the merge" "10" "$(q1 "SELECT countIf(a = id + 12) FROM d.p")"

echo "== 5. three lock modes (sync / auto / async), disjoint columns, no deadlock"
mk m "$WAYA, $LWS" "(id UInt64, a UInt64, b UInt64, c UInt64)"; ZM=$Z; for i in $(seq 0 19); do q1 "INSERT INTO d.m (id, a, b, c) $S VALUES ($i, $i, $i, $i)"; done; wait_eq 9602 "SELECT count() FROM d.m" 20 >/dev/null
q1 "UPDATE d.m SET a = a + 1 WHERE 1 SETTINGS enable_lightweight_update = 1, update_parallel_mode = 'sync'" &
P1=$!
q2 "UPDATE d.m SET b = b + 1 WHERE 1 SETTINGS enable_lightweight_update = 1, update_parallel_mode = 'auto'" &
P2=$!
q1 "UPDATE d.m SET c = c + 1 WHERE 1 SETTINGS enable_lightweight_update = 1, update_parallel_mode = 'async'" &
P3=$!
wait $P1 $P2 $P3
check "all three applied" "20|20|20" "$(q1 "SELECT countIf(a = id + 1) FROM d.m SETTINGS apply_patch_parts = 1")|$(q1 "SELECT countIf(b = id + 1) FROM d.m SETTINGS apply_patch_parts = 1")|$(q1 "SELECT countIf(c = id + 1) FROM d.m SETTINGS apply_patch_parts = 1")"

echo "== 6. DETACH of a source with unapplied patches is refused"
mk dt "$WAYA, $LWS"; fill dt
q1 "UPDATE d.dt SET c1 = c1 + 1 WHERE 1 $LU"
check "DETACH refused" "1" "$(q1 "ALTER TABLE d.dt DETACH PARTITION ID 'all'" 2>&1 | grep -c SUPPORT_IS_DISABLED)"
check "REPLACE FROM refused" "1" "$(q1 "ALTER TABLE d.dt REPLACE PARTITION ID 'all' FROM d.dt" 2>&1 | grep -c SUPPORT_IS_DISABLED)"

echo "== 7. update_sequential_consistency: the update reads the rows written before it"
mk w "$WAYA, $LWS"; fill w
q1 "UPDATE d.w SET c1 = c1 + 5 WHERE 1 $LU"
check "all rows updated" "20" "$(q1 "SELECT countIf(c1 = id + 5) FROM d.w SETTINGS apply_patch_parts = 1")"

echo "== 8. unused patches are cleaned after the base parts are rewritten"
mk u "$WAYA, $LWS"; fill u
q1 "UPDATE d.u SET c1 = c1 + 1 WHERE 1 $LU"
check "patch exists" "1" "$(q1 "SELECT count() > 0 FROM system.parts WHERE database = 'd' AND table = 'u' AND active AND name LIKE 'patch-%'")"
q1 "OPTIMIZE TABLE d.u FINAL"   # materializes the patch into the base parts
check "unused patch removed" "0" "$(wait_eq 9601 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'u' AND active AND name LIKE 'patch-%'" 0 40)"
check "data still correct" "20" "$(q1 "SELECT countIf(c1 = id + 1) FROM d.u")"

echo "== 9. DROP PARTITION then re-insert: the old patch does not come back"
mk dr "$WAYA, $LWS"; fill dr
q1 "UPDATE d.dr SET c1 = c1 + 1 WHERE 1 $LU"
q1 "ALTER TABLE d.dr DROP PARTITION ID 'all'"
sleep 2
for i in $(seq 0 9); do q1 "INSERT INTO d.dr (id, c1) $S VALUES ($i, $i)"; done
check "new rows not patched" "10" "$(q1 "SELECT countIf(c1 = id) FROM d.dr")"

echo "== 10. a patch and a mutation interleave (versions_of_patches)"
mk pm "$WAYA, $LWS"; fill pm
q1 "UPDATE d.pm SET c1 = c1 + 10 WHERE id % 2 = 0 $LU"
q1 "ALTER TABLE d.pm UPDATE c1 = c1 + 100 WHERE id % 3 = 0 SETTINGS mutations_sync = 1"
check "both applied in order" "4" "$(q1 "SELECT countIf(c1 = id + 110) FROM d.pm SETTINGS apply_patch_parts = 1")"
check "the other rows" "6|3" "$(q1 "SELECT countIf(c1 = id + 10) FROM d.pm WHERE id % 2 = 0 AND id % 3 != 0 SETTINGS apply_patch_parts = 1")|$(q1 "SELECT countIf(c1 = id + 100) FROM d.pm WHERE id % 3 = 0 AND id % 2 != 0 SETTINGS apply_patch_parts = 1")"

echo "== 11. way B (coordinated merges): apply_patches_on_merge on a normal base merge"
mk wb "$WAYB, $LWS" "(id UInt64, a UInt64)"; ZWB=$Z
# Several batches so the coordinator assigns a background merge (no OPTIMIZE: the merge must come from the coordinator).
for b in $(seq 0 4); do for i in $(seq $((b * 4)) $((b * 4 + 3))); do q1 "INSERT INTO d.wb (id, a) $S VALUES ($i, $i)"; done; done
wait_eq 9602 "SELECT count() FROM d.wb" 20 >/dev/null
q1 "UPDATE d.wb SET a = a + 5 WHERE id % 2 = 0 $LU"
# The coordinator's background merge applies the patch into the base parts (apply_patches_on_merge): without
# apply_patch_parts the SELECT sees the patch only after the base part is rewritten.
check "patches applied by a background merge (way B)" "10" "$(wait_eq 9601 "SELECT countIf(a = id + 5) FROM d.wb" 10 90)"

echo "== 12. patch_parts_version = v1"
V1="enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v1'"
mk pv "$WAYA, $V1"; ZPV=$Z; fill pv
q1 "UPDATE d.pv SET c1 = c1 + 3 WHERE id % 2 = 0 $LU"
check "v1 patch read" "10" "$(q1 "SELECT countIf(c1 = id + 3) FROM d.pv SETTINGS apply_patch_parts = 1")"

echo "== 13. DETACH PART and MOVE PARTITION refused with pending patches; APPLY PATCHES then allows them"
mk ap "$WAYA, $LWS"; fill ap
mk apt "$WAYA, $LWS"
q1 "UPDATE d.ap SET c1 = c1 + 1 WHERE 1 $LU"
wait_eq 9601 "SELECT count() > 0 FROM system.parts WHERE database = 'd' AND table = 'ap' AND active AND name LIKE 'patch-%'" 1 30 >/dev/null
P=$(q1 "SELECT name FROM system.parts WHERE database = 'd' AND table = 'ap' AND active AND name NOT LIKE 'patch-%' LIMIT 1")
check "DETACH PART refused" "1" "$(q1 "ALTER TABLE d.ap DETACH PART '$P'" 2>&1 | grep -c SUPPORT_IS_DISABLED)"
check "MOVE PARTITION refused" "1" "$(q1 "ALTER TABLE d.ap MOVE PARTITION ID 'all' TO TABLE d.apt" 2>&1 | grep -c SUPPORT_IS_DISABLED)"
q1 "ALTER TABLE d.ap APPLY PATCHES SETTINGS mutations_sync = 1"
wait_eq 9601 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'ap' AND active AND name LIKE 'patch-%'" 0 30 >/dev/null
P2=$(q1 "SELECT name FROM system.parts WHERE database = 'd' AND table = 'ap' AND active AND name NOT LIKE 'patch-%' LIMIT 1")
check "after APPLY PATCHES, DETACH PART succeeds" "" "$(q1 "ALTER TABLE d.ap DETACH PART '$P2'")"

echo "== 14. cross-replica update_sequential_consistency: s1 writes, s2 updates immediately"
mk sc "$WAYA, $LWS"; fill sc
q1 "INSERT INTO d.sc (id, c1) $S VALUES (20, 20)"
q2 "UPDATE d.sc SET c1 = c1 + 7 WHERE 1 SETTINGS enable_lightweight_update = 1, update_sequential_consistency = 1"
check "the just-written row is updated too" "21" "$(wait_eq 9601 "SELECT countIf(c1 = id + 7) FROM d.sc SETTINGS apply_patch_parts = 1" 21 30)"

echo "== 15. a row written after the update's block number is not patched (03100_lwu_13)"
mk bn "$WAYA, $LWS"; fill bn
q1 "SYSTEM ENABLE FAILPOINT smt_lightweight_update_sleep_after_block_allocation"
q1 "UPDATE d.bn SET c1 = c1 + 100 WHERE 1 $LU" &
UPID=$!
sleep 1
q1 "INSERT INTO d.bn (id, c1) $S VALUES (100, 100)"
wait $UPID
q1 "SYSTEM DISABLE FAILPOINT smt_lightweight_update_sleep_after_block_allocation"
check "old rows updated" "20" "$(q1 "SELECT countIf(c1 = id + 100) FROM d.bn WHERE id < 100 SETTINGS apply_patch_parts = 1")"
check "the later row is untouched" "100" "$(q1 "SELECT c1 FROM d.bn WHERE id = 100 SETTINGS apply_patch_parts = 1")"

echo "== 16. STOP REDUCE BLOCKING PARTS: a DROP PARTITION hides the old patch at once"
mk rr "$WAYA, $LWS"; fill rr
q1 "UPDATE d.rr SET c1 = c1 + 1 WHERE 1 $LU"
wait_eq 9601 "SELECT count() > 0 FROM system.parts WHERE database = 'd' AND table = 'rr' AND active AND name LIKE 'patch-%'" 1 30 >/dev/null
q1 "SYSTEM STOP REDUCE BLOCKING PARTS d.rr"; q2 "SYSTEM STOP REDUCE BLOCKING PARTS d.rr"
q1 "ALTER TABLE d.rr DROP PARTITION ID 'all'"
check "the old patch is no longer visible" "0" "$(wait_eq 9601 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'rr' AND active AND name LIKE 'patch-%'" 0 30)"

echo "== 17. TRUNCATE does not write a drop range into a patch partition"
mk tc "$WAYA, $LWS"; ZTC=$Z; fill tc
q1 "UPDATE d.tc SET c1 = c1 + 1 WHERE 1 $LU"
wait_eq 9601 "SELECT count() > 0 FROM system.parts WHERE database = 'd' AND table = 'tc' AND active AND name LIKE 'patch-%'" 1 30 >/dev/null
PP=$(q1 "SELECT partition_id FROM system.parts WHERE database = 'd' AND table = 'tc' AND active AND name LIKE 'patch-%' LIMIT 1")
q1 "SYSTEM STOP REDUCE BLOCKING PARTS d.tc"; q2 "SYSTEM STOP REDUCE BLOCKING PARTS d.tc"
q1 "TRUNCATE TABLE d.tc"
check "the original partition has a drop range" "1" "$(q1 "SELECT count() > 0 FROM system.zookeeper WHERE path = '$ZTC/parts/all' AND name LIKE '%999999999%'")"
check "the patch partition has no drop range" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZTC/parts/$PP' AND name LIKE '%999999999%'")"

echo "== 18. a lost response of the publish (result unknown): it committed and is read"
mk ru "$WAYA, $LWS"; fill ru
q1 "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
R=$(q1 "UPDATE d.ru SET c1 = c1 + 1 WHERE 1 $LU" 2>&1)
q1 "SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op"
check "committed despite the lost response" "20" "$(wait_eq 9601 "SELECT countIf(c1 = id + 1) FROM d.ru SETTINGS apply_patch_parts = 1" 20 40)"

echo "== 19. TRUNCATE leaves no block number lock in a patch partition (agy M5)"
mk tl "$WAYA, $LWS"; ZTL=$Z; fill tl
q1 "UPDATE d.tl SET c1 = c1 + 1 WHERE 1 $LU"
wait_eq 9601 "SELECT count() > 0 FROM system.parts WHERE database = 'd' AND table = 'tl' AND active AND name LIKE 'patch-%'" 1 30 >/dev/null
PP=$(q1 "SELECT partition_id FROM system.parts WHERE database = 'd' AND table = 'tl' AND active AND name LIKE 'patch-%' LIMIT 1")
q1 "TRUNCATE TABLE d.tl"
check "no block lock in the patch partition" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZTL/block_numbers/$PP' AND name LIKE 'block-%'")"

echo "== 20. one UPDATE over two partitions creates both patch partitions in one publish"
mk mc "$WAYA, $LWS" "(id UInt64, a UInt64)" "PARTITION BY id % 2 ORDER BY id"; ZMC=$Z
for i in $(seq 0 19); do q1 "INSERT INTO d.mc (id, a) $S VALUES ($i, $i)"; done; wait_eq 9602 "SELECT count() FROM d.mc" 20 >/dev/null
q1 "UPDATE d.mc SET a = a + 1 WHERE 1 $LU"
check "two patch partitions created" "2" "$(wait_eq 9601 "SELECT count(DISTINCT partition_id) FROM system.parts WHERE database = 'd' AND table = 'mc' AND active AND name LIKE 'patch-%'" 2 30)"
check "both partitions applied" "20" "$(q1 "SELECT countIf(a = id + 1) FROM d.mc SETTINGS apply_patch_parts = 1")"

echo "== 21. update_sequential_consistency=0 vs a concurrent DETACH"
mk zc "$WAYA, $LWS"; fill zc
q1 "UPDATE d.zc SET c1 = c1 + 1 WHERE 1 SETTINGS enable_lightweight_update = 1, update_sequential_consistency = 0" &
UPID=$!
sleep 0.5
DET=$(q1 "ALTER TABLE d.zc DETACH PARTITION ID 'all'" 2>&1)
wait $UPID
sleep 2
if echo "$DET" | grep -q SUPPORT_IS_DISABLED; then
    check "DETACH refused: the patch was published first" "1" "$(q1 "SELECT count() > 0 FROM system.parts WHERE database = 'd' AND table = 'zc' AND active AND name LIKE 'patch-%'")"
else
    check "DETACH done: no patch for the detached source" "0" "$(q1 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'zc' AND active AND name LIKE 'patch-%'")"
fi

echo "== 22. the files of the patch parts are published by the same multi as their records"
mk om "$WAYA, $LWS" "(id UInt64, a UInt64)" "PARTITION BY id % 2 ORDER BY id"; ZOM=$Z
PDOM=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$ZOM' AND name = 'path_on_disk'"); PDOM=${PDOM%/}
for i in 0 1 2 3; do q1 "INSERT INTO d.om (id, a) $S VALUES ($i, $i)"; done
dirs() { q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/$PDOM' AND name LIKE 'patch-%'"; }
q1 "SYSTEM ENABLE FAILPOINT smt_add_part_sleep_after_add_before_commit"
q1 "UPDATE d.om SET a = a + 1 WHERE 1 $LU" > $T/om.out & UP=$!
SEEN=0; for _ in $(seq 1 8); do sleep 0.4; [ "$(dirs)" = 0 ] || SEEN=1; kill -0 $UP 2>/dev/null || break; done
wait $UP
q1 "SYSTEM DISABLE FAILPOINT smt_add_part_sleep_after_add_before_commit"
check "no patch directory before the publish, both after it" "0||2" "$SEEN|$(cat $T/om.out)|$(dirs)"
check "both partitions updated" "4" "$(q1 "SELECT countIf(a = id + 1) FROM d.om SETTINGS apply_patch_parts = 1")"
q1 "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
R=$(q1 "UPDATE d.om SET a = a + 1 WHERE 1 $LU")
q1 "SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op"
check "a lost answer of the publish is decided by the memo id" "|4" "$R|$(q1 "SELECT countIf(a = id + 2) FROM d.om SETTINGS apply_patch_parts = 1")"

echo "info: LOGICAL_ERROR in logs: $(cat $T/s1/server.err.log $T/s2/server.err.log | grep -c LOGICAL_ERROR)"
echo "PASS=$PASS FAIL=$FAIL"
