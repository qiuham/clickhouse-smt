#!/bin/bash
# Design step 5 (removal: outdated -> condemned -> PartsKillerThread -> BlobKiller, snapshot locks, SnapshotCleanerThread).
# Uses the step-2 directory and ports with its own copies of the server configurations:
#   s1: PartsKiller and SnapshotCleaner every hour (so they act on s2), no request size limit (big inserts go to s1);
#   s2: PartsKiller and SnapshotCleaner every second, a pool of 2 threads, Keeper client max_request_size = 65536 (the batch test).
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper
CFG5=$T/cfg5; rm -rf $CFG5; mkdir -p $CFG5; cp $CFG/*.xml $CFG5/
sed -i 's#</clickhouse>#<parts_kill_delay_period>3600</parts_kill_delay_period><parts_kill_delay_period_random_add>0</parts_kill_delay_period_random_add><snapshot_cleaner_period>3600</snapshot_cleaner_period></clickhouse>#' $CFG5/server1.xml
sed -i 's#</clickhouse>#<parts_kill_delay_period>1</parts_kill_delay_period><parts_kill_delay_period_random_add>0</parts_kill_delay_period_random_add><snapshot_cleaner_period>1</snapshot_cleaner_period><parts_killer_pool_size>2</parts_killer_pool_size></clickhouse>#' $CFG5/server2.xml
sed -i 's#<operation_timeout_ms>3000</operation_timeout_ms></zookeeper>#<operation_timeout_ms>3000</operation_timeout_ms><max_request_size>65536</max_request_size></zookeeper>#' $CFG5/server2.xml
CFG=$CFG5
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"
kc() { timeout 30 "$CH" keeper-client --host 127.0.0.1 --port 9681 -q "$1" 2>&1 < /dev/null; }
ev() { "$CH" client --port "$1" -q "SELECT value FROM system.events WHERE event = '$2'" 2>/dev/null < /dev/null | awk 'END {print $1+0}'; }
code_of() { echo "$1" | grep -o "([A-Z_]*)" | head -1; }
S="SETTINGS async_insert = 0"
FAST="old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
NOBG="max_bytes_to_merge_at_max_space_in_pool = 1, merge_selecting_sleep_ms = 300"
n=0
mk() {  # mk <table> <settings s1> <settings s2> [columns] [extra]: creates the table on both replicas (same UUID); Keeper path in $Z
    n=$((n+1)); U=$(printf "55555555-0000-4000-8000-%012d" $n)
    local cols=${4:-"(k UInt64)"} extra=${5:-"PARTITION BY tuple() ORDER BY k"}
    q1 "CREATE TABLE d.$1 UUID '$U' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"
    q2 "CREATE TABLE d.$1 UUID '$U' $cols ENGINE = SharedMergeTree $extra SETTINGS $3"
    Z="/clickhouse/tables/$U/default"
}
records() { q1 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.zookeeper WHERE path = '$1/$2' ORDER BY name)"; }
# dirs <Z> <part...>: how many of the part directories exist on the shared disk
dirs() {
    local z=$1; shift
    local pd; pd=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$z' AND name = 'path_on_disk'"); pd=${pd%/}
    local names; names=$(printf "'%s'," "$@"); names=${names%,}
    q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/$pd' AND name IN ($names)"
}
wait_q() {  # wait_q <query on s1> <expected> [seconds]
    wait_eq 9601 "$1" "$2" "${3:-30}"
}
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"

echo "== 1. the whole chain: merge -> outdated -> condemned -> directories removed -> objects to the dead queue -> BlobKiller"
mk a "$NOBG, $FAST" "$NOBG, $FAST"; ZA=$Z
for i in 1 2 3; do q1 "INSERT INTO d.a $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM d.a" 3 >/dev/null
check "three source directories" "3" "$(dirs $ZA all_0_0_0 all_1_1_0 all_2_2_0)"
R0=$(ev 9602 BlobKillerThreadRemovedBlobs); C0=$(ev 9601 SharedMergeTreeMergePartsMovedToCondemned); C0b=$(ev 9602 SharedMergeTreeMergePartsMovedToCondemned)
check "optimize" "" "$(q1 "OPTIMIZE TABLE d.a FINAL")"
check "outdated parts table answers" "1" "$(q1 "SELECT count() >= 0 FROM system.shared_merge_tree_outdated_parts")"
check "outdated batch confirmed and moved" "" "$(wait_q "SELECT arrayStringConcat(groupArray(name), ',') FROM system.zookeeper WHERE path = '$ZA/outdated_parts'" "" 30)"
check "moved-to-condemned event" "1" "$(M=$(( $(ev 9601 SharedMergeTreeMergePartsMovedToCondemned) + $(ev 9602 SharedMergeTreeMergePartsMovedToCondemned) - C0 - C0b )); [ $M -ge 3 ] && echo 1 || echo $M)"
check "condemned records removed" "" "$(wait_q "SELECT arrayStringConcat(groupArray(name), ',') FROM system.zookeeper WHERE path = '$ZA/condemned_parts'" "" 30)"
check "source directories removed, result kept" "0|1" "$(dirs $ZA all_0_0_0 all_1_1_0 all_2_2_0)|$(dirs $ZA all_0_2_1)"
check "rows on both" "6|6" "$(q1 "SELECT sum(k) FROM d.a")|$(q2 "SELECT sum(k) FROM d.a")"
check "BlobKiller removed the objects" "1" "$(for _ in $(seq 1 60); do R=$(ev 9602 BlobKillerThreadRemovedBlobs); R1=$(ev 9601 BlobKillerThreadRemovedBlobs); [ $((R + R1)) -gt $R0 ] && break; sleep 1; done; [ $((R + R1)) -gt $R0 ] && echo 1 || echo "$R0 -> $R/$R1")"
check "parts killer ran on s2" "1" "$([ $(ev 9602 SharedMergeTreePartsKillerRuns) -gt 0 ] && echo 1 || echo 0)"
check "parts scheduled one by one to the pool, timed there" "1|1" "$([ $(ev 9602 SharedMergeTreePartsKillerParts) -ge 3 ] && echo 1 || echo 0)|$([ $(ev 9602 SharedMergeTreePartsKillerPartsMicroseconds) -gt 0 ] && echo 1 || echo 0)"
check "outdated parts are forgotten locally" "0|0" "$(wait_eq 9601 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'a' AND NOT active" 0 20)|$(wait_eq 9602 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'a' AND NOT active" 0 20)"

echo "== 2a. regression: a long read on s2 holds the sources; removed only after the read"
mk r1 "$NOBG, $FAST" "$NOBG, $FAST"; ZR1=$Z
for p in 0 1 2; do q1 "INSERT INTO d.r1 $S SELECT number + $p * 10 FROM numbers(10)"; done
wait_eq 9602 "SELECT count() FROM d.r1" 30 >/dev/null
( q2 "SELECT sum(k) FROM d.r1 WHERE sleepEachRow(0.3) = 0 SETTINGS max_threads = 1, max_block_size = 1" 120 > $T/r1.read ) & READ=$!
sleep 1
q1 "OPTIMIZE TABLE d.r1 FINAL"
sleep 5
check "while the read runs: still outdated, nothing condemned" "1|" "$(q1 "SELECT count() > 0 FROM system.zookeeper WHERE path = '$ZR1/outdated_parts'")|$(records $ZR1 condemned_parts)"
check "while the read runs: source directories kept" "3" "$(dirs $ZR1 all_0_0_0 all_1_1_0 all_2_2_0)"
wait $READ
check "the long read saw all rows" "435" "$(cat $T/r1.read)"
check "after the read: removed" "0" "$(for _ in $(seq 1 60); do D=$(dirs $ZR1 all_0_0_0 all_1_1_0 all_2_2_0); [ "$D" = 0 ] && break; sleep 1; done; echo $D)"

echo "== 2b. regression: confirmation off; a long read on s2; nothing advances, data intact"
mk r2 "$NOBG, $FAST, shared_merge_tree_enable_outdated_parts_check = 0" "$NOBG, $FAST, shared_merge_tree_enable_outdated_parts_check = 0"; ZR2=$Z
for p in 0 1 2; do q1 "INSERT INTO d.r2 $S SELECT number + $p * 10 FROM numbers(10)"; done
wait_eq 9602 "SELECT count() FROM d.r2" 30 >/dev/null
( q2 "SELECT sum(k) FROM d.r2 WHERE sleepEachRow(0.3) = 0 SETTINGS max_threads = 1, max_block_size = 1" 120 > $T/r2.read ) & READ=$!
sleep 1
q1 "OPTIMIZE TABLE d.r2 FINAL"
wait $READ
sleep 5
check "the long read saw all rows" "435" "$(cat $T/r2.read)"
check "still outdated, nothing condemned, directories kept" "1||3" "$(q1 "SELECT count() > 0 FROM system.zookeeper WHERE path = '$ZR2/outdated_parts'")|$(records $ZR2 condemned_parts)|$(dirs $ZR2 all_0_0_0 all_1_1_0 all_2_2_0)"

echo "== 3. smt_outdated_parts_exception_response on both: nothing moves while the other replica answers with an error"
mk e "$NOBG, $FAST" "$NOBG, $FAST"; ZE=$Z
for i in 1 2; do q1 "INSERT INTO d.e $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM d.e" 2 >/dev/null
q1 "SYSTEM ENABLE FAILPOINT smt_outdated_parts_exception_response"; q2 "SYSTEM ENABLE FAILPOINT smt_outdated_parts_exception_response"
q1 "OPTIMIZE TABLE d.e FINAL"
sleep 6
check "not moved" "1|" "$(q1 "SELECT count() > 0 FROM system.zookeeper WHERE path = '$ZE/outdated_parts'")|$(records $ZE condemned_parts)"
q1 "SYSTEM DISABLE FAILPOINT smt_outdated_parts_exception_response"; q2 "SYSTEM DISABLE FAILPOINT smt_outdated_parts_exception_response"
check "moved and removed after it" "0" "$(for _ in $(seq 1 60); do D=$(dirs $ZE all_0_0_0 all_1_1_0); [ "$D" = 0 ] && break; sleep 1; done; echo $D)"

echo "== 4. snapshot locks (two snapshots interleaved on one part): held parts go to snapshot_parts; removed after the last unlock"
mk sn "$NOBG, $FAST" "$NOBG, $FAST"; ZSN=$Z; USN=$U
for i in 1 2; do q1 "INSERT INTO d.sn $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM d.sn" 2 >/dev/null
kc "touch /clickhouse/snapshot" >/dev/null; kc "touch /clickhouse/snapshot/$USN" >/dev/null
kc "create /clickhouse/snapshot/$USN/all_0_0_0 'A'" >/dev/null       # snapshot A locks all_0_0_0
check "snapshot lock created" "1" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/clickhouse/snapshot/$USN' AND name = 'all_0_0_0'")"
q1 "OPTIMIZE TABLE d.sn FINAL"
check "the locked part goes to snapshot_parts" "all_0_0_0" "$(wait_q "SELECT arrayStringConcat(groupArray(name), ',') FROM system.zookeeper WHERE path = '$ZSN/snapshot_parts'" all_0_0_0 40)"
check "the other one is removed, the locked one kept" "0|1" "$(for _ in $(seq 1 30); do D=$(dirs $ZSN all_1_1_0); [ "$D" = 0 ] && break; sleep 1; done; echo $D)|$(dirs $ZSN all_0_0_0)"
kc "set /clickhouse/snapshot/$USN/all_0_0_0 'A,B'" >/dev/null       # snapshot B locks it too
kc "set /clickhouse/snapshot/$USN/all_0_0_0 'B'" >/dev/null         # A unlocks: the lock stays for B
sleep 4
check "still locked by B: kept" "1|all_0_0_0" "$(dirs $ZSN all_0_0_0)|$(records $ZSN snapshot_parts)"
kc "rm /clickhouse/snapshot/$USN/all_0_0_0" >/dev/null               # B unlocks: no lock left
check "SnapshotCleaner removes it" "0|" "$(for _ in $(seq 1 30); do D=$(dirs $ZSN all_0_0_0); [ "$D" = 0 ] && break; sleep 1; done; echo $D)|$(wait_q "SELECT arrayStringConcat(groupArray(name), ',') FROM system.zookeeper WHERE path = '$ZSN/snapshot_parts'" "" 20)"
check "snapshot cleaner events" "1" "$([ $(ev 9602 SharedMergeTreeSnapshotPartsRemoved) -gt 0 ] && echo 1 || echo 0)"
check "rows" "3" "$(q1 "SELECT sum(k) FROM d.sn")"

echo "== 5. a broken condemned record is counted and kept; a lock held by someone else is a conflict"
mk b "$NOBG, $FAST" "$NOBG, $FAST"; ZB=$Z
q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('all_7_7_0', '$ZB/condemned_parts', 'garbage')"
# The record and its lock in one Keeper multi: the PartsKiller must not remove the record before the lock exists.
q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('all_8_8_0', '$ZB/condemned_parts', 'format version: 1\\npartition: all\\nrecord_czxid: 1\\nmoved_zxid: 1\\n'), ('lock', '$ZB/condemned_parts/all_8_8_0', 'someone')"
L0=$(ev 9602 SharedMergeTreeCondemnedPartsLockConflict)
sleep 4
check "broken record kept and shown" "all_7_7_0,all_8_8_0|1" "$(records $ZB condemned_parts)|$(q1 "SELECT broken FROM system.shared_merge_tree_condemned_parts WHERE table = 'b' AND part_name = 'all_7_7_0'")"
check "broken metric" "1" "$(q2 "SELECT value >= 1 FROM system.metrics WHERE metric = 'SharedMergeTreeBrokenCondemnedPartsInKeeper'")"
check "lock conflict counted" "1" "$([ $(ev 9602 SharedMergeTreeCondemnedPartsLockConflict) -gt $L0 ] && echo 1 || echo 0)"
kc "rm $ZB/condemned_parts/all_8_8_0/lock" >/dev/null
check "without the lock, the record (no directory) is removed" "all_7_7_0" "$(wait_q "SELECT arrayStringConcat(groupArray(name), ',') FROM system.zookeeper WHERE path = '$ZB/condemned_parts'" all_7_7_0 20)"
kc "rm $ZB/condemned_parts/all_7_7_0" >/dev/null

echo "== 6. ABA: a condemned record older than the directory of the same name (created again): the directory is kept"
mk ab "$NOBG, $FAST" "$NOBG, $FAST"; ZAB=$Z
q1 "INSERT INTO d.ab $S VALUES (5)"
wait_eq 9602 "SELECT count() FROM d.ab" 1 >/dev/null
q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('all_0_0_0', '$ZAB/condemned_parts', 'format version: 1\\npartition: all\\nrecord_czxid: 1\\nmoved_zxid: 1\\n')"
check "the stale record is removed" "" "$(wait_q "SELECT arrayStringConcat(groupArray(name), ',') FROM system.zookeeper WHERE path = '$ZAB/condemned_parts'" "" 20)"
check "the live directory and its data stay" "1|5|5" "$(dirs $ZAB all_0_0_0)|$(q1 "SELECT sum(k) FROM d.ab")|$(q2 "SELECT sum(k) FROM d.ab SETTINGS use_query_cache = 0")"
check "the active record stays" "all_0_0_0" "$(records $ZAB parts/all)"

echo "== 7. a part too big for one multi of s2 (max_request_size 65536): removed in batches; then a removal cut by a restart"
COLS=$(for c in $(seq 1 300); do printf ", c%d UInt8" $c; done)
mk w "$NOBG, $FAST, min_bytes_for_wide_part = 0" "$NOBG, $FAST, min_bytes_for_wide_part = 0" "(k UInt64$COLS, PROJECTION pk (SELECT c1, k ORDER BY c1))"; ZW=$Z
q1 "INSERT INTO d.w (k) $S VALUES (1)"; q1 "INSERT INTO d.w (k) $S VALUES (2)"
wait_eq 9602 "SELECT count() FROM d.w" 2 >/dev/null
q1 "OPTIMIZE TABLE d.w FINAL"
check "big sources removed" "0" "$(for _ in $(seq 1 90); do D=$(dirs $ZW all_0_0_0 all_1_1_0); [ "$D" = 0 ] && break; sleep 1; done; echo $D)"
# In the blobs.list mode (SMT_BLOBS=1) such a part is one node: it fits one multi, no batches are needed.
if [ "${SMT_BLOBS:-0}" = 1 ]; then
    check "blobs.list: removed in one multi on s2" "0" "$(grep -c 'too big for one multi' $T/s2/server.log)"
else
    check "removed in batches on s2" "1" "$(grep -q 'too big for one multi' $T/s2/server.log && echo 1 || echo 0)"
fi
check "rows" "3" "$(q1 "SELECT sum(k) FROM d.w")"
# The merged part becomes outdated by another merge; s2 is killed while it removes it in batches, then started again.
q1 "INSERT INTO d.w (k) $S VALUES (3)"
wait_eq 9602 "SELECT count() FROM d.w" 3 >/dev/null
B0=$(grep -c 'too big for one multi' $T/s2/server.log)
F0=$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/$(q1 "SELECT value FROM system.zookeeper WHERE path = '$ZW' AND name = 'path_on_disk'")all_0_1_1'")
q1 "OPTIMIZE TABLE d.w FINAL"
for _ in $(seq 1 600); do [ "$(grep -c 'too big for one multi' $T/s2/server.log)" -gt "$B0" ] && break; sleep 0.1; done
kill -9 "$(cat $T/s2.pid)" 2>/dev/null; rm -f $T/s2.pid
echo "info: s2 killed during the batches; files of all_0_1_1 before: $F0, left: $(q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/$(q1 "SELECT value FROM system.zookeeper WHERE path = '$ZW' AND name = 'path_on_disk'")all_0_1_1'")"
sleep 8   # the lock of the killed session goes away
start_server 2 || exit 1
check "after the restart: removed" "0" "$(for _ in $(seq 1 90); do D=$(dirs $ZW all_0_1_1 all_2_2_0); [ "$D" = 0 ] && break; sleep 1; done; echo $D)"
check "rows after the restart" "6|6" "$(q1 "SELECT sum(k) FROM d.w")|$(wait_eq 9602 "SELECT sum(k) FROM d.w" 6)"

echo "== 8. regression: s2 inactive twice with a short activation between (simulated: its host is set): the time starts again"
mk i "$NOBG, $FAST, shared_merge_tree_inactive_replica_cutoff_seconds = 12" "$NOBG, $FAST, shared_merge_tree_inactive_replica_cutoff_seconds = 12"; ZI=$Z
for v in 1 2; do q1 "INSERT INTO d.i $S VALUES ($v)"; done
wait_eq 9602 "SELECT count() FROM d.i" 2 >/dev/null
stop_pid $T/s2.pid
q1 "OPTIMIZE TABLE d.i FINAL"
sleep 7
check "s2 inactive for less than the cutoff: not moved" "" "$(records $ZI condemned_parts)"
HOST=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$ZI/replicas/s2' AND name = 'host'")
q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('host', '$ZI/replicas/s2', '$(echo "$HOST" | sed "s/'/\\\\'/g")')"
sleep 8   # past the first cutoff (15 s after the first stop), within the second one
check "inactive again since the activation: still not moved" "" "$(records $ZI condemned_parts)"
check "moved after the second cutoff" "all_0_0_0,all_1_1_0" "$(wait_q "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.zookeeper WHERE path = '$ZI/condemned_parts' ORDER BY name)" all_0_0_0,all_1_1_0 30)"
start_server 2 || exit 1
check "s2 back: removed, data right" "0|3" "$(for _ in $(seq 1 60); do D=$(dirs $ZI all_0_0_0 all_1_1_0); [ "$D" = 0 ] && break; sleep 1; done; echo $D)|$(wait_eq 9602 "SELECT sum(k) FROM d.i" 3)"

echo "== 9. tables created and dropped while the server threads run; the server stops cleanly"
churn() {  # churn <prefix>: tables created, written, merged and dropped on both replicas
    for round in 1 2 3 4 5; do
        local u; u=$(printf "57575757-0000-4000-8000-%04d%08d" $1 $round)
        for q in q1 q2; do $q "CREATE TABLE d.x$1_$round UUID '$u' (k UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS $FAST"; done
        q1 "INSERT INTO d.x$1_$round $S VALUES (1)"; q2 "INSERT INTO d.x$1_$round $S VALUES (2)"
        q1 "OPTIMIZE TABLE d.x$1_$round FINAL"
        q2 "DROP TABLE d.x$1_$round SYNC" 60; q1 "DROP TABLE d.x$1_$round SYNC" 60
    done > $T/churn.$1 2>&1
}
churn 1 & C1=$!; churn 2 & C2=$!; churn 3 & C3=$!
wait $C1 $C2 $C3
check "parallel create, merge, drop while the threads run: no errors" "" "$(cat $T/churn.1 $T/churn.2 $T/churn.3)"
check "server alive" "1|1" "$(q1 "SELECT 1")|$(q2 "SELECT 1")"
stop_pid $T/s2.pid; start_server 2 || exit 1
check "no crash in logs" "0" "$(grep -c 'Received signal' $T/s1/server.err.log $T/s2/server.err.log | awk -F: '{s += $2} END {print s}')"
check "outdated parts metric not negative" "1" "$(q2 "SELECT value >= 0 FROM system.metrics WHERE metric = 'SharedMergeTreeOutdatedPartsInKeeper'")"

echo "== 10. more than 5 parts of a batch have a condemned record of another instance: they stay, the others go (M6)"
mk cf "$NOBG, $FAST" "$NOBG, $FAST"; ZCF=$Z
for v in 1 2 3 4 5 6 7; do q1 "INSERT INTO d.cf $S VALUES ($v)"; done
wait_eq 9602 "SELECT count() FROM d.cf" 7 >/dev/null
# s2 (PartsKiller every second) is stopped while the records and their locks are written in two steps: otherwise it can take a
# record (older than the directory) away between the two inserts.
stop_pid $T/s2.pid
for p in all_0_0_0 all_1_1_0 all_2_2_0 all_3_3_0 all_4_4_0 all_5_5_0; do
    q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('$p', '$ZCF/condemned_parts', 'format version: 1\\npartition: all\\nrecord_czxid: 1\\nmoved_zxid: 1\\n')"
    q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('lock', '$ZCF/condemned_parts/$p', 'someone')"
done
check "six records with their locks" "6" "$(q1 "SELECT count() FROM system.zookeeper WHERE path IN ('$ZCF/condemned_parts/all_0_0_0', '$ZCF/condemned_parts/all_1_1_0', '$ZCF/condemned_parts/all_2_2_0', '$ZCF/condemned_parts/all_3_3_0', '$ZCF/condemned_parts/all_4_4_0', '$ZCF/condemned_parts/all_5_5_0') AND name = 'lock'")"
start_server 2 || exit 1
wait_eq 9602 "SELECT count() FROM d.cf" 7 >/dev/null
q1 "OPTIMIZE TABLE d.cf FINAL"
check "the free part goes, removed" "0" "$(for _ in $(seq 1 40); do D=$(dirs $ZCF all_6_6_0); [ "$D" = 0 ] && break; sleep 1; done; echo $D)"
check "the six stay outdated" "6" "$(q1 "SELECT count() FROM system.shared_merge_tree_outdated_parts WHERE table = 'cf'")"
for p in all_0_0_0 all_1_1_0 all_2_2_0 all_3_3_0 all_4_4_0 all_5_5_0; do kc "rmr $ZCF/condemned_parts/$p" >/dev/null; done
check "then all six are moved and removed" "0|0" "$(for _ in $(seq 1 60); do D=$(dirs $ZCF all_0_0_0 all_1_1_0 all_2_2_0 all_3_3_0 all_4_4_0 all_5_5_0); [ "$D" = 0 ] && break; sleep 1; done; echo $D)|$(q1 "SELECT count() FROM system.shared_merge_tree_outdated_parts WHERE table = 'cf'")"
check "rows" "28" "$(q1 "SELECT sum(k) FROM d.cf")"

echo "== 11. snapshot_cleaner_period = 0 on s2: two tables keep their snapshot parts; with a period again they are cleaned (M2)"
mk sa "$NOBG, $FAST" "$NOBG, $FAST"; ZSA=$Z; USA=$U
mk sb "$NOBG, $FAST" "$NOBG, $FAST"; ZSB=$Z; USB=$U
for t in sa sb; do for v in 1 2; do q1 "INSERT INTO d.$t $S VALUES ($v)"; done; done
wait_eq 9602 "SELECT count() FROM d.sb" 2 >/dev/null
stop_pid $T/s2.pid
sed -i 's#<snapshot_cleaner_period>1</snapshot_cleaner_period>#<snapshot_cleaner_period>0</snapshot_cleaner_period>#' $CFG/server2.xml
start_server 2 || exit 1
for u in $USA $USB; do kc "touch /clickhouse/snapshot/$u" >/dev/null; kc "create /clickhouse/snapshot/$u/all_0_0_0 'A'" >/dev/null; done
q1 "OPTIMIZE TABLE d.sa FINAL"; q1 "OPTIMIZE TABLE d.sb FINAL"
check "both locked parts go to snapshot_parts" "all_0_0_0|all_0_0_0" "$(wait_q "SELECT arrayStringConcat(groupArray(name), ',') FROM system.zookeeper WHERE path = '$ZSA/snapshot_parts'" all_0_0_0 40)|$(wait_q "SELECT arrayStringConcat(groupArray(name), ',') FROM system.zookeeper WHERE path = '$ZSB/snapshot_parts'" all_0_0_0 40)"
for u in $USA $USB; do kc "rm /clickhouse/snapshot/$u/all_0_0_0" >/dev/null; done
sleep 5
check "cleaner off: both kept" "1|1" "$(dirs $ZSA all_0_0_0)|$(dirs $ZSB all_0_0_0)"
stop_pid $T/s2.pid
sed -i 's#<snapshot_cleaner_period>0</snapshot_cleaner_period>#<snapshot_cleaner_period>1</snapshot_cleaner_period>#' $CFG/server2.xml
start_server 2 || exit 1
check "cleaner on again: both removed" "0|0" "$(for _ in $(seq 1 40); do D=$(dirs $ZSA all_0_0_0); E=$(dirs $ZSB all_0_0_0); [ "$D$E" = 00 ] && break; sleep 1; done; echo "$D|$E")"

echo "== 12. more condemned parts in one round than threads in the pool of s2 (2): all removed in that round, counted once"
mk pl "$NOBG, $FAST" "$NOBG, $FAST"; ZPL=$Z
for v in $(seq 1 12); do q1 "INSERT INTO d.pl $S VALUES ($v)"; done
wait_eq 9602 "SELECT count() FROM d.pl" 12 >/dev/null
P0=$(ev 9602 SharedMergeTreePartsKillerParts); K0=$(ev 9602 SharedMergeTreeCondemnedPartsRemoved)
q1 "OPTIMIZE TABLE d.pl FINAL"
NAMES=$(for v in $(seq 0 11); do printf "all_%d_%d_0 " $v $v; done)
check "all 12 sources removed" "0" "$(for _ in $(seq 1 60); do D=$(dirs $ZPL $NAMES); [ "$D" = 0 ] && break; sleep 1; done; echo $D)"
check "12 removed, each scheduled once" "12|12" "$(( $(ev 9602 SharedMergeTreeCondemnedPartsRemoved) - K0 ))|$(( $(ev 9602 SharedMergeTreePartsKillerParts) - P0 ))"
check "rows" "78" "$(q1 "SELECT sum(k) FROM d.pl")"

echo "== logs"
echo "info: LOGICAL_ERROR in logs: $(grep -c LOGICAL_ERROR $T/s1/server.err.log $T/s2/server.err.log | awk -F: '{s += $2} END {print s}')"
echo "PASS=$PASS FAIL=$FAIL"
