#!/bin/bash
# Structure-fix batch, round 1 of the external review: the loads of new parts (fetches) shared by the background rounds and
# the synchronous path, the return value of scheduleDataProcessingJob, TOO_MANY_PARTS by one partition.
# Uses the step-2 directory and ports with its own copies of the server configurations: s2 has a fetch pool of 1 thread,
# so that loads stay queued.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper
CFG6=$T/cfg6; rm -rf $CFG6; mkdir -p $CFG6; cp $CFG/*.xml $CFG6/
sed -i 's#</clickhouse>#<background_fetches_pool_size>1</background_fetches_pool_size></clickhouse>#' $CFG6/server2.xml
CFG=$CFG6
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"
ev() { "$CH" client --port "$1" -q "SELECT value FROM system.events WHERE event = '$2'" 2>/dev/null < /dev/null | awk 'END {print $1+0}'; }
S="SETTINGS async_insert = 0"
MANY="SETTINGS async_insert = 0, max_block_size = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0"
FAST="old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
NOBG="max_bytes_to_merge_at_max_space_in_pool = 1, merge_selecting_sleep_ms = 300"
n=0
mk() {  # mk <table> <settings s1> <settings s2> [columns] [extra]: creates the table on both replicas (same UUID); Keeper path in $Z
    n=$((n+1)); U=$(printf "66666666-0000-4000-8000-%012d" $n)
    local cols=${4:-"(k UInt64)"} extra=${5:-"PARTITION BY tuple() ORDER BY k"}
    q1 "CREATE TABLE d.$1 UUID '$U' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"
    q2 "CREATE TABLE d.$1 UUID '$U' $cols ENGINE = SharedMergeTree $extra SETTINGS $3"
    Z="/clickhouse/tables/$U/default"
}
fetches2() { q2 "SELECT count() FROM system.shared_merge_tree_fetches"; }
# queue <table>: 300 parts written on s1 while s2 does not update, then s2 updates; returns when s2 has loads in progress
queue() {
    q2 "SYSTEM STOP VIRTUAL PARTS UPDATE d.$1"
    q1 "INSERT INTO d.$1 $MANY SELECT number FROM numbers(300)"
    q2 "SYSTEM START VIRTUAL PARTS UPDATE d.$1"
    local f=0
    for _ in $(seq 1 200); do f=$(fetches2); [ "$f" -gt 0 ] 2>/dev/null && break; sleep 0.02; done
    echo "$f"
}
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"

echo "== 1. loads queued when the session is lost; after the reconnect all parts arrive, no load is left"
mk f "$NOBG" "$NOBG"
D0=$(ev 9602 SharedMergeTreeFetchDeduplicated)
F=$(queue f)
KP=$(cat $T/keeper.pid); kill -STOP "$KP"
check "loads in progress when the session was lost" "1" "$([ "$F" -gt 0 ] 2>/dev/null && echo 1 || echo "$F")"
L=$(q2 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'f' AND active")
echo "info: loads in progress $F, s2 active parts at the loss $L of 300"
sleep 12
kill -CONT "$KP"
check "s2 active again" "0" "$(wait_eq 9602 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 'f'" 0 90)"
check "s2 has all rows" "300" "$(wait_eq 9602 "SELECT count() FROM d.f" 300 90)"
check "s2 has all parts" "300" "$(q2 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'f' AND active")"
check "no load left" "0" "$(wait_eq 9602 "SELECT count() FROM system.shared_merge_tree_fetches" 0 20)"
check "rounds met loads in progress: FetchDeduplicated counted" "1" "$([ $(ev 9602 SharedMergeTreeFetchDeduplicated) -gt $D0 ] && echo 1 || echo 0)"
echo "info: FetchDeduplicated on s2 +$(( $(ev 9602 SharedMergeTreeFetchDeduplicated) - D0 ))"

echo "== 2. loads queued when the table is detached; after ATTACH all parts arrive"
mk g "$NOBG" "$NOBG"
F=$(queue g)
check "detach with loads in progress" "" "$(q2 "DETACH TABLE d.g SYNC")"
echo "info: loads in progress at the detach $F"
check "no load left after detach" "0" "$(fetches2)"
check "attach" "" "$(q2 "ATTACH TABLE d.g")"
check "s2 has all rows after attach" "300" "$(wait_eq 9602 "SELECT count() FROM d.g" 300 90)"
check "no load left after attach" "0" "$(wait_eq 9602 "SELECT count() FROM system.shared_merge_tree_fetches" 0 20)"

echo "== 3. a round that only switches (all loaded before) schedules nothing; scheduling goes on, later parts arrive"
mk h "$NOBG, $FAST" "$NOBG, $FAST, shared_merge_tree_parts_load_batch_size = 1"
q1 "INSERT INTO d.h $MANY SELECT number FROM numbers(3)"
check "s2 has the 3 parts (3 load rounds, then a switch)" "3" "$(wait_eq 9602 "SELECT count() FROM d.h" 3 30)"
J0=$(ev 9602 SharedMergeTreeScheduleDataProcessingJob); N0=$(ev 9602 SharedMergeTreeScheduleDataProcessingJobNothingToScheduled)
sleep 5
check "rounds go on when idle" "1|1" "$([ $(ev 9602 SharedMergeTreeScheduleDataProcessingJob) -gt $J0 ] && echo 1 || echo 0)|$([ $(ev 9602 SharedMergeTreeScheduleDataProcessingJobNothingToScheduled) -gt $N0 ] && echo 1 || echo 0)"
check "round timed" "1" "$([ $(ev 9602 SharedMergeTreeScheduleDataProcessingJobMicroseconds) -gt 0 ] && echo 1 || echo 0)"
q1 "INSERT INTO d.h $S VALUES (10)"
check "a later part arrives" "4" "$(wait_eq 9602 "SELECT count() FROM d.h" 4 20)"
q1 "OPTIMIZE TABLE d.h FINAL"
check "s2 switches to the merged part" "1" "$(wait_eq 9602 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'h' AND active" 1 30)"
check "s2 forgets the outdated parts" "0" "$(wait_eq 9602 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'h' AND NOT active" 0 40)"

echo "== 4. SYSTEM SYNC REPLICA while the background loads the same parts: no part loaded twice, removal not blocked"
mk c "$NOBG, $FAST" "$NOBG, $FAST, shared_merge_tree_parts_load_batch_size = 1"; ZC=$Z
E=0
for i in $(seq 1 10); do
    q1 "INSERT INTO d.c $MANY SELECT number + $((i * 100)) FROM numbers(4)"
    R=$(q2 "SYSTEM SYNC REPLICA d.c")
    [ -n "$R" ] && { E=1; echo "info: sync replica: $(echo "$R" | head -c 300)"; }
done
check "sync replica answered" "0" "$E"
check "s2 rows" "40" "$(q2 "SELECT count() FROM d.c")"
check "no part loaded twice (one local part per record)" "40" "$(q2 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'c' AND active")"
check "no load left" "0" "$(wait_eq 9602 "SELECT count() FROM system.shared_merge_tree_fetches" 0 20)"
q1 "OPTIMIZE TABLE d.c FINAL"
check "s2 switches to the merged part" "1" "$(wait_eq 9602 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'c' AND active" 1 30)"
check "s2 forgets the outdated parts" "0" "$(wait_eq 9602 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'c' AND NOT active" 0 40)"
check "outdated and condemned records removed" "|" "$(wait_eq 9601 "SELECT arrayStringConcat(groupArray(name), ',') FROM system.zookeeper WHERE path = '$ZC/outdated_parts'" "" 40)|$(wait_eq 9601 "SELECT arrayStringConcat(groupArray(name), ',') FROM system.zookeeper WHERE path = '$ZC/condemned_parts'" "" 40)"

echo "== 5. frequent inserts into one partition: s2 keeps switching while they go on (no livelock)"
mk e "$FAST" "$FAST, shared_merge_tree_parts_load_batch_size = 2"
(for i in $(seq 1 300); do timeout 20 "$CH" client --port 9601 -q "INSERT INTO d.e $S VALUES ($i)" >/dev/null 2>&1 < /dev/null; sleep 0.05; done) &
sleep 8; C1=$(q2 "SELECT count() FROM d.e"); sleep 6; C2=$(q2 "SELECT count() FROM d.e"); sleep 6; C3=$(q2 "SELECT count() FROM d.e")
echo "info: s2 rows while writing: $C1, $C2, $C3 (s1 now $(q1 "SELECT count() FROM d.e"))"
check "s2 advances while writing" "1" "$([ "$C1" -gt 0 ] && [ "$C2" -gt "$C1" ] && [ "$C3" -gt "$C2" ] && echo 1 || echo 0)"
wait
check "s2 catches up after the writes" "300" "$(wait_eq 9602 "SELECT count() FROM d.e" 300 60)"

echo "== 6. TOO_MANY_PARTS by one partition: count and size of the same partition (a big part elsewhere does not lift the limit)"
TMP="$NOBG, parts_to_throw_insert = 5, parts_to_delay_insert = 0, max_avg_part_size_for_too_many_parts = 100000, shared_merge_tree_use_too_many_parts_count_from_virtual_parts = 1"
mk m "$TMP" "$TMP" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
q1 "INSERT INTO d.m $S SELECT bitOr(rand64(), 1) FROM numbers(1000000)"
for i in 1 2 3 4 5; do q1 "INSERT INTO d.m $S VALUES ($((i * 2)))"; done
q1 "SYSTEM SYNC REPLICA d.m"; q2 "SYSTEM SYNC REPLICA d.m"
echo "info: partitions on s1: $(q1 "SELECT arrayStringConcat(groupArray(concat(partition_id, ':', toString(c), ':', toString(b))), ' ') FROM (SELECT partition_id, count() c, sum(bytes_on_disk) b FROM system.parts WHERE database = 'd' AND table = 'm' AND active GROUP BY partition_id ORDER BY partition_id)")"
R=$(q1 "INSERT INTO d.m $S VALUES (100)")
check "s1 rejects the 6th part of partition 0" "1" "$(echo "$R" | grep -c 'TOO_MANY_PARTS')"
echo "info: $(echo "$R" | grep -o 'Too many parts ([^)]*)' | head -1)"
R=$(q2 "INSERT INTO d.m $S VALUES (102)")
check "s2 rejects too" "1" "$(echo "$R" | grep -c 'TOO_MANY_PARTS')"

echo "== 7. (round 2) the partition is created again while an old plan is still running: the parts loaded for the new"
echo "   instance stay (each record instance is loaded once), s2 ends with the new instance"
kc() { timeout 30 "$CH" keeper-client --host 127.0.0.1 --port 9681 -q "$1" 2>&1 < /dev/null; }
mk p "$NOBG" "$NOBG, shared_merge_tree_parts_load_batch_size = 4"; ZP=$Z
L0=$(ev 9602 SharedMergeTreeSelectPartsForFullFetchParts)
(while [ ! -f $T/sync.stop ]; do timeout 120 "$CH" client --port 9602 -q "SYSTEM SYNC REPLICA d.p" >/dev/null 2>&1 < /dev/null; done) &
SY=$!
rm -f $T/sync.stop
for i in $(seq 1 8); do
    q1 "INSERT INTO d.p $MANY SELECT number + $((i * 1000)) FROM numbers(30)"
    sleep 0.3
    kc "rmr '$ZP/parts/all'" >/dev/null; kc "rmr '$ZP/block_numbers/all'" >/dev/null
    q1 "INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 VALUES ('parts', '$ZP', ''), ('virtual_parts', '$ZP', '')"
    q1 "INSERT INTO d.p $MANY SELECT number + $((i * 1000 + 500)) FROM numbers(30)"
    sleep 0.3
done
touch $T/sync.stop; wait $SY; rm -f $T/sync.stop
EXP=$(q1 "SELECT sum(k) FROM d.p")
check "s1 has the last instance only" "30|$((30 * 8500 + 435))" "$(q1 "SELECT count() FROM d.p")|$EXP"
check "s2 ends with the same rows" "$EXP" "$(wait_eq 9602 "SELECT sum(k) FROM d.p" "$EXP" 60)"
check "s2 parts are those of the last instance" "30" "$(q2 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'p' AND active")"
check "no load left" "0" "$(wait_eq 9602 "SELECT count() FROM system.shared_merge_tree_fetches" 0 20)"
L=$(( $(ev 9602 SharedMergeTreeSelectPartsForFullFetchParts) - L0 ))
echo "info: background loads on s2 $L for 480 record instances"
check "no record instance loaded twice by the background (loads <= 480)" "1" "$([ $L -le 480 ] && echo 1 || echo $L)"

echo "PASS=$PASS FAIL=$FAIL"
