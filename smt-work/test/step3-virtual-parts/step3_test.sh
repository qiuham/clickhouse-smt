#!/bin/bash
# Design step 3 (virtual parts, two-stage update) tests. Uses the step-2 configuration, ports and directory.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"
kc() { timeout 30 "$CH" keeper-client --host 127.0.0.1 --port 9681 -q "$1" 2>&1 < /dev/null; }
ev() { "$CH" client --port "$1" -q "SELECT value FROM system.events WHERE event = '$2'" 2>/dev/null < /dev/null | awk 'END {print $1+0}'; }

U=22222222-0000-4000-8000-000000000001; ZP=/clickhouse/tables/$U/default
U2=22222222-0000-4000-8000-000000000002; ZP2=/clickhouse/tables/$U2/default
for q in q1 q2; do
    $q "CREATE DATABASE d ENGINE = Atomic"
    $q "CREATE TABLE d.v UUID '$U' (k UInt64) ENGINE = SharedMergeTree PARTITION BY k % 2 ORDER BY k"
    $q "CREATE TABLE d.rm UUID '$U2' (k UInt64) ENGINE = SharedMergeTree PARTITION BY k % 2 ORDER BY k"
done
S="SETTINGS async_insert = 0"

echo "== 1. a write into an existing partition only is seen by the other replica at once (regression, design 11 step 3)"
q1 "INSERT INTO d.v $S VALUES (2)"
check "first write seen" "1" "$(wait_eq 9602 "SELECT count() FROM d.v" 1)"
START=$(date +%s%N)
q1 "INSERT INTO d.v $S VALUES (4)"
check "second write into the same partition seen" "2" "$(wait_eq 9602 "SELECT count() FROM d.v" 2 10)"
MS=$(( ($(date +%s%N) - START) / 1000000 ))
check "seen within 2 seconds" "1" "$([ $MS -lt 2000 ] && echo 1 || echo $MS)"
echo "info: seen after $MS ms"

echo "== 2. system.virtual_parts and system.shared_merge_tree_fetches"
check "virtual parts on s2" "0_0_0_0 Part Active 0|0_1_1_0 Part Active 0" \
    "$(q2 "SELECT arrayStringConcat(groupArray(concat(name, ' ', type, ' ', state, ' ', toString(metadata_version))), '|') FROM (SELECT * FROM system.virtual_parts WHERE database = 'd' AND table = 'v' ORDER BY name)")"
check "fetches table answers" "0" "$(q2 "SELECT count() FROM system.shared_merge_tree_fetches")"

echo "== 3. a pure Set of a record is found (takeover and KILL change records this way)"
FC0=$(ev 9602 SharedMergeTreeVirtualPartsUpdatesFromZooKeeperPartitions)
q1 "INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 VALUES ('0_1_1_0', '$ZP/parts/0', 'format version: 1\\nmetadata_version: 7\\n'), ('0', '$ZP/parts', ''), ('virtual_parts', '$ZP', '')"
check "s2 sees the new record value" "7" "$(wait_eq 9602 "SELECT metadata_version FROM system.virtual_parts WHERE table = 'v' AND name = '0_1_1_0'" 7)"
check "the partition was read again" "1" "$(FC1=$(ev 9602 SharedMergeTreeVirtualPartsUpdatesFromZooKeeperPartitions); [ $FC1 -gt $FC0 ] && echo 1 || echo "$FC0->$FC1")"
CC0=$(ev 9602 SharedMergeTreeVirtualPartsUpdatesFromZooKeeperPartitionsFromCache)
q1 "INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 VALUES ('virtual_parts', '$ZP', '')"
sleep 2
check "a notification without a change is served from the cache" "1" "$(CC1=$(ev 9602 SharedMergeTreeVirtualPartsUpdatesFromZooKeeperPartitionsFromCache); [ $CC1 -gt $CC0 ] && echo 1 || echo "$CC0->$CC1")"
q1 "INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 VALUES ('0_1_1_0', '$ZP/parts/0', 'format version: 1\\nmetadata_version: 0\\n'), ('0', '$ZP/parts', ''), ('virtual_parts', '$ZP', '')"

echo "== 4. STOP VIRTUAL PARTS UPDATE: new writes are not seen; START: seen"
check "stop" "" "$(q2 "SYSTEM STOP VIRTUAL PARTS UPDATE d.v")"
q1 "INSERT INTO d.v $S VALUES (6)"
sleep 3
check "not seen while stopped" "2" "$(q2 "SELECT count() FROM d.v")"
check "not in virtual parts while stopped" "0" "$(q2 "SELECT count() FROM system.virtual_parts WHERE table = 'v' AND name = '0_2_2_0'")"
check "start" "" "$(q2 "SYSTEM START VIRTUAL PARTS UPDATE d.v")"
check "seen after start" "3" "$(wait_eq 9602 "SELECT count() FROM d.v" 3)"

echo "== 5. SYSTEM SYNC REPLICA: PULL refreshes only the virtual parts, the default (LIGHTWEIGHT) also the local parts"
q2 "SYSTEM STOP VIRTUAL PARTS UPDATE d.v"
q1 "INSERT INTO d.v $S VALUES (8)"
check "sync replica pull" "" "$(q2 "SYSTEM SYNC REPLICA d.v PULL")"
check "after PULL: in virtual parts, still loading" "Loading" "$(q2 "SELECT state FROM system.virtual_parts WHERE table = 'v' AND name = '0_3_3_0'")"
check "after PULL: not read yet" "3" "$(q2 "SELECT count() FROM d.v")"
check "sync replica" "" "$(q2 "SYSTEM SYNC REPLICA d.v")"
check "after SYNC REPLICA: read" "4" "$(q2 "SELECT count() FROM d.v")"
q1 "INSERT INTO d.v $S VALUES (10)"
check "sync replica lightweight" "" "$(q2 "SYSTEM SYNC REPLICA d.v LIGHTWEIGHT")"
check "after LIGHTWEIGHT: read" "5" "$(q2 "SELECT count() FROM d.v")"
q2 "SYSTEM START VIRTUAL PARTS UPDATE d.v"

echo "== 6. a record removed from Keeper: the part leaves the working set of both replicas, its files stay"
q1 "INSERT INTO d.rm $S VALUES (1)"
q1 "INSERT INTO d.rm $S VALUES (3)"
q1 "INSERT INTO d.rm $S VALUES (2)"
check "rm: seen" "3" "$(wait_eq 9602 "SELECT count() FROM d.rm" 3)"
echo "info: rm: $(kc "rm '$ZP2/parts/1/1_0_0_0'")"
q1 "INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 VALUES ('1', '$ZP2/parts', ''), ('virtual_parts', '$ZP2', '')"
check "rm: s2 drops the part" "5" "$(wait_eq 9602 "SELECT sum(k) FROM d.rm" 5)"
check "rm: s1 drops the part" "5" "$(wait_eq 9601 "SELECT sum(k) FROM d.rm" 5)"
check "rm: Outdated on s2, not removed" "Outdated" "$(q2 "SELECT _state FROM system.parts WHERE table = 'rm' AND name = '1_0_0_0'")"
check "rm: files stay on the shared disk" "1" "$(q1 "SELECT count() > 0 FROM system.zookeeper WHERE path = '/$SMT_RUN/' || (SELECT value FROM system.zookeeper WHERE path = '$ZP2' AND name = 'path_on_disk') || '1_0_0_0'")"
echo "== 7. a whole partition removed from Keeper (as FORGET or empty-partition cleanup would): its parts leave"
echo "info: rmr: $(kc "rmr '$ZP2/parts/1'") $(kc "rmr '$ZP2/block_numbers/1'")"
q1 "INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 VALUES ('parts', '$ZP2', ''), ('virtual_parts', '$ZP2', '')"
check "partition gone on s2" "2" "$(wait_eq 9602 "SELECT sum(k) FROM d.rm" 2)"
check "virtual parts of the partition gone" "0" "$(q2 "SELECT count() FROM system.virtual_parts WHERE table = 'rm' AND partition_id = '1'")"
q1 "INSERT INTO d.rm $S VALUES (5)"
check "the partition is created again (block numbers from 0 again, over the old directory) and seen" "7" "$(wait_eq 9602 "SELECT sum(k) FROM d.rm" 7)"

echo "== 8. a restarted replica loads the current set at once"
stop_pid $T/s2.pid; start_server 2 || exit 1
check "s2 after restart (v)" "30" "$(wait_eq 9602 "SELECT sum(k) FROM d.v" 30 30)"
check "s2 after restart (rm)" "7" "$(q2 "SELECT sum(k) FROM d.rm")"

echo "== 9. read your writes under concurrent writes into new and existing partitions on both replicas (local commit protection)"
for q in q1 q2; do $q "CREATE TABLE d.rw UUID '22222222-0000-4000-8000-000000000003' (k UInt64, r UInt8) ENGINE = SharedMergeTree PARTITION BY k % 7 ORDER BY k"; done
writer() {  # $1 = port, $2 = replica number; each insert must be readable at once on the same server
    local bad=0
    for i in $(seq 1 30); do
        k=$(( $2 * 1000 + i ))
        timeout 60 "$CH" client --port $1 -q "INSERT INTO d.rw SETTINGS async_insert = 0 VALUES ($k, $2)" < /dev/null
        [ "$(timeout 60 "$CH" client --port $1 -q "SELECT count() FROM d.rw WHERE k = $k" < /dev/null)" = 1 ] || bad=$((bad + 1))
    done
    echo $bad > $T/rw$2.bad
}
writer 9601 1 & W1=$!
writer 9602 2 & W2=$!
wait $W1 $W2
check "s1 read its own writes at once" "0" "$(cat $T/rw1.bad)"
check "s2 read its own writes at once" "0" "$(cat $T/rw2.bad)"
q1 "SYSTEM SYNC REPLICA d.rw"; q2 "SYSTEM SYNC REPLICA d.rw"
check "s1 sees all after SYNC REPLICA" "60" "$(q1 "SELECT count() FROM d.rw")"
check "s2 sees all after SYNC REPLICA" "60" "$(q2 "SELECT count() FROM d.rw")"

echo "== 10. only the shared partition node removed (block numbers stay): the next insert creates a new instance of it"
q1 "INSERT INTO d.rm SETTINGS async_insert = 0 VALUES (9)"
check "rm before: s2" "16" "$(wait_eq 9602 "SELECT sum(k) FROM d.rm" 16)"
echo "info: rmr: $(kc "rmr '$ZP2/parts/1'")"
q1 "INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 VALUES ('parts', '$ZP2', ''), ('virtual_parts', '$ZP2', '')"
check "partition 1 gone on s2" "2" "$(wait_eq 9602 "SELECT sum(k) FROM d.rm" 2)"
check "insert into the removed partition" "" "$(q1 "INSERT INTO d.rm SETTINGS async_insert = 0 VALUES (11)")"
check "seen on s1" "13" "$(wait_eq 9601 "SELECT sum(k) FROM d.rm" 13)"
check "seen on s2" "13" "$(wait_eq 9602 "SELECT sum(k) FROM d.rm" 13)"

echo "info: LOGICAL_ERROR in logs: $(cat $T/s1/server.err.log $T/s2/server.err.log | grep -c LOGICAL_ERROR)"
echo "PASS=$PASS FAIL=$FAIL"
