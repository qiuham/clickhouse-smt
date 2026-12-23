#!/bin/bash
# Design step 8 (ALTER, mutations, KILL MUTATION, lightweight delete, TTL) tests.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"
kc() { timeout 30 "$CH" keeper-client --host 127.0.0.1 --port 9681 -q "$1" 2>&1 < /dev/null; }
S="SETTINGS async_insert = 0"
M1="SETTINGS mutations_sync = 1"
A1="SETTINGS alter_sync = 1"
FAST="old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, reduce_blocking_parts_sleep_ms = 100"
# Way A (the replica selects merges and part mutations itself) and way B (the coordinator assigns them), short periods.
WAYA="$FAST, shared_merge_tree_enable_coordinated_merges = 0, merge_selecting_sleep_ms = 300"
WAYB="$FAST, merge_selecting_sleep_ms = 300, shared_merge_tree_merge_coordinator_election_check_period_ms = 1000, shared_merge_tree_merge_coordinator_fetch_fresh_metadata_period_ms = 1000, shared_merge_tree_merge_coordinator_max_period_ms = 500, shared_merge_tree_merge_worker_regular_timeout_ms = 1000"
n=0
mk() {  # mk <table> <settings> [columns] [extra]
    n=$((n+1)); local u; u=$(printf "88888888-0000-4000-8008-%012d" $n)
    local cols=${3:-"(k UInt64, v String)"} extra=${4:-"PARTITION BY k % 2 ORDER BY k"}
    q1 "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"
    q2 "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"
    Z="/clickhouse/tables/$u/default"
}
fill() { for i in 1 2 3 4 5 6; do q1 "INSERT INTO d.$1 (k, v) $S VALUES ($i, 'x$i')"; done; wait_eq 9602 "SELECT count() FROM d.$1" 6 >/dev/null; }
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"

echo "== 1. a pure structure ALTER: both replicas apply it; alter_sync = 2 waits for replicas/<r>/metadata_version"
mk a "$WAYA"; ZA=$Z; fill a
check "add column (alter_sync = 2)" "" "$(q1 "ALTER TABLE d.a ADD COLUMN w UInt32 DEFAULT 7 SETTINGS alter_sync = 2")"
check "both replicas at version 1" "1|1" "$(q1 "SELECT value FROM system.zookeeper WHERE path = '$ZA/replicas/s1' AND name = 'metadata_version'")|$(q1 "SELECT value FROM system.zookeeper WHERE path = '$ZA/replicas/s2' AND name = 'metadata_version'")"
check "s2 reads the new column" "42" "$(q2 "SELECT sum(w) FROM d.a")"
check "a replica behind cannot publish: comment and settings are local" "" "$(q1 "ALTER TABLE d.a MODIFY COMMENT 'c'")"

echo "== 2. ALTER UPDATE / DELETE (way A): mutations_sync = 1, system.mutations, both replicas read the result"
check "update" "" "$(q1 "ALTER TABLE d.a UPDATE v = 'u' WHERE k <= 3 $M1")"
check "s1 rows updated" "3" "$(q1 "SELECT countIf(v = 'u') FROM d.a")"
check "s2 rows updated" "3" "$(wait_eq 9602 "SELECT countIf(v = 'u') FROM d.a" 3 30)"
check "mutation done on both" "1|1" "$(q1 "SELECT min(is_done) FROM system.mutations WHERE database = 'd' AND table = 'a'")|$(wait_eq 9602 "SELECT min(is_done) FROM system.mutations WHERE database = 'd' AND table = 'a'" 1 30)"
check "delete" "" "$(q1 "ALTER TABLE d.a DELETE WHERE k = 6 $M1")"
check "rows after delete" "5|5" "$(q1 "SELECT count() FROM d.a")|$(wait_eq 9602 "SELECT count() FROM d.a" 5 30)"
check "the entries in Keeper" "2" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZA/mutations'")"

echo "== 3. ALTER with a data part (MODIFY COLUMN type, way B): the structure and the data change; both replicas"
mk b "$WAYB" "(k UInt64, v String, n UInt64 DEFAULT k)"; ZB=$Z; fill b
check "modify column" "" "$(q1 "ALTER TABLE d.b MODIFY COLUMN n UInt32 $A1")"
check "type on both" "UInt32|UInt32" "$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'b' AND name = 'n'")|$(wait_eq 9602 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'b' AND name = 'n'" UInt32 30)"
check "the parts are rewritten (mutation done)" "1" "$(wait_eq 9601 "SELECT min(is_done) FROM system.mutations WHERE database = 'd' AND table = 'b'" 1 60)"
check "rows" "21|21" "$(q1 "SELECT sum(n) FROM d.b")|$(wait_eq 9602 "SELECT sum(n) FROM d.b" 21 30)"
check "update with way B" "" "$(q1 "ALTER TABLE d.b UPDATE v = 'b' WHERE 1 $M1")"
check "way B result" "6|6" "$(q1 "SELECT countIf(v = 'b') FROM d.b")|$(wait_eq 9602 "SELECT countIf(v = 'b') FROM d.b" 6 30)"

echo "== 4. consecutive ALTERs: ADD, RENAME, DROP; the other replica follows the versions in order"
check "add" "" "$(q1 "ALTER TABLE d.b ADD COLUMN c UInt8 DEFAULT 1 $A1")"
check "rename" "" "$(q1 "ALTER TABLE d.b RENAME COLUMN c TO c2 $A1")"
check "drop" "" "$(q1 "ALTER TABLE d.b DROP COLUMN c2 $A1")"
check "s2 at the last version" "4" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$ZB/replicas/s2' AND name = 'metadata_version'" 4 60)"
check "s2 columns" "k,v,n" "$(wait_eq 9602 "SELECT arrayStringConcat(groupArray(name), ',') FROM system.columns WHERE database = 'd' AND table = 'b'" "k,v,n" 30)"

echo "== 5. lightweight DELETE (lightweight_deletes_sync 2 waits locally only, with a warning)"
check "delete from" "" "$(q1 "DELETE FROM d.b WHERE k = 1")"
check "rows" "5|5" "$(q1 "SELECT count() FROM d.b")|$(wait_eq 9602 "SELECT count() FROM d.b" 5 30)"

echo "== 6. KILL MUTATION: is_killed in the entry, the parts are not mutated, the entry ends"
mk k "$WAYA"; ZK=$Z; fill k
q1 "SYSTEM STOP MERGES d.k"; q2 "SYSTEM STOP MERGES d.k"
q1 "ALTER TABLE d.k UPDATE v = 'killed' WHERE 1 SETTINGS mutations_sync = 0"
MID=$(q1 "SELECT DISTINCT mutation_id FROM system.mutations WHERE database = 'd' AND table = 'k'")
check "kill" "1" "$(q1 "KILL MUTATION WHERE database = 'd' AND table = 'k' SYNC" | grep -c "$MID")"
check "entry is killed in Keeper" "1" "$(q1 "SELECT value LIKE '%is killed: 1%' FROM system.zookeeper WHERE path = '$ZK/mutations' AND name = '$MID'")"
check "killed on both" "1|1" "$(q1 "SELECT max(is_killed) FROM system.mutations WHERE database = 'd' AND table = 'k'")|$(wait_eq 9602 "SELECT max(is_killed) FROM system.mutations WHERE database = 'd' AND table = 'k'" 1 30)"
q1 "SYSTEM START MERGES d.k"; q2 "SYSTEM START MERGES d.k"
sleep 3
check "not applied" "0|0" "$(q1 "SELECT countIf(v = 'killed') FROM d.k")|$(q2 "SELECT countIf(v = 'killed') FROM d.k")"
check "kill again: idempotent" "0" "$(q1 "KILL MUTATION WHERE mutation_id = '$MID' AND table = 'k' SYNC" 2>&1 | grep -c Exception)"

echo "== 7. the order: block numbers then the entry; a later entry has larger block numbers in every partition"
mk o "$WAYA"; ZO=$Z; fill o
q1 "SYSTEM STOP MERGES d.o"; q2 "SYSTEM STOP MERGES d.o"
( q1 "ALTER TABLE d.o UPDATE v = 'p' WHERE k = 1 SETTINGS mutations_sync = 0" >/dev/null ) &
( q2 "ALTER TABLE d.o UPDATE v = 'q' WHERE k = 2 SETTINGS mutations_sync = 0" >/dev/null ) &
wait
check "two entries" "2" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZO/mutations'")"
check "the later entry has larger numbers in both partitions" "1" "$(q1 "SELECT (groupArray(block_numbers.number)[1][1] < groupArray(block_numbers.number)[2][1]) AND (groupArray(block_numbers.number)[1][2] < groupArray(block_numbers.number)[2][2]) FROM (SELECT DISTINCT mutation_id, block_numbers.number FROM system.mutations WHERE database = 'd' AND table = 'o' ORDER BY mutation_id)")"
q1 "SYSTEM START MERGES d.o"; q2 "SYSTEM START MERGES d.o"
check "both applied" "p|q" "$(wait_eq 9601 "SELECT v FROM d.o WHERE k = 1" p 60)|$(wait_eq 9601 "SELECT v FROM d.o WHERE k = 2" q 60)"

echo "== 8. a committing block number below the version keeps the mutation unfinished"
mk w "$WAYA"; ZW=$Z; fill w
q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('block-0', '$ZW/block_numbers/0', '')"
q1 "ALTER TABLE d.w UPDATE v = 'w' WHERE 1 SETTINGS mutations_sync = 0"
sleep 4
check "parts of both partitions mutated, the mutation is not done" "6|0" "$(wait_eq 9601 "SELECT countIf(v = 'w') FROM d.w" 6 60)|$(q1 "SELECT min(is_done) FROM system.mutations WHERE database = 'd' AND table = 'w'")"
kc "rm '$ZW/block_numbers/0/block-0'" >/dev/null
check "done after the lock is gone" "1" "$(wait_eq 9601 "SELECT min(is_done) FROM system.mutations WHERE database = 'd' AND table = 'w'" 1 30)"

echo "== 9. an old mutation does not apply to a new instance of the partition (DROP + FORGET, then the same partition again)"
mk f "$WAYA"; ZF=$Z; fill f
# The entry stays unfinished (a lock in partition 1); partition 0 is dropped, forgotten and written again.
q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('block-0', '$ZF/block_numbers/1', '')"
q1 "SYSTEM STOP MERGES d.f"; q2 "SYSTEM STOP MERGES d.f"
q1 "ALTER TABLE d.f DELETE WHERE k = 2 SETTINGS mutations_sync = 0"
q1 "ALTER TABLE d.f DROP PARTITION 0"
wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZF/parts/0'" 0 30 >/dev/null
# FORGET refuses while the replica still holds parts of the partition in memory (outdated ones too, MergeTreeData).
wait_eq 9601 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'f' AND partition_id = '0'" 0 30 >/dev/null
check "forget" "" "$(q1 "ALTER TABLE d.f FORGET PARTITION 0")"
# The old directories go first (an insert skips block numbers whose directory is still on the shared disk): the new part then
# gets a block number below the version of the old entry in that partition.
PDF=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$ZF' AND name = 'path_on_disk'"); PDF=${PDF%/}
wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/$PDF' AND name LIKE '0\\_%'" 0 120 >/dev/null
q1 "INSERT INTO d.f (k, v) $S VALUES (2, 'new')"
check "the new part has a block number below the old version" "1" "$(q1 "SELECT max_block_number < 3 FROM system.parts WHERE database = 'd' AND table = 'f' AND active AND partition_id = '0'")"
q1 "SYSTEM START MERGES d.f"; q2 "SYSTEM START MERGES d.f"
sleep 4
check "the new row of the new instance stays" "1|1" "$(q1 "SELECT count() FROM d.f WHERE k = 2")|$(wait_eq 9602 "SELECT count() FROM d.f WHERE k = 2" 1 30)"
check "its part is not mutated" "0" "$(q1 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'f' AND active AND partition_id = '0' AND data_version != min_block_number")"
kc "rm '$ZF/block_numbers/1/block-0'" >/dev/null

echo "== 10. truncation keeps finished_mutations_to_keep entries"
mk t "$WAYA, finished_mutations_to_keep = 2"; ZT=$Z; fill t
for i in 1 2 3 4; do q1 "ALTER TABLE d.t UPDATE v = 't$i' WHERE 1 $M1"; done
check "at most 2 entries left" "1" "$(for _ in $(seq 1 60); do c=$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZT/mutations'"); [ "$c" -le 2 ] && break; sleep 1; done; [ "$c" -le 2 ] && echo 1 || echo $c)"
check "data" "6" "$(q1 "SELECT countIf(v = 't4') FROM d.t")"

echo "== 11. a replica offline during an ALTER catches up when it starts"
mk r "$WAYA"; ZR=$Z; fill r
stop_pid $T/s2.pid
q1 "ALTER TABLE d.r ADD COLUMN z UInt8 DEFAULT 3 $A1"
q1 "ALTER TABLE d.r MODIFY COLUMN z UInt16 $A1"
start_server 2 || exit 1
check "s2 has the column of the last version" "UInt16" "$(wait_eq 9602 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'r' AND name = 'z'" UInt16 60)"
check "s2 version" "2" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$ZR/replicas/s2' AND name = 'metadata_version'" 2 30)"

echo "== 12. settings: index_granularity may change on SharedMergeTree; TTL TO DISK is refused"
check "modify index_granularity" "" "$(q1 "ALTER TABLE d.r MODIFY SETTING index_granularity = 4096")"
check "TTL TO DISK refused" "1" "$(q1 "ALTER TABLE d.r MODIFY TTL toDate('2000-01-01') + toIntervalDay(k) TO DISK 'smt_disk'" 2>&1 | grep -c NOT_IMPLEMENTED)"
check "MODIFY TTL materializes (the rows are expired)" "0|0" "$(q1 "ALTER TABLE d.r MODIFY TTL toDate('2000-01-01') + toIntervalDay(k) SETTINGS mutations_sync = 1, alter_sync = 1"; q1 "SELECT count() FROM d.r")|$(wait_eq 9602 "SELECT count() FROM d.r" 0 60)"

echo "== 13. empty-partition cleanup (shared_merge_tree_empty_partition_lifetime = 1)"
mk e "$FAST, shared_merge_tree_empty_partition_lifetime = 1"; ZE=$Z; fill e
q1 "ALTER TABLE d.e DROP PARTITION 0"
check "partition nodes removed" "0|0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZE/parts' AND name = '0'" 0 40)|$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZE/block_numbers' AND name = '0'" 0 40)"
check "the other partition stays" "9" "$(q1 "SELECT sum(k) FROM d.e")"

echo "== 14. ALTER ADD / MODIFY COLUMN while both replicas insert: only the structure ABORTED may be retried with the same token"
mk c "$WAYA" "(k UInt64, v String DEFAULT 'c', n UInt32 DEFAULT 1)"; ZC=$Z
STRUCTURE_ABORTED='The structure of the table changed during the insert'
structure_writer() {  # structure_writer <table> <port> <from> <count> <token prefix>
    local table=$1 port=$2 from=$3 count=$4 tag=$5
    local errors=$T/${tag}_other_errors aborts=$T/${tag}_aborted
    : > $errors; : > $aborts
    for i in $(seq $from $(($from + $count - 1))); do
        local sql="INSERT INTO d.$table (k) SETTINGS async_insert = 0, insert_deduplication_token = '$tag-$i' VALUES ($i)"
        local out rc structure_retries=0
        out=$(timeout 120 "$CH" client --port $port -q "$sql" 2>&1 < /dev/null); rc=$?
        while [ $rc -ne 0 ] && [ $structure_retries -lt 4 ] && echo "$out" | grep -q ABORTED && echo "$out" | grep -Fq "$STRUCTURE_ABORTED"; do
            echo "$i" >> $aborts
            structure_retries=$((structure_retries + 1))
            out=$(timeout 120 "$CH" client --port $port -q "$sql" 2>&1 < /dev/null); rc=$?
        done
        if [ $rc -ne 0 ] || [ -n "$out" ]; then
            printf 'key=%s rc=%s\n%s\n' "$i" "$rc" "$out" >> $errors
        fi
    done
}
structure_writer c 9601 1000 200 step8-c-s1 & W1=$!
structure_writer c 9602 2000 200 step8-c-s2 & W2=$!
sleep 1
q1 "ALTER TABLE d.c ADD COLUMN w UInt8 DEFAULT 5 $A1"
q1 "ALTER TABLE d.c MODIFY COLUMN n UInt64 $A1"
q1 "ALTER TABLE d.c RENAME COLUMN v TO v2 $A1"
wait $W1 $W2
check "no error other than the retried structure ABORTED" "0" "$(cat $T/step8-c-s1_other_errors $T/step8-c-s2_other_errors | grep -c .)"
check "no INSERT was refused because of the ALTERs" "0" "$(cat $T/step8-c-s1_aborted $T/step8-c-s2_aborted | grep -c .)"
check "all rows and keys exactly once on both" "400|400|639800|400" "$(wait_eq 9601 "SELECT count() FROM d.c" 400 60)|$(wait_eq 9602 "SELECT count() FROM d.c" 400 60)|$(q1 "SELECT sum(k) FROM d.c")|$(q1 "SELECT count(DISTINCT k) FROM d.c")"
check "the new structure reads" "2000|400|UInt64" "$(q1 "SELECT sum(w) FROM d.c")|$(q1 "SELECT countIf(v2 = 'c') FROM d.c")|$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'c' AND name = 'n'")"

echo "== 15. way B: ALTER DELETE and KILL MUTATION"
mk bd "$WAYB"; fill bd
check "delete (way B)" "5|5" "$(q1 "ALTER TABLE d.bd DELETE WHERE k = 1 $M1"; q1 "SELECT count() FROM d.bd")|$(wait_eq 9602 "SELECT count() FROM d.bd" 5 30)"
q1 "SYSTEM STOP MERGES d.bd"; q2 "SYSTEM STOP MERGES d.bd"
q1 "ALTER TABLE d.bd UPDATE v = 'killed' WHERE 1 SETTINGS mutations_sync = 0"
check "kill (way B)" "1" "$(q1 "KILL MUTATION WHERE database = 'd' AND table = 'bd' AND is_done = 0 SYNC" | grep -c 'bd')"
q1 "SYSTEM START MERGES d.bd"; q2 "SYSTEM START MERGES d.bd"
sleep 4
check "killed not applied (way B)" "0|0" "$(q1 "SELECT countIf(v = 'killed') FROM d.bd")|$(q2 "SELECT countIf(v = 'killed') FROM d.bd")"

echo "== 16. a pure structure ALTER wakes the other replica by the metadata watch (default cleanup_delay_period, truncation off)"
# No $FAST: cleanup_delay_period stays at its default (30 s), finished_mutations_to_keep = 0 turns the truncation poll off, and the
# idle parts update is the default (3600 s): the only fast path is the watch on {table}/metadata.
mk m3 "shared_merge_tree_enable_coordinated_merges = 0, merge_selecting_sleep_ms = 300, finished_mutations_to_keep = 0"; ZM3=$Z; fill m3
sleep 4
check "add column propagates without the cleanup poll" "42" "$(q1 "ALTER TABLE d.m3 ADD COLUMN w UInt32 DEFAULT 7 $A1"; wait_eq 9602 "SELECT sum(w) FROM d.m3" 42 20)"

echo "== 17. an ordinary merge does not cross an incomplete mutation (M1)"
mk m1 "$WAYA" "(k UInt64, v String)" "ORDER BY k"; ZM1=$Z
q1 "INSERT INTO d.m1 (k, v) $S VALUES (1, 'a'), (2, 'b'), (3, 'c')"
q1 "SYSTEM STOP MERGES d.m1"; q2 "SYSTEM STOP MERGES d.m1"
q1 "ALTER TABLE d.m1 UPDATE v = 'm' WHERE 1 SETTINGS mutations_sync = 0"
q1 "INSERT INTO d.m1 (k, v) $S VALUES (4, 'd'), (5, 'e'), (6, 'f')"
q1 "SYSTEM START MERGES d.m1"; q2 "SYSTEM START MERGES d.m1"
check "the mutation finishes" "1" "$(wait_eq 9601 "SELECT min(is_done) FROM system.mutations WHERE database = 'd' AND table = 'm1'" 1 60)"
sleep 3
check "rows inserted after the mutation were not mutated" "3" "$(q1 "SELECT countIf(v != 'm') FROM d.m1 WHERE k > 3")"
check "rows before it were mutated" "3" "$(q1 "SELECT countIf(v = 'm') FROM d.m1 WHERE k <= 3")"

echo "== 18. ALTER 1 with data (incomplete) then ALTER 2: no deadlock, both versions apply"
mk m2 "$WAYA" "(k UInt64, v String, n UInt64 DEFAULT k)"; ZM2=$Z; fill m2
q1 "SYSTEM STOP MERGES d.m2"; q2 "SYSTEM STOP MERGES d.m2"
q1 "ALTER TABLE d.m2 MODIFY COLUMN n UInt32 SETTINGS alter_sync = 0"
q1 "ALTER TABLE d.m2 ADD COLUMN w UInt8 DEFAULT 9 SETTINGS alter_sync = 0"
q1 "SYSTEM START MERGES d.m2"; q2 "SYSTEM START MERGES d.m2"
check "the data stage of the first ALTER finishes" "1" "$(wait_eq 9601 "SELECT min(is_done) FROM system.mutations WHERE database = 'd' AND table = 'm2'" 1 60)"
check "both replicas at version 2" "2|2" "$(q1 "SELECT value FROM system.zookeeper WHERE path = '$ZM2/replicas/s1' AND name = 'metadata_version'")|$(q1 "SELECT value FROM system.zookeeper WHERE path = '$ZM2/replicas/s2' AND name = 'metadata_version'")"
check "the type and the new column" "UInt32|54" "$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'm2' AND name = 'n'")|$(wait_eq 9602 "SELECT sum(w) FROM d.m2" 54 60)"

echo "== 19. a lagging replica fails its own ALTER fast (no self-deadlock, M4)"
mk m4 "$WAYA" "(k UInt64, v String, n UInt64 DEFAULT k)"; ZM4=$Z; fill m4
q1 "SYSTEM STOP MERGES d.m4"; q2 "SYSTEM STOP MERGES d.m4"
q1 "ALTER TABLE d.m4 MODIFY COLUMN n UInt32 SETTINGS alter_sync = 0"   # metadata v1 + M1 (unfinished: merges stopped)
wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$ZM4/replicas/s1' AND name = 'metadata_version'" 1 60 >/dev/null
q1 "ALTER TABLE d.m4 ADD COLUMN w UInt8 DEFAULT 9 SETTINGS alter_sync = 0"   # metadata v2
# Both replicas stall at v1 while M1 is unfinished. An ALTER from a behind replica must fail fast with CANNOT_ASSIGN_ALTER,
# not self-deadlock for 60 s on the alter lock (M4).
check "CANNOT_ASSIGN_ALTER, not a 60 s deadlock" "1" "$(timeout 15 "$CH" client --port 9602 -q "ALTER TABLE d.m4 ADD COLUMN z UInt8 SETTINGS alter_sync = 0" 2>&1 < /dev/null | grep -c CANNOT_ASSIGN_ALTER)"
q1 "SYSTEM START MERGES d.m4"; q2 "SYSTEM START MERGES d.m4"

echo "== 20. DROP + ADD of the same name and DROP + RENAME during continuous writes (M8)"
mk c2 "$WAYA" "(k UInt64, v String DEFAULT 'x', a String DEFAULT 'old', b String DEFAULT 'b')"
structure_writer c2 9601 3000 60 step8-c2-s1 & W1=$!
structure_writer c2 9602 4000 60 step8-c2-s2 & W2=$!
sleep 1
q1 "ALTER TABLE d.c2 DROP COLUMN a $A1"
q1 "ALTER TABLE d.c2 ADD COLUMN a Int32 DEFAULT 42 $A1"
q1 "ALTER TABLE d.c2 DROP COLUMN b $A1"
q1 "ALTER TABLE d.c2 RENAME COLUMN v TO b $A1"
wait $W1 $W2
check "no error other than the retried structure ABORTED (c2)" "0" "$(cat $T/step8-c2-s1_other_errors $T/step8-c2-s2_other_errors | grep -c .)"
check "all rows and keys exactly once on both" "120|120|423540|120" "$(wait_eq 9601 "SELECT count() FROM d.c2" 120 30)|$(wait_eq 9602 "SELECT count() FROM d.c2" 120 30)|$(q1 "SELECT sum(k) FROM d.c2")|$(q1 "SELECT count(DISTINCT k) FROM d.c2")"
check "a is Int32 and all rows got the new default" "120" "$(q1 "SELECT countIf(a = 42) FROM d.c2")"
check "b is the renamed v (not the dropped b)" "120" "$(q1 "SELECT countIf(b = 'x') FROM d.c2")"
check "a type" "Int32" "$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'c2' AND name = 'a'")"

echo "== 21. IN PARTITION <expr> is stored as PARTITION ID and applies only to that partition (S6)"
mk ip "$WAYA"; ZIP=$Z; fill ip
q1 "ALTER TABLE d.ip UPDATE v = 'p' IN PARTITION 0 WHERE 1 $M1"
check "only partition 0 was mutated" "3|0" "$(q1 "SELECT countIf(v = 'p') FROM d.ip WHERE k % 2 = 0")|$(q1 "SELECT countIf(v = 'p') FROM d.ip WHERE k % 2 = 1")"
check "the entry stores IN PARTITION ID" "1" "$(q1 "SELECT value LIKE '%PARTITION ID%' FROM system.zookeeper WHERE path = '$ZIP/mutations'")"

echo "== 22. a failed mutation with mutations_sync = 1 throws and shows in system.mutations"
mk f1 "$WAYA"; fill f1
check "mutations_sync = 1 reports the failure" "1" "$(q1 "ALTER TABLE d.f1 UPDATE v = toUInt64(v) WHERE 1 $M1" | grep -c Exception)"
check "the failure is shown in system.mutations" "1" "$(q1 "SELECT latest_fail_reason != '' FROM system.mutations WHERE database = 'd' AND table = 'f1'")"

echo "== 23. table_readonly: no modifications, the setting can be turned off again"
mk tr "$WAYA"; fill tr
check "MODIFY SETTING table_readonly" "" "$(q1 "ALTER TABLE d.tr MODIFY SETTING table_readonly = 1" 2>&1)"
TR=$(q1 "SELECT count() FROM d.tr")
for c in "INSERT INTO d.tr (k) VALUES (1)" "OPTIMIZE TABLE d.tr FINAL" "ALTER TABLE d.tr DELETE WHERE 1" "ALTER TABLE d.tr ADD COLUMN zz UInt8" "ALTER TABLE d.tr DROP PARTITION ID '0'" "TRUNCATE TABLE d.tr"; do
  check "refused: $c" "1" "$(q1 "$c" 2>&1 | grep -c TABLE_IS_PERMANENTLY_READ_ONLY)"
done
check "the data is still there" "$TR" "$(q1 "SELECT count() FROM d.tr")"
check "MODIFY SETTING table_readonly = 0" "" "$(q1 "ALTER TABLE d.tr MODIFY SETTING table_readonly = 0" 2>&1)"
check "writable again" "" "$(q1 "INSERT INTO d.tr (k) VALUES (1)" 2>&1)"

echo "== 24. way B: ALTER with data (incomplete) then a second ALTER"
mk m2b "$WAYB" "(k UInt64, v String, n UInt64 DEFAULT k)"; ZM2B=$Z; fill m2b
q1 "SYSTEM STOP MERGES d.m2b"; q2 "SYSTEM STOP MERGES d.m2b"
q1 "ALTER TABLE d.m2b MODIFY COLUMN n UInt32 SETTINGS alter_sync = 0"
q1 "ALTER TABLE d.m2b ADD COLUMN w UInt8 DEFAULT 9 SETTINGS alter_sync = 0"
q1 "SYSTEM START MERGES d.m2b"; q2 "SYSTEM START MERGES d.m2b"
check "the first ALTER finishes (way B)" "1" "$(wait_eq 9601 "SELECT min(is_done) FROM system.mutations WHERE database = 'd' AND table = 'm2b'" 1 60)"
check "both replicas at version 2, type UInt32" "2|UInt32" "$(q1 "SELECT value FROM system.zookeeper WHERE path = '$ZM2B/replicas/s1' AND name = 'metadata_version'")|$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'm2b' AND name = 'n'")"

echo "== 25. a burst of data + metadata ALTERs with concurrent writes: the structure never rolls back, no data stage is skipped"
mk m5 "$WAYA" "(k UInt64, v String DEFAULT 'x', n UInt64 DEFAULT k)"; ZM5=$Z
structure_writer m5 9601 5000 60 step8-m5-s1 & W1=$!
structure_writer m5 9602 6000 60 step8-m5-s2 & W2=$!
sleep 1
q1 "ALTER TABLE d.m5 MODIFY COLUMN n UInt32 $A1"
q1 "ALTER TABLE d.m5 ADD COLUMN w UInt8 DEFAULT 9 $A1"
q1 "ALTER TABLE d.m5 MODIFY COLUMN n UInt64 $A1"
wait $W1 $W2
check "no error other than the retried structure ABORTED (m5)" "0" "$(cat $T/step8-m5-s1_other_errors $T/step8-m5-s2_other_errors | grep -c .)"
echo "info: section 25 retried structure ABORTED: $(cat $T/step8-m5-s1_aborted $T/step8-m5-s2_aborted | grep -c .)"
check "all rows and keys exactly once on both" "120|120|663540|120" "$(wait_eq 9601 "SELECT count() FROM d.m5" 120 30)|$(wait_eq 9602 "SELECT count() FROM d.m5" 120 30)|$(q1 "SELECT sum(k) FROM d.m5")|$(q1 "SELECT count(DISTINCT k) FROM d.m5")"
check "the last type wins on both (no rollback)" "UInt64|UInt64" "$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'm5' AND name = 'n'")|$(wait_eq 9602 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'm5' AND name = 'n'" UInt64 60)"
check "both replicas at the last version" "3|3" "$(q1 "SELECT value FROM system.zookeeper WHERE path = '$ZM5/replicas/s1' AND name = 'metadata_version'")|$(q1 "SELECT value FROM system.zookeeper WHERE path = '$ZM5/replicas/s2' AND name = 'metadata_version'")"
check "the new column reads" "1080" "$(q1 "SELECT sum(w) FROM d.m5")"

check "no LOGICAL_ERROR in either server" "0" "$(cat $T/s1/server.err.log $T/s2/server.err.log | grep -c LOGICAL_ERROR)"
echo "PASS=$PASS FAIL=$FAIL"
