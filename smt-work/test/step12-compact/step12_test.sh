#!/bin/bash
# Design step 12 (blobs.list parts, the compact outdated format) tests.
# Same workload on a table with shared_merge_tree_use_blobs_list_for_parts = 0 and one with = 1; Keeper node counts compared.
# s2 has a Keeper client max_request_size of 262144 (the size-limit case).
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper
CFG12=$T/cfg12; rm -rf $CFG12; mkdir -p $CFG12; cp $CFG/*.xml $CFG12/
sed -i 's#<operation_timeout_ms>3000</operation_timeout_ms></zookeeper>#<operation_timeout_ms>3000</operation_timeout_ms><max_request_size>262144</max_request_size></zookeeper>#' $CFG12/server2.xml
# The disk metadata cache lives 120 s here (the base config has 5 s): section 13 restarts s1 (about 30 s) and the restarted replica
# must still find the parts' metadata cached on s2.
sed -i 's#<metadata_cache_cleanup_interval>5</metadata_cache_cleanup_interval>#<metadata_cache_cleanup_interval>120</metadata_cache_cleanup_interval>#' $CFG12/server1.xml $CFG12/server2.xml
sed -i 's#</clickhouse>#<parts_kill_delay_period>2</parts_kill_delay_period><parts_kill_delay_period_random_add>0</parts_kill_delay_period_random_add><snapshot_cleaner_period>2</snapshot_cleaner_period></clickhouse>#' $CFG12/server1.xml $CFG12/server2.xml
CFG=$CFG12
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"
kc() { timeout 30 "$CH" keeper-client --host 127.0.0.1 --port 9681 -q "$1" 2>&1 < /dev/null; }
ev() { "$CH" client --port "$1" -q "SELECT value FROM system.events WHERE event = '$2'" 2>/dev/null < /dev/null | awk 'END {print $1+0}'; }
evs() { echo $(( $(ev 9601 "$1") + $(ev 9602 "$1") )); }
S="SETTINGS async_insert = 0"
FAST="old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
NOBG="max_bytes_to_merge_at_max_space_in_pool = 1, merge_selecting_sleep_ms = 300"
WIDE="min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"
ON="shared_merge_tree_use_blobs_list_for_parts = 1, shared_merge_tree_blobs_list_inline_file_max_bytes = 256"
OFF="shared_merge_tree_use_blobs_list_for_parts = 0"
COLS="(k UInt64, v String, w UInt64, PROJECTION p (SELECT k, w ORDER BY w))"
LWD="lightweight_mutation_projection_mode = 'rebuild'"
n=0
mk() {  # mk <table> <settings> [columns] [extra]: both replicas, same UUID; $Z = Keeper path, $PD = directory on the disk
    n=$((n+1)); local u; u=$(printf "12121212-0000-4000-8000-%012d" $n)
    local cols=${3:-$COLS} extra=${4:-"PARTITION BY k % 2 ORDER BY k"}
    q1 "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"
    q2 "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"
    Z="/clickhouse/tables/$u/default"
    PD=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z' AND name = 'path_on_disk'"); PD=${PD%/}
}
nodes() { kc "get_all_children_number '/$SMT_RUN/$1'" | tail -1; }        # nodes under a disk path
direct() { kc "get_direct_children_number '/$SMT_RUN/$1'" | tail -1; }
haslist() { q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/$1' AND name = 'blobs.list'"; }
active() { q1 "SELECT arrayStringConcat(groupArray(name), ' ') FROM (SELECT name FROM system.parts WHERE database = 'd' AND table = '$1' AND active ORDER BY name)"; }
hash() { "$CH" client --port "$1" -q "SELECT count(), sum(cityHash64(k, v, w)) FROM d.$2" 2>&1 < /dev/null; }
refcounts() { direct "_blob_manager/refcount"; }
settled() {  # settled <Z>: no outdated or condemned record left and the refcount count stable for 3 s
    wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path IN ('$1/outdated_parts', '$1/condemned_parts')" 0 120 >/dev/null
    local a b; for _ in $(seq 1 40); do a=$(refcounts); sleep 3; b=$(refcounts); [ "$a" = "$b" ] && break; done
}
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"

echo "== 1. same workload, both formats: 20 Wide parts with a projection"
mk off "$OFF, $WIDE, $NOBG, $FAST, $LWD"; ZOFF=$Z; PDOFF=$PD
mk on "$ON, $WIDE, $NOBG, $FAST, $LWD"; ZON=$Z; PDON=$PD
P0=$(evs SharedMergeTreeBlobsListPartsWritten); I0=$(evs SharedMergeTreeBlobsListInlineFilesWritten)
for i in $(seq 0 9); do
    for t in off on; do q1 "INSERT INTO d.$t $S SELECT number + $i * 100, toString(number), number % 13 FROM numbers(100)"; done
done
check "same data (s1)" "$(hash 9601 off)" "$(hash 9601 on)"
check "same data (s2)" "$(wait_eq 9602 "SELECT count(), sum(cityHash64(k, v, w)) FROM d.off" "$(hash 9601 off)")" "$(wait_eq 9602 "SELECT count(), sum(cityHash64(k, v, w)) FROM d.on" "$(hash 9601 off)")"
PARTS=$(q1 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'on' AND active")
check "20 parts" "20" "$PARTS"
FIRST=$(active on | cut -d' ' -f1)
check "a blobs.list part has one Keeper child" "1|1" "$(direct "$PDON/$FIRST")|$(haslist "$PDON/$FIRST")"
check "a plain part has no blobs.list" "0" "$(haslist "$PDOFF/$FIRST")"
NOFF=$(nodes $PDOFF); NON=$(nodes $PDON)
echo "info nodes: per-file $NOFF, blobs.list $NON (20 parts)"
check "blobs.list: 2 nodes per part (+ detached, format_version.txt)" "1" "$([ "$NON" -le $((PARTS * 2 + 4)) ] && echo 1 || echo "$NON")"
check "blobs.list uses far fewer nodes" "1" "$([ "$NON" -gt 0 ] && [ $((NOFF / NON)) -ge 5 ] && echo 1 || echo "$NOFF/$NON")"
check "parts-written event" "1" "$([ $(( $(evs SharedMergeTreeBlobsListPartsWritten) - P0 )) -ge 20 ] && echo 1 || echo 0)"
check "small files inline" "1" "$([ $(( $(evs SharedMergeTreeBlobsListInlineFilesWritten) - I0 )) -gt 0 ] && echo 1 || echo 0)"
check "projection read (a directory inside blobs.list)" "$(q1 "SELECT count() FROM d.off WHERE w = 5")" "$(q1 "SELECT count() FROM d.on WHERE w = 5 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1")"

echo "== 2. merge: the result is a blobs.list part, sources removed"
for t in off on; do q1 "ALTER TABLE d.$t MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 161061273600"; q1 "OPTIMIZE TABLE d.$t FINAL"; done
check "same data after merge" "$(hash 9601 off)" "$(hash 9601 on)"
M=$(active on | cut -d' ' -f1)
check "merged part is blobs.list" "1" "$(haslist "$PDON/$M")"
check "old directories removed" "2" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/$PDON' AND match(name, '^[01]_')" 2 90)"

echo "== 3. mutation: unchanged columns are shared (refcount), then released"
# The sources of the mutation hold the shared objects until they are removed: the outdated parts are not confirmed
# (shared_merge_tree_enable_outdated_parts_check = 0) on both replicas while the refcount nodes are looked at, so they are not released before the check (the outdated parts live
# 1 s here); the setting below lets them go. The cleanup round that was already running is waited out before the baseline.
for t in off on; do for q in q1 q2; do $q "ALTER TABLE d.$t MODIFY SETTING shared_merge_tree_enable_outdated_parts_check = 0"; done; done
sleep 3
SB0=$(evs SharedMergeTreeBlobRefCounterSharedBlobs); RC0=$(refcounts)
for t in off on; do check "alter update $t" "" "$(q1 "ALTER TABLE d.$t UPDATE v = concat(v, 'x') WHERE k % 3 = 0 SETTINGS mutations_sync = 2")"; done
RC1=$(refcounts)
check "refcount nodes appeared" "1" "$([ "$RC1" -gt "$RC0" ] && echo 1 || echo "$RC0 -> $RC1")"
check "same data after mutation" "$(hash 9601 off)" "$(hash 9601 on)"
check "shared-blobs event" "1" "$([ $(( $(evs SharedMergeTreeBlobRefCounterSharedBlobs) - SB0 )) -gt 0 ] && echo 1 || echo 0)"
for t in off on; do for q in q1 q2; do $q "ALTER TABLE d.$t MODIFY SETTING shared_merge_tree_enable_outdated_parts_check = 1"; done; done
check "mutated part is blobs.list" "1" "$(haslist "$PDON/$(active on | cut -d' ' -f1)")"
check "projection still read after the mutation (hard-linked projection directory)" "$(q1 "SELECT count() FROM d.off WHERE w = 5")" "$(q1 "SELECT count() FROM d.on WHERE w = 5 SETTINGS optimize_use_projections = 1, force_optimize_projection = 1")"
check "refcount nodes released when the sources go" "$RC0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/refcount'" "$RC0" 90)"
check "refcount metric answers" "1" "$(q1 "SELECT count() FROM system.metrics WHERE metric = 'SharedMergeTreeBlobRefCounterNodes'")"

echo "== 4. lightweight delete, REPLACE PARTITION, DETACH/ATTACH"
for t in off on; do q1 "DELETE FROM d.$t WHERE k < 50 SETTINGS lightweight_deletes_sync = 2"; done
check "same data after delete" "$(hash 9601 off)" "$(hash 9601 on)"
mk src "$ON, $WIDE, $FAST"
q1 "INSERT INTO d.src $S SELECT number * 2 + 5000, 'r', 0 FROM numbers(50)"
check "replace partition 0 (blobs.list -> blobs.list)" "" "$(q1 "ALTER TABLE d.on REPLACE PARTITION 0 FROM d.src")"
check "rows after replace" "1" "$([ "$(q1 "SELECT countIf(v = 'r') FROM d.on")" = 50 ] && echo 1 || echo 0)"
check "src still readable (shares the objects)" "50" "$(q1 "SELECT count() FROM d.src")"
H=$(hash 9601 on)
check "detach partition 1" "" "$(q1 "ALTER TABLE d.on DETACH PARTITION 1")"
D=$(q1 "SELECT name FROM system.zookeeper WHERE path = '/$SMT_RUN/$PDON/detached' LIMIT 1")
check "detached part is blobs.list (no detached/blobs.list)" "1|0" "$(haslist "$PDON/detached/$D")|$(haslist "$PDON/detached")"
check "attach partition 1" "" "$(q1 "ALTER TABLE d.on ATTACH PARTITION 1")"
check "same data after detach/attach" "$H" "$(hash 9601 on)"

echo "== 5. FREEZE WITH NAME on both replicas at once; UNFREEZE releases the shares"
settled $ZON; RC1=$(refcounts)
( q1 "ALTER TABLE d.on FREEZE WITH NAME 'f1'" > $T/f12.1 2>&1 ) & ( q2 "ALTER TABLE d.on FREEZE WITH NAME 'f2'" > $T/f12.2 2>&1 ) & wait
check "both freezes succeed" "|" "$(cat $T/f12.1)|$(cat $T/f12.2)"
SP=$(q1 "SELECT name FROM system.zookeeper WHERE path = '/$SMT_RUN/shadow/f1/$PDON' LIMIT 1")
check "frozen part is blobs.list" "1|1" "$(haslist "shadow/f1/$PDON/$SP")|$(direct "shadow/f1/$PDON/$SP")"
check "frozen part shares objects" "1" "$([ "$(refcounts)" -gt "$RC1" ] && echo 1 || echo 0)"
check "freeze again: read-only already, nothing conflicts" "" "$(q1 "ALTER TABLE d.on FREEZE WITH NAME 'f3'")"
for f in f1 f2 f3; do q1 "ALTER TABLE d.on UNFREEZE WITH NAME '$f'" >/dev/null; done
check "unfreeze releases the shares" "$RC1" "$(for _ in $(seq 1 30); do R=$(refcounts); [ "$R" = "$RC1" ] && break; sleep 1; done; echo "$R")"
check "data intact after unfreeze" "$H" "$(hash 9601 on)"

echo "== 6. turning the setting on: old parts stay per-file, mutated and merged parts are blobs.list (objects copied)"
mk tog "$OFF, $WIDE, $NOBG, $FAST"; PDT=$PD
for i in 1 2; do q1 "INSERT INTO d.tog $S SELECT number + $i * 1000, 'a', 1 FROM numbers(100)"; done
OLD=$(active tog | cut -d' ' -f1)
check "modify setting on" "" "$(q1 "ALTER TABLE d.tog MODIFY SETTING shared_merge_tree_use_blobs_list_for_parts = 1")"
q1 "INSERT INTO d.tog $S SELECT number + 3000, 'a', 1 FROM numbers(100)"
NEW=$(active tog | awk '{print $NF}')
check "old part per-file, new part blobs.list" "0|1" "$(haslist "$PDT/$OLD")|$(haslist "$PDT/$NEW")"
H=$(hash 9601 tog)
check "mutation over both formats" "" "$(q1 "ALTER TABLE d.tog UPDATE v = 'b' WHERE k % 2 = 0 SETTINGS mutations_sync = 2")"
check "all parts blobs.list after the mutation" "1" "$(ok=1; for p in $(active tog); do [ "$(haslist "$PDT/$p")" = 1 ] || ok=0; done; echo $ok)"
check "rows after mutation" "300|150" "$(q1 "SELECT count(), countIf(v = 'b') FROM d.tog" | tr '\t' '|')"
q1 "ALTER TABLE d.tog MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 161061273600"; q1 "OPTIMIZE TABLE d.tog FINAL"
check "merged part is blobs.list" "1" "$(haslist "$PDT/$(active tog | cut -d' ' -f1)")"

echo "== 7. restart: a cold replica loads blobs.list parts"
H=$(hash 9601 on)
stop_pid $T/s2.pid; start_server 2 || exit 1
check "s2 reads after restart" "$H" "$(wait_eq 9602 "SELECT count(), sum(cityHash64(k, v, w)) FROM d.on" "$H" 60)"

echo "== 8. a part too big for one Keeper request is refused before sending (s2: max_request_size 262144)"
WCOLS="(k UInt64$(for i in $(seq 1 1200); do printf ', c%d UInt8' $i; done))"
mk wide "$ON, $WIDE" "$WCOLS" "ORDER BY k"
R=$(q2 "INSERT INTO d.wide (k) $S VALUES (1)")
check "refused with the hint" "1" "$(echo "$R" | grep -q "max_request_size" && echo 1 || echo "$R" | head -c 300)"
check "nothing published" "0" "$(q1 "SELECT count() FROM d.wide")"
check "s1 (no limit) writes it" "" "$(q1 "INSERT INTO d.wide (k) $S VALUES (2)")"

echo "== 9. the outdated format: compact (one node per batch) and not (one per part); switching at run time"
for c in 1 0; do
    mk od$c "$NOBG, $FAST, shared_merge_tree_use_outdated_parts_compact_format = $c, shared_merge_tree_enable_outdated_parts_check = 0" "(k UInt64)" "ORDER BY k"
    eval ZOD$c=$Z
    for i in $(seq 1 10); do q1 "INSERT INTO d.od$c $S VALUES ($i)"; done
    q1 "ALTER TABLE d.od$c MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 161061273600"; q1 "OPTIMIZE TABLE d.od$c FINAL"
done
check "compact: one batch node" "1" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZOD1/outdated_parts'")"
check "not compact: one node per part" "10" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZOD0/outdated_parts' AND name LIKE 'part-%'")"
check "system table rows equal" "1" "$([ "$(q1 "SELECT count() FROM system.shared_merge_tree_outdated_parts WHERE table = 'od1'")" = "$(q1 "SELECT count() FROM system.shared_merge_tree_outdated_parts WHERE table = 'od0'")" ] && echo 1 || echo 0)"
# Switch od0 to compact and write a second batch: part- and batch- nodes coexist and both are cleaned.
q1 "ALTER TABLE d.od0 MODIFY SETTING shared_merge_tree_use_outdated_parts_compact_format = 1"
for i in 11 12; do q1 "INSERT INTO d.od0 $S VALUES ($i)"; done
q1 "OPTIMIZE TABLE d.od0 FINAL"
check "both kinds coexist" "1" "$([ "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZOD0/outdated_parts' AND name LIKE 'batch-%'")" -ge 1 ] && echo 1 || echo 0)"
for c in 1 0; do q1 "ALTER TABLE d.od$c MODIFY SETTING shared_merge_tree_enable_outdated_parts_check = 1"; done
check "compact batch cleaned" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZOD1/outdated_parts'" 0 60)"
check "per-part and batch nodes cleaned" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZOD0/outdated_parts'" 0 60)"

echo "== 11. lost replies in the blobs.list format: an insert and a mutation that shares objects are sent again"
mk fr "$ON, $WIDE, $NOBG, $FAST" "(k UInt64, v String, w UInt64)" "PARTITION BY tuple() ORDER BY k"; ZFR=$Z; PDFR=$PD
q1 "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
check "insert with a lost reply" "" "$(q1 "INSERT INTO d.fr SETTINGS async_insert = 0, insert_keeper_max_retries = 20 SELECT number, toString(number), 1 FROM numbers(100)")"
q1 "SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op"
check "one part, once, in the blobs.list format" "1|100|1" "$(q1 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'fr' AND active")|$(q1 "SELECT count() FROM d.fr")|$(haslist "$PDFR/$(active fr)")"
settled $ZFR; RCF=$(refcounts)
q1 "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op"; q2 "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op"
check "mutation with a lost reply" "" "$(q1 "ALTER TABLE d.fr UPDATE v = 'm' WHERE k < 10 SETTINGS mutations_sync = 2")"
q1 "SYSTEM DISABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op"; q2 "SYSTEM DISABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op"
check "mutated once, objects shared" "10|1" "$(q1 "SELECT countIf(v = 'm') FROM d.fr")|$([ "$(refcounts)" -gt "$RCF" ] && echo 1 || echo 0)"
check "the counters go back once the source goes (not counted twice)" "$RCF" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/refcount'" "$RCF" 120)"
check "data still read after the source objects were released" "100|10" "$(q1 "SELECT count(), countIf(v = 'm') FROM d.fr SETTINGS enable_filesystem_cache = 0" | tr '\t' '|')"

echo "== 12. sharing against removing the source: REPLACE PARTITION from a table dropped at the same time"
mk dst "$ON, $WIDE, $FAST" "(k UInt64, v String, w UInt64)" "PARTITION BY tuple() ORDER BY k"
ok=1
for r in 1 2 3 4 5; do
    mk s$r "$ON, $WIDE, $FAST" "(k UInt64, v String, w UInt64)" "PARTITION BY tuple() ORDER BY k"
    q1 "INSERT INTO d.s$r $S SELECT number + $r * 1000, 'r$r', 1 FROM numbers(50)"
    ( q1 "ALTER TABLE d.dst REPLACE PARTITION tuple() FROM d.s$r" > $T/rp.$r 2>&1 ) &
    ( sleep 0.0$r; q2 "DROP TABLE d.s$r SYNC" > /dev/null 2>&1; q1 "DROP TABLE d.s$r SYNC" > /dev/null 2>&1 ) &
    wait
    echo "info round $r: replace -> $(head -c 120 $T/rp.$r | tr '\n' ' ')"
done
check "dead queue drained after the races" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/dead'" 0 120)"
R=$(q1 "SELECT count(), uniqExact(v) FROM d.dst SETTINGS enable_filesystem_cache = 0" | tr '\t' '|')
check "the target reads every object it holds (no object removed under it)" "1" "$(case "$R" in 0\|0|50\|1) echo 1;; *) echo "$R";; esac)"
check "the target reads on s2 too" "$R" "$(wait_eq 9602 "SELECT count(), uniqExact(v) FROM d.dst SETTINGS enable_filesystem_cache = 0" "$(echo "$R" | tr '|' '\t')" 60 | tr '\t' '|')"

echo "== 13. peer fetch of a blobs.list part (step 11 endpoint)"
PF="shared_merge_tree_try_fetch_part_in_memory_data_from_replicas = 1, shared_merge_tree_try_fetch_part_in_memory_data_from_replicas_on_startup = 1, shared_merge_tree_use_metadata_hints_cache = 0"
# No background merge: a merged part written by s2 itself would not be in its metadata cache (nothing to export to s1).
mk pf "$ON, $WIDE, $NOBG, $PF" "(k UInt64, v String, w UInt64)" "ORDER BY k"
for i in 1 2 3; do q1 "INSERT INTO d.pf $S SELECT number + $i * 100, 'p', 1 FROM numbers(100)"; done
# s2 loads the parts from the shared disk into its metadata cache (the writer attaches its own part without reading the disk,
# so it has nothing in the cache to export: the endpoint serves the in-memory metadata of a replica that has it).
check "rows on s2" "300" "$(wait_eq 9602 "SELECT count() FROM d.pf" 300 60)"
# A restarted (cold) s1 fetches the in-memory metadata of the parts from s2 through the step 11 endpoint.
check "three parts on s2 before the restart" "3" "$(q2 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'pf' AND active")"
stop_pid $T/s1.pid; start_server 1 || exit 1
check "s1 sees all rows after restart" "300" "$(wait_eq 9601 "SELECT count() FROM d.pf" 300 60)"
# system.events is per process: the counter of the restarted s1 starts from 0, so it is read as it is (not minus the value of the
# process before the restart). The query must succeed (a failed query must not read as 0).
FP=$(timeout 20 "$CH" client --port 9601 -q "SELECT sum(value) FROM system.events WHERE event = 'SharedMergeTreeDataPartsFetchFromPeer'" 2>&1 < /dev/null); RC=$?
check "s1 loaded parts from the peer (in the restarted process)" "0|1" "$RC|$([ "${FP:-0}" -gt 0 ] 2>/dev/null && echo 1 || echo "$FP")"

echo "== 14. FREEZE WITH NAME with the same name on both replicas: one shadow copy, no counter left after UNFREEZE"
settled $ZON; RC2=$(refcounts)
( q1 "ALTER TABLE d.on FREEZE WITH NAME 'same'" > $T/fs.1 2>&1 ) & ( q2 "ALTER TABLE d.on FREEZE WITH NAME 'same'" > $T/fs.2 2>&1 ) & wait
echo "info same-name freeze: [$(head -c 200 $T/fs.1 | tr '\n' ' ')] [$(head -c 200 $T/fs.2 | tr '\n' ' ')]"
check "at least one succeeds, a failure is FILE_ or DIRECTORY_ALREADY_EXISTS" "1" "$( { [ ! -s $T/fs.1 ] || [ ! -s $T/fs.2 ]; } && ! grep -qv -e FILE_ALREADY_EXISTS -e DIRECTORY_ALREADY_EXISTS -e '^Received' -e '^(query' -e '^$' $T/fs.1 $T/fs.2 && echo 1 || echo 0)"
q1 "ALTER TABLE d.on UNFREEZE WITH NAME 'same'" >/dev/null
check "unfreeze releases the shares" "$RC2" "$(for _ in $(seq 1 30); do R=$(refcounts); [ "$R" = "$RC2" ] && break; sleep 1; done; echo "$R")"

echo "== 10. DROP TABLE with both formats and detached parts: every object goes, the counters too"
q1 "ALTER TABLE d.on DETACH PARTITION 0" >/dev/null
for t in on off src tog wide fr dst pf; do q1 "DROP TABLE d.$t SYNC" >/dev/null; q2 "DROP TABLE d.$t SYNC" >/dev/null; done
check "table directories gone" "0|0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/shared_merge_tree' AND name IN ('$(basename $PDON)', '$(basename $PDOFF)')")|0"
check "no refcount node left" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/refcount'" 0 60)"
check "dead queue drained" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/dead'" 0 120)"
check "no errors about blobs.list in the logs" "0" "$(grep -c 'blobs.list.*\(LOGICAL_ERROR\|CORRUPTED_DATA\)' $T/s1/server.err.log $T/s2/server.err.log 2>/dev/null | awk -F: '{s+=$2} END {print s+0}')"

echo "PASS=$PASS FAIL=$FAIL"
stop_all
