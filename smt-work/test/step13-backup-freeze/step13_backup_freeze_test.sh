#!/bin/bash
# Step 13 B: shared shadow freeze protection. On the Keeper metadata storage a FREEZE is wrapped in one disk transaction, so the
# shadow directory appears atomically and a failed freeze never removes a directory another replica wrote (Backup.cpp has no
# CleanupOnFail on the transaction branch). A plain (non-Keeper) disk keeps the base behavior.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper

# A local disk for the plain-disk contrast (only server1 uses it).
CFG13=$T/cfg13; rm -rf $CFG13; mkdir -p $CFG13; cp $CFG/*.xml $CFG13/
sed -i "s#</disks>#<local_disk><type>local</type><path>$T/s1/local/</path></local_disk></disks>#" $CFG13/server1.xml
sed -i 's#<policies>#<policies><local_only><volumes><main><disk>local_disk</disk></main></volumes></local_only>#' $CFG13/server1.xml
CFG=$CFG13
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"
kc() { timeout 30 "$CH" keeper-client --host 127.0.0.1 --port 9681 -q "$1" 2>&1 < /dev/null; }
direct() { kc "get_direct_children_number '/$SMT_RUN/$1'" | tail -1; }
refcounts() { direct "_blob_manager/refcount"; }
active() { q1 "SELECT arrayStringConcat(groupArray(name), ' ') FROM (SELECT name FROM system.parts WHERE database = 'd' AND table = '$1' AND active ORDER BY name)"; }
hash() { "$CH" client --port "$1" -q "SELECT count(), sum(cityHash64(k, v)) FROM d.$2" 2>&1 < /dev/null; }

S="SETTINGS async_insert = 0"
FAST="old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
NOBG="max_bytes_to_merge_at_max_space_in_pool = 1, merge_selecting_sleep_ms = 300"
WIDE="min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"
ON="shared_merge_tree_use_blobs_list_for_parts = 1"
COLS="(k UInt64, v String)"
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"

n=0
mk() { n=$((n+1)); local u; u=$(printf "14141414-0000-4000-8000-%012d" $n); q1 "CREATE TABLE d.$1 UUID '$u' $COLS ENGINE = SharedMergeTree ORDER BY k SETTINGS $2"; q2 "CREATE TABLE d.$1 UUID '$u' $COLS ENGINE = SharedMergeTree ORDER BY k SETTINGS $2"; Z="/clickhouse/tables/$u/default"; PD=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z' AND name = 'path_on_disk'"); PD=${PD%/}; }
mk fr "$ON, $WIDE, $NOBG, $FAST"
q1 "INSERT INTO d.fr $S SELECT number, toString(number) FROM numbers(100)"
H=$(hash 9601 fr)
check "rows on s2" "$H" "$(wait_eq 9602 "SELECT count(), sum(cityHash64(k, v)) FROM d.fr" "$(echo "$H" | tr '|' '\t')" 60)"

echo "== 1. two replicas freeze with different names at once: both succeed, both shadows live, refcount up"
RC0=$(refcounts)
( q1 "ALTER TABLE d.fr FREEZE WITH NAME 'f1'" > $T/f1.1 2>&1 ) & ( q2 "ALTER TABLE d.fr FREEZE WITH NAME 'f2'" > $T/f1.2 2>&1 ) & wait
check "both freezes succeed" "|" "$(cat $T/f1.1)|$(cat $T/f1.2)"
SP=$(q1 "SELECT name FROM system.zookeeper WHERE path = '/$SMT_RUN/shadow/f1/$PD' LIMIT 1")
check "f1 shadow has the frozen part" "1" "$(kc "exists '/$SMT_RUN/shadow/f1/$PD/$SP'")"
check "f2 shadow has the frozen part" "1" "$(kc "exists '/$SMT_RUN/shadow/f2/$PD/$SP'")"
check "freeze shares the objects (refcount up)" "1" "$([ "$(refcounts)" -gt "$RC0" ] && echo 1 || echo 0)"
for f in f1 f2; do q1 "ALTER TABLE d.fr UNFREEZE WITH NAME '$f'" >/dev/null; done
check "unfreeze releases the shares" "$RC0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/refcount'" "$RC0" 60)"

echo "== 2. the same name on both replicas: the loser fails without deleting the winner's shadow"
RC1=$(refcounts)
( q1 "ALTER TABLE d.fr FREEZE WITH NAME 'same'" > $T/fs.1 2>&1 ) & ( q2 "ALTER TABLE d.fr FREEZE WITH NAME 'same'" > $T/fs.2 2>&1 ) & wait
echo "info same-name freeze: [$(head -c 200 $T/fs.1 | tr '\n' ' ')] [$(head -c 200 $T/fs.2 | tr '\n' ' ')]"
check "at least one succeeds and a failure is FILE_ or DIRECTORY_ALREADY_EXISTS" "1" "$( { [ ! -s $T/fs.1 ] || [ ! -s $T/fs.2 ]; } && ! grep -qv -e FILE_ALREADY_EXISTS -e DIRECTORY_ALREADY_EXISTS -e '^Received' -e '^(query' -e '^$' $T/fs.1 $T/fs.2 && echo 1 || echo 0)"
# The winning replica's frozen part must survive the loser's failure: the failed freeze must not remove the shared shadow.
check "the winner's shadow is intact (not removed by the failed freeze)" "1" "$(kc "exists '/$SMT_RUN/shadow/same/$PD/$SP'")"
check "the frozen part still reads its objects" "1" "$([ "$(direct "shadow/same/$PD/$SP")" -ge 1 ] && echo 1 || echo 0)"
q1 "ALTER TABLE d.fr UNFREEZE WITH NAME 'same'" >/dev/null
check "unfreeze releases the shares" "$RC1" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/refcount'" "$RC1" 60)"
check "data intact" "$H" "$(hash 9601 fr)"

echo "== 3. plain (non-Keeper) disk keeps the base freeze behavior"
q1 "CREATE TABLE d.local $COLS ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 'local_only'"
check "local insert" "" "$(q1 "INSERT INTO d.local $S SELECT number, 'x' FROM numbers(10)")"
check "local freeze" "" "$(q1 "ALTER TABLE d.local FREEZE WITH NAME 'loc'")"
check "local unfreeze" "" "$(q1 "ALTER TABLE d.local UNFREEZE WITH NAME 'loc'")"
check "local data intact" "10" "$(q1 "SELECT count() FROM d.local")"

echo "== 4. drop and no refcount left"
q1 "DROP TABLE d.fr SYNC" >/dev/null; q2 "DROP TABLE d.fr SYNC" >/dev/null; q1 "DROP TABLE d.local SYNC" >/dev/null
check "no refcount node left" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/refcount'" 0 90)"
check "no errors in the logs" "0" "$(grep -c 'freeze.*\(LOGICAL_ERROR\|CORRUPTED\)' $T/s1/server.err.log $T/s2/server.err.log 2>/dev/null | awk -F: '{s+=$2} END {print s+0}')"

echo "PASS=$PASS FAIL=$FAIL"
stop_all
