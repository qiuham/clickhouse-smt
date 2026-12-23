#!/bin/bash
# Design step 11 (parts-update leader, view snapshot, metadata hints, peer fetch, session pool, D2/D3) tests.
# Six replicas on 9601..9606 (interserver 9611..9616) with one Keeper at 9681; configs generated from the step-2 directory.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
for i in 1 2 3 4 5 6; do stop_pid $T/s$i.pid; done
rm -rf $T/s1 $T/s2 $T/s3 $T/s4 $T/s5 $T/s6 $T/keeper
CFGM=$T/cfg11; rm -rf $CFGM; mkdir -p $CFGM; cp $CFG/*.xml $CFGM/
for i in 3 4 5 6; do
    sed -e "s#/s2/#/s$i/#g; s#>9602<#>960$i<#; s#>9612<#>961$i<#; s#<replica>s2<#<replica>s$i<#; s#txn_step2_s2#txn_step2_s$i#" $CFGM/server2.xml > $CFGM/server$i.xml
done
# Keep the metadata cache alive through the test and make the logs quieter.
for i in 1 2 3 4 5 6; do sed -i -e 's#<metadata_cache_cleanup_interval>5<#<metadata_cache_cleanup_interval>60<#' -e 's#<level>debug</level>#<level>information</level>#' -e 's#<allow_zookeeper_write>1</allow_zookeeper_write>#<allow_zookeeper_write>1</allow_zookeeper_write><max_zookeeper_pooled_connections>4</max_zookeeper_pooled_connections>#' -e 's#<metadata_cache_cleanup_interval>60</metadata_cache_cleanup_interval>#<metadata_cache_cleanup_interval>60</metadata_cache_cleanup_interval><metadata_cache_full_directory_lists>1</metadata_cache_full_directory_lists>#' $CFGM/server$i.xml; done
CFG=$CFGM
start_keeper
for i in 1 2 3 4 5 6; do start_server $i || exit 1; done
echo "run $SMT_RUN"
S="SETTINGS async_insert = 0"
qp() { timeout 120 "$CH" client --port "$1" -q "$2" 2>&1 < /dev/null; }
q3() { qp 9603 "$1"; }
ev() { "$CH" client --port "$1" -q "SELECT value FROM system.events WHERE event = '$2'" 2>/dev/null < /dev/null | awk 'END {print $1+0}'; }
met() { "$CH" client --port "$1" -q "SELECT value FROM system.metrics WHERE metric = '$2'" 2>/dev/null < /dev/null | awk 'END {print $1+0}'; }
kc() { timeout 30 "$CH" keeper-client --host 127.0.0.1 --port 9681 -q "$1" 2>&1 < /dev/null; }
FAST="old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, reduce_blocking_parts_sleep_ms = 100, merge_selecting_sleep_ms = 300, shared_merge_tree_enable_coordinated_merges = 0, shared_merge_tree_idle_parts_update_seconds = 300"
LEAD="shared_merge_tree_leader_update_period_seconds = 2, shared_merge_tree_leader_update_period_random_add_seconds = 1, shared_merge_tree_interserver_http_timeout_ms = 500, shared_merge_tree_interserver_http_connection_timeout_ms = 100"
n=0
mk() {  # mk <table> <settings> <ports...>: same UUID and schema on the given ports; Z is the Keeper path.
    local name=$1 settings=$2; shift 2; n=$((n+1)); local u; u=$(printf "88888888-0000-4000-8000-%012d" $n)
    for p in "$@"; do qp $p "CREATE TABLE d.$name UUID '$u' (id UInt64, c1 UInt64) ENGINE = SharedMergeTree ORDER BY id SETTINGS $settings"; done
    Z="/clickhouse/tables/$u/default"
}
mkall() { mk "$1" "$2" 9601 9602 9603 9604 9605 9606; }
mkpart() {  # mkpart <table> <settings>: partitioned by id % 2 on all six replicas
    n=$((n+1)); local u; u=$(printf "88888888-0000-4000-8000-%012d" $n)
    for p in 9601 9602 9603 9604 9605 9606; do qp $p "CREATE TABLE d.$1 UUID '$u' (id UInt64, c1 UInt64) ENGINE = SharedMergeTree PARTITION BY id % 2 ORDER BY id SETTINGS $2"; done
    Z="/clickhouse/tables/$u/default"
}
leader_names() { qp 9601 "SELECT name FROM system.zookeeper WHERE path = '$1/parts_update_leaders/default' AND name LIKE 'leader-%' ORDER BY name"; }
leader_values() { qp 9601 "SELECT value FROM system.zookeeper WHERE path = '$1/parts_update_leaders/default' AND name LIKE 'leader-%' ORDER BY name"; }
leader_replicas() { qp 9601 "SELECT splitByChar('\\t', value)[1] FROM system.zookeeper WHERE path = '$1/parts_update_leaders/default' AND name LIKE 'leader-%' ORDER BY name"; }
sum_event() { local s=0; for p in 9601 9602 9603 9604 9605 9606; do s=$((s + $(ev $p "$1"))); done; echo $s; }
sum_metric() { local s=0; for p in 9601 9602 9603 9604 9605 9606; do s=$((s + $(met $p "$1"))); done; echo $s; }
for p in 9601 9602 9603 9604 9605 9606; do qp $p "CREATE DATABASE d ENGINE = Atomic"; done

echo "== 1. six replicas: at most 2 leaders per AZ, leader node value, non-leaders follow via leader"
mkall lp "$FAST, $LEAD"; ZLP=$Z
check "two leader slots in the default AZ" "2" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZLP/parts_update_leaders/default' AND name LIKE 'leader-%'" 2 40)"
check "leader node value has 3 tab fields" "3" "$(qp 9601 "SELECT length(splitByChar('\\t', value)) FROM system.zookeeper WHERE path = '$ZLP/parts_update_leaders/default' AND name LIKE 'leader-%' ORDER BY name LIMIT 1")"
for i in $(seq 0 9); do qp 9601 "INSERT INTO d.lp (id, c1) $S VALUES ($i, $i)"; done
check "all replicas see existing-partition writes" "45|45|45|45|45|45" "$(for p in 9601 9602 9603 9604 9605 9606; do v=$(wait_eq $p "SELECT sum(id) FROM d.lp" 45 60); echo -n "$v"; [ $p = 9606 ] || echo -n "|"; done)"
LEADERS=$(leader_replicas $ZLP)
NONPORT=""; NONREPL=""
for i in 1 2 3 4 5 6; do
    if ! echo "$LEADERS" | grep -q "^s$i$"; then NONPORT=960$i; NONREPL=s$i; break; fi
done
echo "info: non-leader test replica $NONREPL (leaders: $(echo "$LEADERS" | tr '\n' ' '))"
P0=$(ev $NONPORT SharedMergeTreeVirtualPartsUpdatesFromPeer); Z0=$(ev $NONPORT SharedMergeTreeVirtualPartsUpdatesFromZooKeeper)
for i in $(seq 100 119); do qp 9601 "INSERT INTO d.lp (id, c1) $S VALUES ($i, $i)"; sleep 0.15; done
check "rows visible on non-leader" "2235" "$(wait_eq $NONPORT "SELECT sum(id) FROM d.lp" 2235 60)"
P1=$(ev $NONPORT SharedMergeTreeVirtualPartsUpdatesFromPeer); Z1=$(ev $NONPORT SharedMergeTreeVirtualPartsUpdatesFromZooKeeper)
echo "info: non-leader virtual parts rounds from peer $((P1-P0)), from ZooKeeper $((Z1-Z0))"
check "non-leader reads virtual parts from leader" "1" "$([ $((P1-P0)) -ge 1 ] && [ $((P1-P0)) -ge $((Z1-Z0)) ] && echo 1 || echo 0)"

echo "== 2. leader change: the removed leader node is re-elected; new generation"
TOT0=$(( $(sum_event SharedMergeTreeVirtualPartsUpdatesLeaderSuccessfulElection) ))
N1=$(leader_names $ZLP | head -1)
kc "rm '$ZLP/parts_update_leaders/default/$N1'" >/dev/null
check "two leader slots again after removing one" "2" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZLP/parts_update_leaders/default' AND name LIKE 'leader-%'" 2 40)"
TOT1=$(( $(sum_event SharedMergeTreeVirtualPartsUpdatesLeaderSuccessfulElection) ))
check "a successful election was recorded" "1" "$([ $TOT1 -gt $TOT0 ] && echo 1 || echo 0)"
qp 9601 "INSERT INTO d.lp (id, c1) $S VALUES (500, 500)"
check "rows visible after leader change" "500" "$(wait_eq 9606 "SELECT c1 FROM d.lp WHERE id = 500" 500 40)"

echo "== 3. old leader late replies are dropped; no leader falls back to Keeper (with a short wait window)"
# Pause the leader: its snapshot is late when it resumes; non-leaders fall back to Keeper and stay correct.
LREPL=$(leader_replicas $ZLP | head -1)
STOPPID=$T/$LREPL.pid
WRITEPORT=""; for i in 1 2 3 4 5 6; do r=s$i; [ "$r" != "$LREPL" ] && { WRITEPORT=960$i; break; }; done
WRITEPORT=$WRITEPORT
PN0=$(sum_event SharedMergeTreeVirtualPartsUpdatesPeerNotFound)
kill -STOP "$(cat $STOPPID)" 2>/dev/null
qp $WRITEPORT "INSERT INTO d.lp (id, c1) $S VALUES (600, 600)"
check "write visible while the leader is paused" "600" "$(wait_eq 9603 "SELECT c1 FROM d.lp WHERE id = 600" 600 60)"
kill -CONT "$(cat $STOPPID)" 2>/dev/null
sleep 2
check "late leader reply does not lose or duplicate rows" "3335" "$(wait_eq 9601 "SELECT sum(id) FROM d.lp" 3335 40)"
PN1=$(sum_event SharedMergeTreeVirtualPartsUpdatesPeerNotFound)
check "peer fallback recorded" "1" "$([ $PN1 -gt $PN0 ] && echo 1 || echo 0)"
# A table whose election period is long: remove all leaders; writes still work via direct Keeper.
mkall nl "$FAST, shared_merge_tree_leader_update_period_seconds = 3600, shared_merge_tree_leader_update_period_random_add_seconds = 0"; ZNL=$Z
wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZNL/parts_update_leaders/default' AND name LIKE 'leader-%'" 2 30 >/dev/null
for nm in $(leader_names $ZNL); do kc "rm '$ZNL/parts_update_leaders/default/$nm'" >/dev/null; done
PN0=$(sum_event SharedMergeTreeVirtualPartsUpdatesPeerNotFound); ZK0=$(sum_event SharedMergeTreeVirtualPartsUpdatesFromZooKeeper)
qp 9601 "INSERT INTO d.nl (id, c1) $S VALUES (7, 7)"
check "no leader: direct Keeper sees the write on all replicas" "7|7|7|7|7|7" "$(for p in 9601 9602 9603 9604 9605 9606; do v=$(wait_eq $p "SELECT c1 FROM d.nl WHERE id = 7" 7 40); echo -n "$v"; [ $p = 9606 ] || echo -n "|"; done)"
check "no-leader fallbacks use Keeper directly" "1" "$([ $(sum_event SharedMergeTreeVirtualPartsUpdatesFromZooKeeper) -gt $ZK0 ] && echo 1 || echo 0)"

echo "== 4. incomplete/churn: changes while the view is read never drop existing partitions"
mkall ch "$FAST, $LEAD"; ZCH=$Z
for i in $(seq 0 4); do for j in $(seq 0 4); do qp 9601 "INSERT INTO d.ch (id, c1) $S VALUES ($((i*10+j)), $((i*10+j)))"; done; done
wait_eq 9606 "SELECT count() FROM d.ch" 25 40 >/dev/null
PREV=25; BAD=0
for k in $(seq 1 30); do
    qp 9601 "INSERT INTO d.ch (id, c1) $S VALUES ($((100+k)), $((100+k)))"
    C=$(qp 9606 "SELECT count() FROM d.ch")
    [ -n "$C" ] && [ "$C" -lt "$PREV" ] 2>/dev/null && BAD=1
    [ -n "$C" ] && PREV=$C
done
check "churn keeps every row on a non-leader" "55|4015" "$(wait_eq 9606 "SELECT count() FROM d.ch" 55 60)|$(wait_eq 9606 "SELECT sum(id) FROM d.ch" 4015 20)"
check "non-leader view never regresses during churn (incomplete never switches)" "0" "$BAD"
check "churn keeps every row on the writer" "55" "$(qp 9601 "SELECT count() FROM d.ch")"

echo "== 5. metadata hints: hit, delete, replace, session restart (no negative cache)"
mkpart hi "$FAST, $LEAD, shared_merge_tree_use_metadata_hints_cache = 1"; ZHI=$Z
sleep 2
qp 9601 "INSERT INTO d.hi (id, c1) $S VALUES (1, 1)"
wait_eq 9606 "SELECT count() FROM d.hi" 1 40 >/dev/null
H0=$(sum_event SharedMergeTreeMetadataCacheHintLoadedFromCache)
for i in $(seq 2 6); do qp 9601 "INSERT INTO d.hi (id, c1) $S VALUES ($i, $i)"; done
check "hint-loaded rows visible on non-leader" "21" "$(wait_eq 9606 "SELECT sum(id) FROM d.hi" 21 60)"
H1=$(sum_event SharedMergeTreeMetadataCacheHintLoadedFromCache)
echo "info: metadata cache hint hits: $((H1-H0))"
check "metadata hint hit is recorded" "1" "$([ $H1 -gt $H0 ] && echo 1 || echo 0)"
# Delete: a truncated table must disappear everywhere, and later inserts must not be blocked by the invalidation.
qp 9601 "TRUNCATE TABLE d.hi SETTINGS alter_sync = 2"
check "truncate removes rows on all replicas" "0|0" "$(wait_eq 9601 "SELECT count() FROM d.hi" 0 30)|$(wait_eq 9606 "SELECT count() FROM d.hi" 0 30)"
qp 9601 "INSERT INTO d.hi (id, c1) $S VALUES (20, 20)"
check "insert after invalidation works" "20" "$(wait_eq 9606 "SELECT c1 FROM d.hi WHERE id = 20" 20 40)"
qp 9601 "INSERT INTO d.hi (id, c1) $S VALUES (1, 1)"
wait_eq 9606 "SELECT count() FROM d.hi" 2 40 >/dev/null
# Replace partition 1 from another table.
mkpart src "$FAST, $LEAD"
qp 9601 "INSERT INTO d.src (id, c1) $S VALUES (1, 111), (2, 222)"
wait_eq 9606 "SELECT count() FROM d.src" 2 40 >/dev/null
qp 9601 "ALTER TABLE d.hi REPLACE PARTITION 1 FROM d.src SETTINGS alter_sync = 2"
check "replace partition applied and old rows gone" "131|2" "$(wait_eq 9606 "SELECT sum(c1) FROM d.hi" 131 40)|$(wait_eq 9606 "SELECT count() FROM d.hi" 2 20)"
# Session restart on a replica: stale hints of the old session must not revive deleted rows; new work continues.
qp 9606 "SYSTEM RESTART REPLICA d.hi" 60 >/dev/null 2>&1 || true
sleep 2
check "after restart no deleted rows resurrect" "131|2" "$(wait_eq 9606 "SELECT sum(c1) FROM d.hi" 131 60)|$(wait_eq 9606 "SELECT count() FROM d.hi" 2 20)"
qp 9601 "INSERT INTO d.hi (id, c1) $S VALUES (30, 30)"
check "after restart new rows load" "1" "$(wait_eq 9606 "SELECT countIf(id = 30) FROM d.hi" 1 60)"

echo "== 6. peer fetch: Full (startup), Coordinated, Rendezvous and S3 fallback"
PF="shared_merge_tree_try_fetch_part_in_memory_data_from_replicas = 1, shared_merge_tree_try_fetch_part_in_memory_data_from_replicas_on_startup = 1, shared_merge_tree_use_metadata_hints_cache = 0"
mkall pf "$FAST, $LEAD, $PF"; ZPF=$Z
A0=$(sum_event SharedMergeTreeDataPartsFetchAttempt); FP0=$(sum_event SharedMergeTreeDataPartsFetchFromPeer)
for i in $(seq 0 4); do qp 9601 "INSERT INTO d.pf (id, c1) $S VALUES ($i, $i)"; done
check "rendezvous peer fetch rows visible" "10|10|10" "$(wait_eq 9602 "SELECT sum(id) FROM d.pf" 10 60)|$(wait_eq 9604 "SELECT sum(id) FROM d.pf" 10 40)|$(wait_eq 9606 "SELECT sum(id) FROM d.pf" 10 40)"
A1=$(sum_event SharedMergeTreeDataPartsFetchAttempt); FP1=$(sum_event SharedMergeTreeDataPartsFetchFromPeer)
echo "info: peer fetch attempts $((A1-A0)), from peer $((FP1-FP0))"
check "peer fetch attempts and peer loads recorded" "1" "$([ $((A1-A0)) -ge 1 ] && [ $((FP1-FP0)) -ge 1 ] && echo 1 || echo 0)"
# Coordinated (way B merges) with peer fetch on.
COORD="shared_merge_tree_enable_coordinated_merges = 1, shared_merge_tree_merge_coordinator_election_check_period_ms = 1000, shared_merge_tree_merge_coordinator_fetch_fresh_metadata_period_ms = 1000, shared_merge_tree_merge_coordinator_max_period_ms = 500, shared_merge_tree_merge_worker_regular_timeout_ms = 1000"
mkall cf "$FAST, $LEAD, $PF, $COORD"; ZCF=$Z
FP0=$(sum_event SharedMergeTreeDataPartsFetchFromPeer)
qp 9601 "INSERT INTO d.cf (id, c1) SETTINGS async_insert = 0, max_block_size = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 SELECT number, number FROM numbers(12)"
qp 9601 "INSERT INTO d.cf (id, c1) SETTINGS async_insert = 0, max_block_size = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 SELECT number + 100, number + 100 FROM numbers(12)"
check "coordinated peer fetch rows visible on all" "1332|1332|1332" "$(wait_eq 9602 "SELECT sum(id) FROM d.cf" 1332 90)|$(wait_eq 9604 "SELECT sum(id) FROM d.cf" 1332 60)|$(wait_eq 9606 "SELECT sum(id) FROM d.cf" 1332 60)"
FP1=$(sum_event SharedMergeTreeDataPartsFetchFromPeer)
echo "info: coordinated peer fetch from peer $((FP1-FP0))"
# Full on startup: restart s6 with on_startup = 1 (Full mode) and check it loads and attempts.
A6_0=$(ev 9606 SharedMergeTreeDataPartsFetchAttempt)
stop_pid $T/s6.pid; start_server 6 || exit 1
check "restarted replica sees all rows with startup fetch" "1332" "$(wait_eq 9606 "SELECT sum(id) FROM d.cf" 1332 90)"
A6_1=$(ev 9606 SharedMergeTreeDataPartsFetchAttempt)
FP6_1=$(ev 9606 SharedMergeTreeDataPartsFetchFromPeer)
echo "info: after restart s6 fetch attempts $A6_1, from peer $FP6_1"
check "startup Full fetch attempted" "1" "$([ $A6_1 -ge 1 ] && [ $FP6_1 -ge 1 ] && echo 1 || echo 0)"
# Fallback: a two-replica table; with the source paused before the target catches up the target loads from S3.
mk fb "$FAST, $LEAD, $PF" 9601 9606; ZFB=$Z
sleep 2
qp 9606 "SYSTEM STOP VIRTUAL PARTS UPDATE d.fb"
sleep 1
qp 9601 "INSERT INTO d.fb (id, c1) $S VALUES (9, 9)"
sleep 1
echo "info: fb rows on s6 while its updater is stopped: $(qp 9606 "SELECT count() FROM d.fb")"
check "s6 has not loaded the part while virtual parts update is stopped" "0" "$(qp 9606 "SELECT count() FROM d.fb")"
stop_pid $T/s1.pid
S3_0=$(ev 9606 SharedMergeTreeDataPartsFetchFromS3)
qp 9606 "SYSTEM START VIRTUAL PARTS UPDATE d.fb"
qp 9606 "SYSTEM SYNC REPLICA d.fb" >/dev/null 2>&1 || true
check "S3 fallback loads the row" "9" "$(wait_eq 9606 "SELECT c1 FROM d.fb WHERE id = 9" 9 60)"
S3_1=$(ev 9606 SharedMergeTreeDataPartsFetchFromS3)
echo "info: S3 fallback event delta $((S3_1-S3_0))"
check "S3 fallback recorded" "1" "$([ $S3_1 -gt $S3_0 ] && echo 1 || echo 0)"
start_server 1 || exit 1
qp 9601 "DROP TABLE d.fb SYNC" >/dev/null 2>&1 || true
qp 9606 "DROP TABLE d.fb SYNC" >/dev/null 2>&1 || true

echo "== 7. D2: replica set refresh task, 200ms special lifetime and aggregated replica metrics"
mkall rs "$FAST, $LEAD, shared_merge_tree_replica_set_max_lifetime_seconds = 0"; ZRS=$Z
R0=$(ev 9601 SharedMergeTreeReplicaSetUpdateTaskRuns)
sleep 2
R1=$(ev 9601 SharedMergeTreeReplicaSetUpdateTaskRuns)
echo "info: replica set refresh task runs in 2s: $((R1-R0))"
check "replica set refresh task runs with lifetime 0 and 200ms throttle" "1" "$([ $((R1-R0)) -ge 4 ] && [ $((R1-R0)) -le 13 ] && echo 1 || echo 0)"
wait_metrics() { local v; for _ in $(seq 1 120); do v="$(met 9601 SharedMergeTreeMinReplicas)|$(met 9601 SharedMergeTreeMaxReplicas)|$(met 9601 SharedMergeTreeMinActiveReplicas)|$(met 9601 SharedMergeTreeMaxActiveReplicas)"; [ "$v" = "$1" ] && break; sleep 0.25; done; echo "$v"; }
check "six active replicas metric" "6|6|6|6" "$(wait_metrics "6|6|6|6")"
# A second table with only two replicas: the aggregates are min/max across tables, not overwritten per table.
mk two "$FAST, $LEAD, shared_merge_tree_replica_set_max_lifetime_seconds = 0" 9601 9602; ZTWO=$Z
check "aggregated min/max across two tables" "2|6|2|6" "$(wait_metrics "2|6|2|6")"
qp 9601 "DROP TABLE d.two SYNC"; qp 9602 "DROP TABLE d.two SYNC"
check "aggregates recalculated after DROP TABLE" "6|6|6|6" "$(wait_metrics "6|6|6|6")"

echo "== 8. D3: way B mutations are not starved by ordinary merges"
mkall q "$FAST, $LEAD, $COORD, shared_merge_tree_merge_coordinator_merges_prepare_count = 5"; ZQ=$Z
qp 9601 "INSERT INTO d.q (id, c1) SETTINGS async_insert = 0, max_block_size = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0 SELECT number, number FROM numbers(40)"
qp 9601 "ALTER TABLE d.q UPDATE c1 = c1 + 1000 WHERE id % 2 = 0 SETTINGS mutations_sync = 2" >/dev/null 2>&1
for i in $(seq 200 229); do qp 9601 "INSERT INTO d.q (id, c1) $S VALUES ($i, $i)"; done
check "mutation applied despite merge load" "20|70" "$(wait_eq 9601 "SELECT countIf(c1 >= 1000) FROM d.q" 20 90)|$(wait_eq 9606 "SELECT count() FROM d.q" 70 60)"

echo "== 9. legacy deterministic checks: way B patch on a base part, empty-table ALTER"
mkall lw "$FAST, $LEAD, $COORD"; ZLW=$Z
for i in $(seq 0 9); do qp 9601 "INSERT INTO d.lw (id, c1) $S VALUES ($i, $i)"; done
wait_eq 9606 "SELECT count() FROM d.lw" 10 40 >/dev/null
qp 9601 "DELETE FROM d.lw WHERE id % 2 = 0 SETTINGS lightweight_deletes_sync = 2"
check "way B: lightweight delete applied everywhere" "5|5" "$(wait_eq 9601 "SELECT count() FROM d.lw" 5 60)|$(wait_eq 9606 "SELECT count() FROM d.lw" 5 40)"
qp 9601 "OPTIMIZE TABLE d.lw FINAL SETTINGS alter_sync = 2" >/dev/null 2>&1 || true
check "way B: patch merge keeps deleted rows deleted" "5" "$(wait_eq 9606 "SELECT count() FROM d.lw" 5 60)"
mkall e "$FAST, $LEAD"
qp 9601 "ALTER TABLE d.e MODIFY COLUMN c1 UInt32 SETTINGS alter_sync = 2" >/dev/null 2>&1
check "empty-table MODIFY COLUMN alter_sync=2" "1|1" "$(wait_eq 9601 "SELECT count() FROM system.columns WHERE database = 'd' AND table = 'e' AND name = 'c1' AND type = 'UInt32'" 1 30)|$(wait_eq 9602 "SELECT count() FROM system.columns WHERE database = 'd' AND table = 'e' AND name = 'c1' AND type = 'UInt32'" 1 30)"
echo "== 10. session pool: pooled commit session with the table, checks and recovery"
mkall sp "$FAST, $LEAD, shared_merge_tree_use_zookeeper_connection_pool = 1"; ZSP=$Z
for i in $(seq 0 4); do qp 9601 "INSERT INTO d.sp (id, c1) $S VALUES ($i, $i)"; done
check "pooled session inserts visible everywhere" "10|10" "$(wait_eq 9602 "SELECT sum(id) FROM d.sp" 10 60)|$(wait_eq 9606 "SELECT sum(id) FROM d.sp" 10 40)"
qp 9601 "ALTER TABLE d.sp UPDATE c1 = c1 + 50 WHERE id % 2 = 1 SETTINGS mutations_sync = 2"
check "pooled session mutation applied" "110" "$(wait_eq 9606 "SELECT sum(c1) FROM d.sp" 110 60)"
qp 9603 "SYSTEM RESTART REPLICA d.sp" >/dev/null 2>&1 || true
sleep 2
qp 9601 "INSERT INTO d.sp (id, c1) $S VALUES (10, 10)"
check "pooled session after session loss" "120|120" "$(wait_eq 9603 "SELECT sum(c1) FROM d.sp" 120 60)|$(wait_eq 9606 "SELECT sum(c1) FROM d.sp" 120 40)"

echo "== 11. review follow-ups: leader node generation change, peer fetch without cache pollution, pool expiry/shared slots"
# Leader election node version changed behind the leader's back (new generation): old generation replies are rejected and
# the leader re-serves only after a direct read; writes keep working.
LREPL2=$(leader_replicas $ZLP | head -1)
LPORT=""
for i in 1 2 3 4 5 6; do r=s$i; [ "$r" = "$LREPL2" ] && LPORT=960$i; done
qp $LPORT "SYSTEM RESTART REPLICA d.lp" >/dev/null 2>&1 || true
sleep 2
qp 9601 "INSERT INTO d.lp (id, c1) $S VALUES (900, 900)"
check "writes still visible after leader replica generation change" "900" "$(wait_eq 9606 "SELECT c1 FROM d.lp WHERE id = 900" 900 60)"
# Peer fetch must not pollute the disk metadata cache: FREEZE / snapshot of a replica that loaded the part from a peer works.
PFZ="$FAST, $LEAD, $PF, shared_merge_tree_use_metadata_hints_cache = 1"
mkall pfz "$PFZ"; ZPFZ=$Z
qp 9601 "INSERT INTO d.pfz (id, c1) $S VALUES (1, 1)"
wait_eq 9606 "SELECT count() FROM d.pfz" 1 60 >/dev/null
FZ=$(qp 9606 "ALTER TABLE d.pfz FREEZE WITH NAME 'fz11'" 2>&1)
check "FREEZE after peer fetch succeeds" "" "$FZ"
UF=$(qp 9606 "ALTER TABLE d.pfz UNFREEZE WITH NAME 'fz11'" 2>&1)
check "UNFREEZE after peer fetch succeeds" "" "$UF"
# Pool sessions: 5 pool-enabled tables share 4 server slots; independently bump all pool session fence nodes to force the
# bound pooled sessions to expire, then verify recovery and data.
for k in $(seq 1 4); do
    u=$(printf "88888888-0000-4000-8000-%012d" $((200+k)))
    for p in 9601 9602 9603 9604 9605 9606; do qp $p "CREATE TABLE d.pp$k UUID '$u' (id UInt64) ENGINE = SharedMergeTree ORDER BY id SETTINGS $FAST, $LEAD, shared_merge_tree_use_zookeeper_connection_pool = 1"; done
    qp 9601 "INSERT INTO d.pp$k $S VALUES ($k)"
done
for k in $(seq 1 4); do
    check "shared pool slot table pp$k visible" "$k" "$(wait_eq 9606 "SELECT sum(id) FROM d.pp$k" $k 60)"
done
# Change the session fence node of every slot/ServerUUID path under /clickhouse/sessions/pool_* to expire the pooled sessions.
for slot in 0 1 2 3; do
    zpath="/clickhouse/sessions/pool_$slot/zookeeper"
    for nm in $(qp 9601 "SELECT name FROM system.zookeeper WHERE path = '$zpath'" 2>/dev/null); do
        [ -z "$nm" ] && continue
        kc "set '$zpath/$nm' killed" >/dev/null 2>&1 || true
    done
done
# Trigger multi checks and wait for sessions to expire and the tables to re-activate.
qp 9601 "SYSTEM SYNC REPLICA d.sp" >/dev/null 2>&1 || true
qp 9602 "INSERT INTO d.sp (id, c1) $S VALUES (11, 11)" >/dev/null 2>&1 || true
sleep 8
for _attempt in $(seq 1 15); do
    OUT=$(qp 9601 "INSERT INTO d.sp (id, c1) $S VALUES (12, 12)" 2>&1)
    [ -z "$OUT" ] && break
    sleep 1
done
check "pooled session expiry recovers and data stays visible" "120|1" "$(wait_eq 9601 "SELECT sum(c1) FROM d.sp WHERE id <= 10" 120 60)|$(wait_eq 9606 "SELECT countIf(id = 12) > 0 FROM d.sp" 1 60)"

echo "== the updates of the followers do not read all the replicas, and the watches do not pile up"
mkall rs "$FAST, $LEAD"
qp 9601 "INSERT INTO d.rs (id, c1) $S VALUES (0, 0)"; wait_eq 9606 "SELECT count() FROM d.rs" 1 60 >/dev/null; sleep 5
rsreads() { local t=0 p; for p in 9601 9602 9603 9604 9605 9606; do t=$((t + $(qp $p "SELECT sum(value) FROM system.events WHERE event = 'SharedMergeTreeReplicaSetUpdatesFromZooKeeper'"))); done; echo $t; }
watches() { qp 9606 "SELECT value FROM system.metrics WHERE metric = 'ZooKeeperWatch'"; }
for t in $(qp 9601 "SELECT name FROM system.tables WHERE database = 'd' AND engine = 'SharedMergeTree' AND name != 'rs'"); do for p in 9601 9602 9603 9604 9605 9606; do qp $p "DETACH TABLE d.$t" >/dev/null 2>&1; done; done
sleep 3; I0=$(rsreads); sleep 15; IDLE=$(( $(rsreads) - I0 ))   # the background tasks, per 15 s
R0=$(rsreads); W0=$(watches); T0=$SECONDS
for i in $(seq 1 60); do qp 9601 "INSERT INTO d.rs (id, c1) $S VALUES ($i, $i)"; done
check "the last follower has all rows" "61" "$(wait_eq 9606 "SELECT count() FROM d.rs" 61 60)"
R1=$(rsreads); W1=$(watches); echo "info: replica set reads $R0 -> $R1, watches of s6 $W0 -> $W1 in $((SECONDS - T0)) s"
DT=$((SECONDS - T0)); echo "info: idle $IDLE per 15 s, with the inserts $((R1 - R0)) in $DT s"
check "watches of a follower do not grow with the inserts" "1" "$([ $((W1 - W0)) -lt 30 ] && echo 1 || echo "$W0 -> $W1")"

echo "info: LOGICAL_ERROR in logs: $(cat $T/s1/server.err.log $T/s2/server.err.log $T/s3/server.err.log $T/s4/server.err.log $T/s5/server.err.log $T/s6/server.err.log 2>/dev/null | grep -c LOGICAL_ERROR)"
echo "PASS=$PASS FAIL=$FAIL"
