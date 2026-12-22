#!/bin/bash
# Design step 4 (merges, way A: intentions, commit, takeover, release) tests. Uses the step-2 configuration, ports and directory.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"
ev() { "$CH" client --port "$1" -q "SELECT value FROM system.events WHERE event = '$2'" 2>/dev/null < /dev/null | awk 'END {print $1+0}'; }
code_of() { echo "$1" | grep -o "([A-Z_]*)" | head -1; }
S="SETTINGS async_insert = 0"
# No background merges on a replica: no source fits into 1 byte (takeovers still run). No assignment at all: the setting.
NOBG="max_bytes_to_merge_at_max_space_in_pool = 1, merge_selecting_sleep_ms = 300"
NOASSIGN="shared_merge_tree_disable_merges_and_mutations_assignment = 1, merge_selecting_sleep_ms = 300"
n=0
mk() {  # mk <table> <settings s1> <settings s2> [columns] [extra]: creates the table on both replicas; its Keeper path in $Z
    n=$((n+1)); local u; u=$(printf "44444444-0000-4000-8000-%012d" $n)
    local cols=${4:-"(k UInt64)"} extra=${5:-"PARTITION BY tuple() ORDER BY k"}
    # Way A (design step 6 made way B the default): explicit on every table of this test.
    q1 "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = SharedMergeTree $extra SETTINGS $2, shared_merge_tree_enable_coordinated_merges = 0"
    q2 "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = SharedMergeTree $extra SETTINGS $3, shared_merge_tree_enable_coordinated_merges = 0"
    Z="/clickhouse/tables/$u/default"
}
active() { "q$1" "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.parts WHERE database = 'd' AND table = '$2' AND active ORDER BY name)"; }
# Stateless fix plan items 14 / 22: a synchronous OPTIMIZE whose own commit is refused (its intention taken over or changed)
# selects again instead of failing. The safety the sections below prove does not change: the refused commit is logged (the
# reason: the intention taken over or changed, or the result already published by the taker), no result is committed twice
# (one "Merged ... into <result>" over both replicas; the step-2 configuration has no part_log), the data is right.
refused() { grep -c "d\.$2 (.*OPTIMIZE: Merge $3 was not committed: ${4:-.*}; selecting again" "$T/s$1/server.log"; }  # [reason]
merged() { grep -c "d\.$2 (.*Merged [0-9]* parts into $3\$" "$T/s$1/server.log"; }
logged() { grep -c "d\.$2 (.*$3" "$T/s$1/server.log"; }
one_part() { "q$1" "SELECT sum(k), count(), uniqExact(_part), min(_part) LIKE 'all\\_0\\_2\\_%' FROM d.$2"; }
records() { q1 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.zookeeper WHERE path = '$1/parts/$2' ORDER BY name)"; }
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"

echo "== 1. OPTIMIZE FINAL (sync): one intention, one commit multi; both replicas see the result"
mk a "$NOBG" "$NOBG"; ZA=$Z
for i in 1 2 3 4; do q1 "INSERT INTO d.a $S VALUES ($i)"; done
O0=$(ev 9601 SharedMergeTreeOptimizeSync)
check "optimize" "" "$(q1 "OPTIMIZE TABLE d.a FINAL")"
check "s1 active" "all_0_3_1" "$(active 1 a)"
check "s2 active" "all_0_3_1" "$(wait_eq 9602 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.parts WHERE database = 'd' AND table = 'a' AND active ORDER BY name)" all_0_3_1)"
check "rows on s2" "10" "$(q2 "SELECT sum(k) FROM d.a")"
check "keeper: only the result, no intention" "all_0_3_1" "$(records $ZA all)"
check "result record: merged_by and attempt" "1	1" "$(q1 "SELECT value LIKE '%merged_by: %', value LIKE '%attempt: %' FROM system.zookeeper WHERE path = '$ZA/parts/all' AND name = 'all_0_3_1'")"
check "outdated batch with the 4 sources" "1	1" "$(q1 "SELECT count(), max(value LIKE '%parts: 4\n%') FROM system.zookeeper WHERE path = '$ZA/outdated_parts'")"
check "sources Outdated on s1" "4" "$(q1 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'a' AND name LIKE 'all\\__\\__\\_0' AND _state = 'Outdated'")"
check "OptimizeSync event" "1" "$(O1=$(ev 9601 SharedMergeTreeOptimizeSync); [ $O1 -gt $O0 ] && echo 1 || echo "$O0->$O1")"

echo "== 2. OPTIMIZE with alter_sync = 0 returns before the merge; the merge commits in the background"
mk y "$NOBG" "$NOBG"; ZY=$Z
for i in 1 2 3; do q1 "INSERT INTO d.y $S VALUES ($i)"; done
check "async optimize" "" "$(q1 "OPTIMIZE TABLE d.y FINAL SETTINGS alter_sync = 0")"
check "merged on s2" "all_0_2_1" "$(wait_eq 9602 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.parts WHERE database = 'd' AND table = 'y' AND active ORDER BY name)" all_0_2_1)"
check "keeper: result only" "all_0_2_1" "$(records $ZY all)"

echo "== 3. takeover of an intention whose executor is gone (hand-made intention of replica s9)"
mk k "$NOBG" "$NOBG"; ZK=$Z
for i in 1 2 3; do q1 "INSERT INTO d.k $S VALUES ($i)"; done
check "s2 sees 3 parts" "3" "$(wait_eq 9602 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'k' AND active" 3)"
ID=aaaaaaaa-0000-4000-8000-000000000003
SRC=$(q1 "SELECT name, czxid FROM system.zookeeper WHERE path = '$ZK/parts/all' ORDER BY name" | awk '{printf "%s\\t%s\\n", $1, $2}')
INT="format version: 1\\nid: $ID\\ntype: merge\\nresult: all_0_2_1\\nreplica: s9\\nreplica_generation: 1\\ndeduplicate: 0\\ncleanup: 0\\nfinal: 0\\nmerge_type: 1\\ndeduplicate_by_columns: 0\\nsources: 3\\n$SRC"
LOCK="format version: 1\\nmetadata_version: 0\\nlocked_by: $ID\\n"
# The locks first, then the intention (a claim does both in one multi).
q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('all_0_0_0', '$ZK/parts/all', '$LOCK'), ('all_1_1_0', '$ZK/parts/all', '$LOCK'), ('all_2_2_0', '$ZK/parts/all', '$LOCK')"
q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('intention-all_0_2_1', '$ZK/parts/all', '$INT'), ('all', '$ZK/parts', ''), ('virtual_parts', '$ZK', '')"
check "taken over and committed" "all_0_2_1" "$(wait_eq 9601 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.zookeeper WHERE path = '$ZK/parts/all' ORDER BY name)" all_0_2_1 30)"
check "result made under the same intention id" "1" "$(q1 "SELECT value LIKE '%merged_by: $ID%' FROM system.zookeeper WHERE path = '$ZK/parts/all' AND name = 'all_0_2_1'")"
check "both replicas merged" "all_0_2_1|all_0_2_1" "$(active 1 k)|$(wait_eq 9602 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.parts WHERE database = 'd' AND table = 'k' AND active ORDER BY name)" all_0_2_1)"
echo "info: takeover logged on s1: $(grep -c 'Took over intention all_0_2_1 of replica s9' $T/s1/server.log) s2: $(grep -c 'Took over intention all_0_2_1 of replica s9' $T/s2/server.log)"

echo "== 4. smt_force_takeover_predicate_true: s2 takes over the merge s1 is running; s1's commit fails (regression: old worker's reply)"
mk w "$NOASSIGN" "$NOBG"; ZW=$Z
for i in 1 2 3; do q1 "INSERT INTO d.w $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'w' AND active" 3 >/dev/null
q2 "SYSTEM ENABLE FAILPOINT smt_force_takeover_predicate_true"
q1 "SYSTEM ENABLE FAILPOINT smt_merge_task_sleep_in_prepare"
R=$(q1 "OPTIMIZE TABLE d.w FINAL" 60)
q2 "SYSTEM DISABLE FAILPOINT smt_force_takeover_predicate_true"
echo "info: old worker's reply: $(echo "$R" | head -c 300)"
check "old worker's commit refused (logged: the taker published first)" "1" "$(refused 1 w all_0_2_1)"
check "s2 took it over" "1" "$(grep -q 'Took over intention all_0_2_1 of replica s1' $T/s2/server.log && echo 1 || echo 0)"
check "the taker committed all_0_2_1, the old worker did not" "1|0" "$(merged 2 w all_0_2_1)|$(merged 1 w all_0_2_1)"
check "old worker's OPTIMIZE then succeeds (selects again)" "" "$(code_of "$R")"
check "one part with all rows on both replicas" "6	3	1	1|6	3	1	1" "$(one_part 1 w)|$(wait_eq 9602 "SELECT sum(k), count(), uniqExact(_part), min(_part) LIKE 'all\\_0\\_2\\_%' FROM d.w" "$(one_part 1 w)")"
echo "info: keeper records: $(records $ZW all)"
check "keeper: one result record (a reselecting FINAL may merge it again), no intention, nothing locked" "1|0" "$(records $ZW all | grep -cxE 'all_0_2_[0-9]+')|$(q1 "SELECT countIf(value LIKE '%locked_by%') FROM system.zookeeper WHERE path = '$ZW/parts/all'")"

echo "== 5. smt_commit_merge_change_version_before_op: the commit fails on the intention version; the intention is released"
mk c "$NOASSIGN" "$NOBG"; ZC=$Z
for i in 1 2 3; do q1 "INSERT INTO d.c $S VALUES ($i)"; done
q1 "SYSTEM ENABLE FAILPOINT smt_commit_merge_change_version_before_op"
R=$(q1 "OPTIMIZE TABLE d.c FINAL" 60)
check "commit refused, reason: intention (logged)" "1" "$(refused 1 c all_0_2_1 'the intention was taken over or removed')"
# The intention has a new version: the failed task does not touch it; the replica releases it as left behind, and only then
# can the OPTIMIZE claim the sources again.
check "intention released as left behind" "1" "$(logged 1 c 'Releasing intention all_0_2_1 this replica left')"
check "OPTIMIZE succeeds (selects again after the release)" "" "$(code_of "$R")"
check "committed once, after the release" "1|0" "$(merged 1 c all_0_2_1)|$(merged 2 c all_0_2_1)"
check "merged" "all_0_2_1" "$(records $ZC all)"
check "sources unlocked" "0" "$(q1 "SELECT countIf(value LIKE '%locked_by%') FROM system.zookeeper WHERE path = '$ZC/parts/all'")"

echo "== 6. smt_merge_mutate_intention_freeze_in_destructor: the release is left to the background task, which does it"
mk f "$NOASSIGN" "$NOBG"; ZF=$Z
for i in 1 2 3; do q1 "INSERT INTO d.f $S VALUES ($i)"; done
q1 "SYSTEM ENABLE FAILPOINT smt_commit_merge_change_version_before_op"
q1 "SYSTEM ENABLE FAILPOINT smt_merge_mutate_intention_freeze_in_destructor"
R=$(q1 "OPTIMIZE TABLE d.f FINAL" 60)
check "commit refused (logged)" "1" "$(refused 1 f all_0_2_1)"
check "the release was left to the background (logged)" "1" "$([ "$(logged 1 f 'Intention all_0_2_1 is not released yet, will retry')" -ge 1 ] && echo 1 || echo 0)"
check "released later, then selected again: OPTIMIZE succeeds" "" "$(code_of "$R")"
check "committed once, after the release" "1|0" "$(merged 1 f all_0_2_1)|$(merged 2 f all_0_2_1)"
check "merged" "all_0_2_1" "$(records $ZF all)"
check "unlocked" "0" "$(q1 "SELECT countIf(value LIKE '%locked_by%') FROM system.zookeeper WHERE path = '$ZF/parts/all'")"

echo "== 7. unknown outcome of the commit (smt_commit_merge_mutate_zk_fail_after_op / _before_op): decided by attempt id / intention"
mk h "$NOASSIGN" "$NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"; ZH=$Z
for i in 1 2 3 4 5 6; do q1 "INSERT INTO d.h $S VALUES ($i)"; done
q1 "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op"
R=$(q1 "OPTIMIZE TABLE d.h PARTITION ID '0' FINAL" 60)
check "after_op: OPTIMIZE succeeds (attempt found)" "" "$R"
check "after_op: merged" "0_0_2_1" "$(q1 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.zookeeper WHERE path = '$ZH/parts/0' ORDER BY name)")"
wait_eq 9601 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 'h'" 0 30 >/dev/null
q1 "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_before_op"
R=$(q1 "OPTIMIZE TABLE d.h PARTITION ID '1' FINAL" 60)
check "before_op: OPTIMIZE succeeds (sent again)" "" "$R"
check "before_op: merged" "1_0_2_1" "$(q1 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.zookeeper WHERE path = '$ZH/parts/1' ORDER BY name)")"
check "rows on s2" "21" "$(wait_eq 9602 "SELECT sum(k) FROM d.h" 21)"
wait_eq 9601 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 'h'" 0 30 >/dev/null

echo "== 8. SYSTEM STOP MERGES stops this replica only"
mk s "$NOBG" "$NOBG"; ZS=$Z
for i in 1 2 3; do q1 "INSERT INTO d.s $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 's' AND active" 3 >/dev/null
q1 "SYSTEM STOP MERGES d.s"
R=$(q1 "OPTIMIZE TABLE d.s FINAL" 60)
check "s1 refuses" "(ABORTED)" "$(code_of "$R")"
check "nothing left locked" "all_0_0_0,all_1_1_0,all_2_2_0|0" "$(records $ZS all)|$(q1 "SELECT countIf(value LIKE '%locked_by%') FROM system.zookeeper WHERE path = '$ZS/parts/all'")"
check "s2 merges" "" "$(q2 "OPTIMIZE TABLE d.s FINAL")"
check "merged" "all_0_2_1" "$(records $ZS all)"
q1 "SYSTEM START MERGES d.s"

echo "== 9. TTL merge: all rows expire; the result is a real (empty) part published the same way"
mk ttl "$NOBG" "$NOBG" "(d DateTime, k UInt64)" "PARTITION BY tuple() ORDER BY k TTL d + INTERVAL 1 SECOND"; ZT=$Z
q1 "INSERT INTO d.ttl $S VALUES (now() - 100, 1)"; q1 "INSERT INTO d.ttl $S VALUES (now() - 100, 2)"
R=$(q1 "OPTIMIZE TABLE d.ttl FINAL" 60)
check "optimize" "" "$R"
check "no rows on s2" "0" "$(wait_eq 9602 "SELECT count() FROM d.ttl" 0)"
echo "info: ttl records in Keeper: $(records $ZT all); s1 active: $(active 1 ttl)"

echo "== 10. two replicas select merges at the same time (background, default selection)"
mk r "merge_selecting_sleep_ms = 200" "merge_selecting_sleep_ms = 200"; ZR=$Z
A1=$(ev 9601 SharedMergeTreeMergeMutationAssignmentSuccessful); A2=$(ev 9602 SharedMergeTreeMergeMutationAssignmentSuccessful)
C1=$(ev 9601 SharedMergeTreeMergeMutationAssignmentFailedWithConflict); C2=$(ev 9602 SharedMergeTreeMergeMutationAssignmentFailedWithConflict)
for i in $(seq 1 30); do if [ $((i % 2)) = 1 ]; then q1 "INSERT INTO d.r $S VALUES ($i)"; else q2 "INSERT INTO d.r $S VALUES ($i)"; fi; done
sleep 10
for _ in $(seq 1 60); do
    [ "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZR/parts/all' AND name LIKE 'intention-%'")" = 0 ] && break; sleep 0.5
done
KR=$(q1 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.zookeeper WHERE path = '$ZR/parts/all' ORDER BY name)")
check "s1 active = Keeper" "$KR" "$(wait_eq 9601 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.parts WHERE database = 'd' AND table = 'r' AND active ORDER BY name)" "$KR")"
check "s2 active = Keeper" "$KR" "$(wait_eq 9602 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.parts WHERE database = 'd' AND table = 'r' AND active ORDER BY name)" "$KR")"
check "rows" "30	465|30	465" "$(q1 "SELECT count(), sum(k) FROM d.r")|$(q2 "SELECT count(), sum(k) FROM d.r")"
check "merged" "1" "$(q1 "SELECT count() < 30 FROM system.parts WHERE database = 'd' AND table = 'r' AND active")"
echo "info: parts now $KR; claims s1 $(( $(ev 9601 SharedMergeTreeMergeMutationAssignmentSuccessful) - A1 )) s2 $(( $(ev 9602 SharedMergeTreeMergeMutationAssignmentSuccessful) - A2 )); conflicts s1 $(( $(ev 9601 SharedMergeTreeMergeMutationAssignmentFailedWithConflict) - C1 )) s2 $(( $(ev 9602 SharedMergeTreeMergeMutationAssignmentFailedWithConflict) - C2 ))"

echo "== 11. hot partition: continuous inserts on both replicas, merges still commit (regression: no livelock)"
mk hp "merge_selecting_sleep_ms = 200" "merge_selecting_sleep_ms = 200"; ZP=$Z
writer() {  # writer <port> <first key>: 150 inserts, one every ~0.1 s; prints the number of failures
    local f=0
    for i in $(seq 0 149); do
        timeout 60 "$CH" client --port "$1" -q "INSERT INTO d.hp $S VALUES ($(( $2 + i )))" >/dev/null 2>&1 < /dev/null || f=$((f+1))
        sleep 0.1
    done
    echo $f > $T/writer.$1
}
writer 9601 0 & W1=$!
writer 9602 1000 & W2=$!
wait $W1 $W2
check "no failed inserts" "0 0" "$(cat $T/writer.9601) $(cat $T/writer.9602)"
check "all rows on both" "300|300" "$(wait_eq 9601 "SELECT count() FROM d.hp" 300)|$(wait_eq 9602 "SELECT count() FROM d.hp" 300)"
check "merges committed during the writes" "1" "$(q1 "SELECT countIf(value LIKE '%merged_by: %') > 0 FROM system.zookeeper WHERE path = '$ZP/parts/all'")"
echo "info: hot partition: active parts $(q1 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'hp' AND active"), max level $(q1 "SELECT max(level) FROM system.parts WHERE database = 'd' AND table = 'hp' AND active")"

echo "== 12. system.virtual_parts shows an intention with its sources and executor"
mk v "$NOBG" "$NOBG"; ZV=$Z
for i in 1 2; do q1 "INSERT INTO d.v $S VALUES ($i)"; done
q1 "SYSTEM STOP MERGES d.v"; q2 "SYSTEM STOP MERGES d.v"   # nobody takes it over or executes it
ID=bbbbbbbb-0000-4000-8000-000000000012
SRC=$(q1 "SELECT name, czxid FROM system.zookeeper WHERE path = '$ZV/parts/all' ORDER BY name" | awk '{printf "%s\\t%s\\n", $1, $2}')
INT="format version: 1\\nid: $ID\\ntype: merge\\nresult: all_0_1_1\\nreplica: s9\\nreplica_generation: 1\\ndeduplicate: 0\\ncleanup: 0\\nfinal: 0\\nmerge_type: 1\\ndeduplicate_by_columns: 0\\nsources: 2\\n$SRC"
q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('intention-all_0_1_1', '$ZV/parts/all', '$INT'), ('all', '$ZV/parts', ''), ('virtual_parts', '$ZV', '')"
check "intention row on s2" "Intention	['all_0_0_0','all_1_1_0']	s9" "$(wait_eq 9602 "SELECT type, source_parts, assigned_replica FROM system.virtual_parts WHERE table = 'v' AND name = 'intention-all_0_1_1'" "Intention	['all_0_0_0','all_1_1_0']	s9")"

echo "== 13. a replica releases the intentions it left (older generation), even with assignments off; nobody executes them"
mk o "$NOASSIGN" "$NOASSIGN"; ZO=$Z
for i in 1 2 3; do q1 "INSERT INTO d.o $S VALUES ($i)"; done
ID=cccccccc-0000-4000-8000-000000000013
SRC=$(q1 "SELECT name, czxid FROM system.zookeeper WHERE path = '$ZO/parts/all' ORDER BY name" | awk '{printf "%s\\t%s\\n", $1, $2}')
INT="format version: 1\\nid: $ID\\ntype: merge\\nresult: all_0_2_1\\nreplica: s1\\nreplica_generation: 1\\ndeduplicate: 0\\ncleanup: 0\\nfinal: 0\\nmerge_type: 1\\ndeduplicate_by_columns: 0\\nsources: 3\\n$SRC"
LOCK="format version: 1\\nmetadata_version: 0\\nlocked_by: $ID\\n"
q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('all_0_0_0', '$ZO/parts/all', '$LOCK'), ('all_1_1_0', '$ZO/parts/all', '$LOCK'), ('all_2_2_0', '$ZO/parts/all', '$LOCK')"
q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('intention-all_0_2_1', '$ZO/parts/all', '$INT'), ('all', '$ZO/parts', ''), ('virtual_parts', '$ZO', '')"
check "released, not merged" "all_0_0_0,all_1_1_0,all_2_2_0" "$(wait_eq 9601 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.zookeeper WHERE path = '$ZO/parts/all' ORDER BY name)" all_0_0_0,all_1_1_0,all_2_2_0 20)"
check "unlocked" "0" "$(q1 "SELECT countIf(value LIKE '%locked_by%') FROM system.zookeeper WHERE path = '$ZO/parts/all'")"

echo "== 14. OPTIMIZE without PARTITION and FINAL; optimize_skip_merged_partitions"
mk n "$NOASSIGN" "$NOASSIGN"; ZN=$Z
for i in 1 2 3; do q1 "INSERT INTO d.n $S VALUES ($i)"; done
check "optimize (no partition, no final)" "" "$(q1 "OPTIMIZE TABLE d.n")"
check "merged" "all_0_2_1" "$(records $ZN all)"
check "optimize final, skip merged partitions" "" "$(q1 "OPTIMIZE TABLE d.n FINAL SETTINGS optimize_skip_merged_partitions = 1")"
check "skipped: the same part" "all_0_2_1" "$(records $ZN all)"
check "optimize final again" "" "$(q1 "OPTIMIZE TABLE d.n FINAL")"
check "merged again" "all_0_2_2" "$(records $ZN all)"
check "CLEANUP only for Replacing" "(CANNOT_ASSIGN_OPTIMIZE)" "$(code_of "$(q1 "OPTIMIZE TABLE d.n FINAL CLEANUP")")"

echo "== 14b. OPTIMIZE FINAL over partitions, one already merged, skip merged partitions: no wait, no error (round 2 N1)"
mk mp "$NOASSIGN" "$NOASSIGN" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"; ZMP=$Z
for i in 2 4 6; do q1 "INSERT INTO d.mp $S VALUES ($i)"; done
q1 "OPTIMIZE TABLE d.mp PARTITION ID '0' FINAL"
for i in 1 3; do q1 "INSERT INTO d.mp $S VALUES ($i)"; done
START=$(date +%s)
check "optimize final (skip merged, throw if noop)" "" "$(q1 "OPTIMIZE TABLE d.mp FINAL SETTINGS optimize_skip_merged_partitions = 1, optimize_throw_if_noop = 1")"
SEC=$(( $(date +%s) - START ))
check "no wait on the merged partition" "1" "$([ $SEC -lt 10 ] && echo 1 || echo "${SEC}s")"
check "merged partition untouched, the other merged" "0_0_2_1|1_0_1_1" "$(records $ZMP 0)|$(records $ZMP 1)"

echo "== 15. failed merges do not leak the count of running merges (background and sync)"
mk lk "$NOASSIGN" "$NOASSIGN"; ZL=$Z
for i in 1 2 3; do q1 "INSERT INTO d.lk $S VALUES ($i)"; done
# The failpoint below is one-shot per server: a background merge of an earlier table must not take it before the OPTIMIZE.
for t in $(q1 "SELECT name FROM system.tables WHERE database = 'd' AND engine = 'SharedMergeTree' AND name != 'lk'"); do
    q1 "SYSTEM STOP MERGES d.$t" >/dev/null 2>&1
done
for t in $(q2 "SELECT name FROM system.tables WHERE database = 'd' AND engine = 'SharedMergeTree' AND name != 'lk'"); do
    q2 "SYSTEM STOP MERGES d.$t" >/dev/null 2>&1
done
F=0
for round in $(seq 1 35); do
    q1 "SYSTEM ENABLE FAILPOINT smt_commit_merge_change_version_before_op"
    q1 "OPTIMIZE TABLE d.lk FINAL SETTINGS alter_sync = 0" >/dev/null
    [ "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZL/parts/all'" 3 20)" = 3 ] || F=$((F+1))
done
q1 "SYSTEM DISABLE FAILPOINT smt_commit_merge_change_version_before_op"
check "35 background merges failed and were released" "0" "$F"
q1 "SYSTEM STOP MERGES d.lk"
for round in $(seq 1 5); do q1 "OPTIMIZE TABLE d.lk FINAL" >/dev/null; done
q1 "SYSTEM START MERGES d.lk"
check "nothing counted as running" "0" "$(wait_eq 9601 "SELECT merges_in_queue FROM system.replicas WHERE database = 'd' AND table = 'lk'" 0 20)"
check "a merge still works" "" "$(q1 "OPTIMIZE TABLE d.lk FINAL SETTINGS alter_sync = 0")"
check "merged in the background" "all_0_2_1" "$(wait_eq 9601 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.zookeeper WHERE path = '$ZL/parts/all' ORDER BY name)" all_0_2_1 30)"

echo "== 16. a partition with one part: the background TTL merge runs (no OPTIMIZE)"
mk t1 "merge_selecting_sleep_ms = 300" "$NOASSIGN" "(d DateTime, k UInt64)" "PARTITION BY tuple() ORDER BY k TTL d + INTERVAL 1 SECOND"; ZT1=$Z
q1 "INSERT INTO d.t1 $S VALUES (now() - 100, 1), (now() - 100, 2)"
check "rows expired by a background merge" "0|0" "$(wait_eq 9601 "SELECT count() FROM d.t1" 0 60)|$(wait_eq 9602 "SELECT count() FROM d.t1" 0 30)"
echo "info: t1 records: $(records $ZT1 all)"

echo "== 17. an intention taken away and back while the old holder is still alive: the new holder keeps it (round 2 N2)"
mk nr "$NOBG" "$NOBG"; ZNR=$Z
for i in 1 2 3; do q1 "INSERT INTO d.nr $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'nr' AND active" 3 >/dev/null
held_by() { echo "SELECT count() FROM system.zookeeper WHERE path = '$ZNR/parts/all' AND name = 'intention-all_0_2_1' AND value LIKE '%replica: $1\n%'"; }
q2 "SYSTEM ENABLE FAILPOINT smt_sleep_in_schedule_data_processing_job"   # s2 keeps what it takes over queued
q1 "SYSTEM ENABLE FAILPOINT smt_merge_task_sleep_in_prepare"            # the old holder (A) sleeps 3 s
( q1 "OPTIMIZE TABLE d.nr FINAL" 150 > $T/nr.opt ) & OPT=$!
check "A claimed" "1" "$(wait_eq 9601 "$(held_by s1)" 1 5)"
q2 "SYSTEM ENABLE FAILPOINT smt_force_takeover_predicate_true"
check "s2 took it" "1" "$(wait_eq 9601 "$(held_by s2)" 1 5)"
q2 "SYSTEM DISABLE FAILPOINT smt_force_takeover_predicate_true"
q1 "SYSTEM ENABLE FAILPOINT smt_sleep_in_schedule_data_processing_job"   # s1 keeps the taken-back merge (C) queued
q1 "SYSTEM ENABLE FAILPOINT smt_force_takeover_predicate_true"
check "s1 took it back" "1" "$(wait_eq 9601 "$(held_by s1)" 1 5)"
q1 "SYSTEM DISABLE FAILPOINT smt_force_takeover_predicate_true"
# A's commit is refused; A then selects again and waits for C's intention (A is still alive meanwhile).
check "A's commit refused (logged)" "1" "$(for _ in $(seq 1 30); do [ "$(refused 1 nr all_0_2_1)" -ge 1 ] && break; sleep 0.5; done; refused 1 nr all_0_2_1)"
sleep 3   # several rounds of releasing what this replica left
check "C still holds the intention while A is alive" "1|1" "$(q1 "$(held_by s1)")|$(kill -0 $OPT 2>/dev/null && echo 1 || echo 0)"
check "not released as left behind" "0" "$(logged 1 nr 'Releasing intention all_0_2_1 this replica left')"
q1 "SYSTEM DISABLE FAILPOINT smt_sleep_in_schedule_data_processing_job"
check "C merged it" "1" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZNR/parts/all' AND name LIKE 'all\\_0\\_2\\_%' AND name NOT LIKE 'intention%'" 1 30)"
q2 "SYSTEM DISABLE FAILPOINT smt_sleep_in_schedule_data_processing_job"
wait $OPT
check "A then succeeds" "" "$(code_of "$(cat $T/nr.opt)")"
check "all_0_2_1 committed once: by C (s1), nothing on s2" "1|0" "$(merged 1 nr all_0_2_1)|$(merged 2 nr all_0_2_1)"
check "rows" "6|6" "$(q1 "SELECT sum(k) FROM d.nr")|$(wait_eq 9602 "SELECT sum(k) FROM d.nr" 6)"
echo "info: keeper records: $(records $ZNR all)"
check "keeper: one result record (a reselecting FINAL may merge it again), no intention, nothing locked" "1|0" "$(records $ZNR all | grep -cxE 'all_0_2_[0-9]+')|$(q1 "SELECT countIf(value LIKE '%locked_by%') FROM system.zookeeper WHERE path = '$ZNR/parts/all'")"

echo "PASS=$PASS FAIL=$FAIL"
