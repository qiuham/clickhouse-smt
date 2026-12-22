#!/bin/bash
# Design step 6 (merges, way B: the merge coordinator; the default). Three replicas: the step-2 directory, ports and keeper,
# plus a third server (9603, interserver 9613) with a copy of the configuration of s2.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/s3 $T/keeper
CFGM=$T/cfg6m; rm -rf $CFGM; mkdir -p $CFGM; cp $CFG/*.xml $CFGM/
sed -e 's#/s2/#/s3/#g; s#>9602<#>9603<#; s#>9612<#>9613<#; s#<replica>s2<#<replica>s3<#; s#txn_step2_s2#txn_step2_s3#' $CFGM/server2.xml > $CFGM/server3.xml
CFG=$CFGM
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1; start_server 3 || exit 1
echo "run $SMT_RUN"
q3() { timeout "${2:-120}" "$CH" client --port 9603 -q "$1" 2>&1 < /dev/null; }
qp() { timeout 120 "$CH" client --port "$1" -q "$2" 2>&1 < /dev/null; }
ev() { "$CH" client --port "$1" -q "SELECT value FROM system.events WHERE event = '$2'" 2>/dev/null < /dev/null | awk 'END {print $1+0}'; }
met() { "$CH" client --port "$1" -q "SELECT value FROM system.metrics WHERE metric = '$2'" 2>/dev/null < /dev/null | awk 'END {print $1+0}'; }
S="SETTINGS async_insert = 0"
MANY="SETTINGS async_insert = 0, max_block_size = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0"
# Short periods of way B for the test (the defaults are 30 s, 10 s, 10 s).
B="shared_merge_tree_merge_coordinator_election_check_period_ms = 1000, shared_merge_tree_merge_coordinator_fetch_fresh_metadata_period_ms = 1000, shared_merge_tree_merge_coordinator_max_period_ms = 500, shared_merge_tree_merge_worker_regular_timeout_ms = 1000, merge_selecting_sleep_ms = 300, old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
n=0
mk() {  # mk <table> <settings> [columns] [extra]: the table on the three replicas; Keeper path in $Z
    n=$((n+1)); local u; u=$(printf "77777777-0000-4000-8000-%012d" $n)
    local cols=${3:-"(k UInt64)"} extra=${4:-"PARTITION BY tuple() ORDER BY k"}
    for p in 9601 9602 9603; do qp $p "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"; done
    Z="/clickhouse/tables/$u/default"
}
nodes() { q1 "SELECT count() FROM system.zookeeper WHERE path = '$1/merge_coordinator'"; }
leader() { q1 "SELECT value FROM system.zookeeper WHERE path = '$1/merge_coordinator' ORDER BY name LIMIT 1"; }
term() { q1 "SELECT czxid FROM system.zookeeper WHERE path = '$1/merge_coordinator' ORDER BY name LIMIT 1"; }
port_of() { echo "960${1#s}"; }
intentions() { q1 "SELECT count() FROM system.zookeeper WHERE path IN (SELECT '$1/parts/' || name FROM system.zookeeper WHERE path = '$1/parts') AND name LIKE 'intention-%'"; }
parts_per_partition_max() { q1 "SELECT max(c) FROM (SELECT partition_id, count() c FROM system.parts WHERE database = 'd' AND table = '$1' AND active GROUP BY partition_id)"; }
wait_merged() {  # wait_merged <table> <seconds> [parts]: every partition has fewer than [parts] (default 2) parts on s1
    local v
    for _ in $(seq 1 $(($2 * 2))); do v=$(parts_per_partition_max $1); [ "$v" -lt "${3:-2}" ] 2>/dev/null && break; sleep 0.5; done
    [ "$v" -lt "${3:-2}" ] 2>/dev/null && echo 1 || echo "$v"
}
for p in 9601 9602 9603; do qp $p "CREATE DATABASE d ENGINE = Atomic"; done

echo "== 1. way B is the default; one election node per replica; the smallest is the coordinator"
check "default enable_coordinated_merges" "1" "$(q1 "SELECT value FROM system.merge_tree_settings WHERE name = 'shared_merge_tree_enable_coordinated_merges'")"
mk a "$B" "(k UInt64)" "PARTITION BY k % 12 ORDER BY k"; ZA=$Z
check "three election nodes" "3" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZA/merge_coordinator'" 3 20)"
L=$(leader $ZA); echo "info: coordinator of a: $L, term $(term $ZA)"
check "the coordinator is a replica" "1" "$(echo "$L" | grep -cE '^s[123]$')"

echo "== 2. merges are distributed among the three replicas; way A selects nothing"
for p in 9601 9602 9603; do eval "C0_$p=$(ev $p SharedMergeTreeMergeMutationAssignmentSuccessful); A0_$p=$(ev $p SharedMergeTreeMergeMutationAssignmentAttempt); R0_$p=$(ev $p CoordinatedMergesMergeAssignmentRequest); W0_$p=$(ev $p CoordinatedMergesMergeWorkerUpdateCount)"; done
for r in 1 2 3; do q1 "INSERT INTO d.a $MANY SELECT number FROM numbers(36)"; done
# The simple merge selector does not merge a few small parts at once (its base): merged means fewer parts than inserted.
check "every partition merged" "1" "$(wait_merged a 90 9)"
check "rows" "1890|1890|1890" "$(q1 "SELECT sum(k) FROM d.a")|$(wait_eq 9602 "SELECT sum(k) FROM d.a" 1890 30)|$(wait_eq 9603 "SELECT sum(k) FROM d.a" 1890 30)"
CL=""; ACT=0; ATT=0; REQ=0; WRK=0
for p in 9601 9602 9603; do
    c=$(( $(ev $p SharedMergeTreeMergeMutationAssignmentSuccessful) - $(eval echo \$C0_$p) )); CL="$CL $p:$c"; [ $c -gt 0 ] && ACT=$((ACT+1))
    ATT=$(( ATT + $(ev $p SharedMergeTreeMergeMutationAssignmentAttempt) - $(eval echo \$A0_$p) ))
    [ $(( $(ev $p CoordinatedMergesMergeAssignmentRequest) - $(eval echo \$R0_$p) )) -gt 0 ] && REQ=$((REQ+1))
    [ $(( $(ev $p CoordinatedMergesMergeWorkerUpdateCount) - $(eval echo \$W0_$p) )) -gt 0 ] && WRK=$((WRK+1))
done
echo "info: claims per replica:$CL"
check "merges claimed on at least two replicas" "1" "$([ $ACT -ge 2 ] && echo 1 || echo "$CL")"
check "way A did not select (no assignment attempts)" "0" "$ATT"
check "every replica asked the coordinator" "3|3" "$REQ|$WRK"
LP=$(port_of $L)
check "coordinator events on the coordinator" "1|1|1|1|1|1" "$(for e in CoordinatedMergesMergeCoordinatorUpdateCount CoordinatedMergesMergeCoordinatorFetchMetadataMicroseconds CoordinatedMergesMergeCoordinatorSelectMergesMicroseconds CoordinatedMergesMergeAssignmentResponse CoordinatedMergesMergeCoordinatorLockStateExclusivelyCount CoordinatedMergesMergeCoordinatorLockStateForShareCount; do [ $(ev $LP $e) -gt 0 ] && echo -n 1 || echo -n 0; [ $e = CoordinatedMergesMergeCoordinatorLockStateForShareCount ] || echo -n "|"; done)"
check "no intention left" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path IN (SELECT '$ZA/parts/' || name FROM system.zookeeper WHERE path = '$ZA/parts') AND name LIKE 'intention-%'" 0 30)"

echo "== 3. a request with another term is refused; the coordinator answers the right term"
TM=$(term $ZA)
ask() {  # ask <term>: posts a request of a fake replica that does not accept merges
    printf 'term: %s\nreplica: probe\ngeneration: 0\ncapacity: 1\nrunning: 0\naccepts: 0\nclaimed: 0\nfailed: 0\n' "$1" |
        curl -s --data-binary @- "http://127.0.0.1:961${L#s}/?endpoint=SharedMergeTreeMergeCoordinator:$ZA/replicas/$L&protocol_version=1&compress=false"
}
check "old term refused" "coordinator: 0" "$(ask 1 | head -1)"
check "the right term answered" "coordinator: 1|term: $TM" "$(ask $TM | head -2 | paste -sd '|')"
check "unknown protocol version refused" "1" "$(curl -s -o /dev/null -w '%{http_code}' --data-binary 'x' "http://127.0.0.1:961${L#s}/?endpoint=SharedMergeTreeMergeCoordinator:$ZA/replicas/$L&protocol_version=9&compress=false" | grep -vc '^200$')"

echo "== 4. the coordinator is killed: another replica becomes coordinator (new term); merges go on; it comes back as a worker"
kill -9 "$(cat $T/$L.pid)" 2>/dev/null; rm -f $T/$L.pid
OTHER=$(for s in s1 s2 s3; do [ $s != $L ] && echo $s && break; done); OP=$(port_of $OTHER)
L2=""; for _ in $(seq 1 60); do L2=$(qp $OP "SELECT value FROM system.zookeeper WHERE path = '$ZA/merge_coordinator' ORDER BY name LIMIT 1"); [ -n "$L2" ] && [ "$L2" != "$L" ] && break; sleep 0.5; done
T2=$(qp $OP "SELECT czxid FROM system.zookeeper WHERE path = '$ZA/merge_coordinator' ORDER BY name LIMIT 1")
echo "info: old coordinator $L (term $TM), new $L2 (term $T2)"
check "new coordinator, new term" "1|1" "$([ -n "$L2" ] && [ "$L2" != "$L" ] && echo 1 || echo 0)|$([ "$T2" != "$TM" ] && echo 1 || echo 0)"
K0=0; for s in s1 s2 s3; do [ $s != $L ] && K0=$((K0 + $(ev $(port_of $s) SharedMergeTreeMergeMutationAssignmentSuccessful))); done
qp $OP "INSERT INTO d.a $MANY SELECT number + 1000 FROM numbers(72)"
check "merges go on without the old coordinator" "1" "$(for _ in $(seq 1 120); do K=0; for s in s1 s2 s3; do [ $s != $L ] && K=$((K + $(ev $(port_of $s) SharedMergeTreeMergeMutationAssignmentSuccessful))); done; [ $K -ge $((K0 + 12)) ] && break; sleep 0.5; done; [ $K -ge $((K0 + 12)) ] && echo 1 || echo "$K0 -> $K")"
start_server ${L#s} || exit 1
check "the old coordinator is back, as a worker" "3|$L2" "$(wait_eq $OP "SELECT count() FROM system.zookeeper WHERE path = '$ZA/merge_coordinator'" 3 30)|$(qp $OP "SELECT value FROM system.zookeeper WHERE path = '$ZA/merge_coordinator' ORDER BY name LIMIT 1")"
check "no intention left after the restart" "0" "$(wait_eq $OP "SELECT count() FROM system.zookeeper WHERE path IN (SELECT '$ZA/parts/' || name FROM system.zookeeper WHERE path = '$ZA/parts') AND name LIKE 'intention-%'" 0 60)"
check "rows after the restart" "1890" "$(wait_eq $(port_of $L) "SELECT sum(k) - 1000 * 72 - 2556 FROM d.a" 1890 60)"

echo "== 5. enable = 0, activate = 1: the coordinator runs (statistics), assigns nothing; merges by way A"
for p in 9601 9602 9603; do eval "U0_$p=$(ev $p CoordinatedMergesMergeCoordinatorUpdateCount); A0_$p=$(ev $p SharedMergeTreeMergeMutationAssignmentAttempt)"; done
mk s "$B, shared_merge_tree_enable_coordinated_merges = 0, shared_merge_tree_activate_coordinated_merges_tasks = 1"; ZS=$Z
check "election nodes" "3" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZS/merge_coordinator'" 3 20)"
q1 "INSERT INTO d.s $MANY SELECT number FROM numbers(6)"
check "merged (way A)" "1" "$(wait_merged s 60)"
UP=0; AT=0; for p in 9601 9602 9603; do UP=$(( UP + $(ev $p CoordinatedMergesMergeCoordinatorUpdateCount) - $(eval echo \$U0_$p) )); AT=$(( AT + $(ev $p SharedMergeTreeMergeMutationAssignmentAttempt) - $(eval echo \$A0_$p) )); done
check "coordinator rounds ran, way A selected" "1|1" "$([ $UP -gt 0 ] && echo 1 || echo 0)|$([ $AT -gt 0 ] && echo 1 || echo 0)"
SL=$(leader $ZS); check "nothing assigned by its coordinator" "0" "$(met $(port_of $SL) CoordinatedMergesCoordinatorAssignedMerges)"

echo "== 6. enable = 0, activate = 0: no election, way A"
mk o "$B, shared_merge_tree_enable_coordinated_merges = 0"; ZO=$Z
sleep 3
check "no election node" "0" "$(nodes $ZO)"
q1 "INSERT INTO d.o $MANY SELECT number FROM numbers(6)"
check "merged (way A)" "1" "$(wait_merged o 60)"

echo "== 7. assignments disabled: nothing merged in the background; OPTIMIZE still merges"
mk x "$B, shared_merge_tree_disable_merges_and_mutations_assignment = 1"; ZX=$Z
q1 "INSERT INTO d.x $MANY SELECT number FROM numbers(5)"
sleep 5
check "not merged" "5" "$(parts_per_partition_max x)"
check "optimize" "" "$(q1 "OPTIMIZE TABLE d.x FINAL")"
check "merged by OPTIMIZE" "1" "$(parts_per_partition_max x)"

echo "== 8. SYSTEM STOP MERGES on s2: s2 claims nothing, the others merge"
mk m "$B" "(k UInt64)" "PARTITION BY k % 12 ORDER BY k"; ZM=$Z
q2 "SYSTEM STOP MERGES d.m"
C2=$(ev 9602 SharedMergeTreeMergeMutationAssignmentSuccessful)
q1 "INSERT INTO d.m $MANY SELECT number FROM numbers(72)"
check "merged by s1 and s3" "1" "$(wait_merged m 90 6)"
check "s2 claimed nothing" "0" "$(( $(ev 9602 SharedMergeTreeMergeMutationAssignmentSuccessful) - C2 ))"
q2 "SYSTEM START MERGES d.m"

echo "== 9. OPTIMIZE FINAL while the coordinator assigns merges of the same partition"
mk p "$B"; ZP=$Z
q1 "INSERT INTO d.p $MANY SELECT number FROM numbers(30)"
R=$(q2 "OPTIMIZE TABLE d.p FINAL")
echo "info: optimize: ${R:-ok}"
q2 "OPTIMIZE TABLE d.p FINAL" >/dev/null
check "one part in the end" "1" "$(wait_merged p 60)"
check "rows" "435" "$(q1 "SELECT sum(k) FROM d.p")"
check "no intention left" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path IN (SELECT '$ZP/parts/' || name FROM system.zookeeper WHERE path = '$ZP/parts') AND name LIKE 'intention-%'" 0 30)"

echo "== 10. the Trivial merge selector (one constraint per request)"
mk tr "$B, merge_selector_algorithm = 'Trivial'"
q1 "INSERT INTO d.tr $MANY SELECT number FROM numbers(12)"
check "merged" "1" "$([ "$(for _ in $(seq 1 120); do v=$(parts_per_partition_max tr); [ "$v" -lt 12 ] 2>/dev/null && break; sleep 0.5; done; echo $v)" -lt 12 ] && echo 1 || echo 0)"

echo "== 11. water_filling distributes too"
mk wf "$B, shared_merge_tree_merge_coordinator_distribution_algorithm = 'water_filling'" "(k UInt64)" "PARTITION BY k % 12 ORDER BY k"
q1 "INSERT INTO d.wf $MANY SELECT number FROM numbers(72)"
check "merged" "1" "$(wait_merged wf 90 6)"

echo "== 13. (review 1) the election node of the coordinator is removed from outside: it rejoins, another one leads"
kc() { timeout 30 "$CH" keeper-client --host 127.0.0.1 --port 9681 -q "$1" 2>&1 < /dev/null; }
mk e "$B" "(k UInt64)" "PARTITION BY k % 12 ORDER BY k"; ZE=$Z
wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZE/merge_coordinator'" 3 20 >/dev/null
EL=$(leader $ZE); EN=$(q1 "SELECT name FROM system.zookeeper WHERE path = '$ZE/merge_coordinator' ORDER BY name LIMIT 1"); ET=$(term $ZE)
kc "rm '$ZE/merge_coordinator/$EN'" >/dev/null
check "three nodes again (the removed one rejoins)" "3" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZE/merge_coordinator'" 3 30)"
check "a new term" "1" "$([ "$(term $ZE)" != "$ET" ] && echo 1 || echo 0)"
q1 "INSERT INTO d.e $MANY SELECT number FROM numbers(72)"
check "merges under the new coordinator" "1" "$(wait_merged e 90 6)"
echo "info: coordinator $EL (term $ET) removed; now $(leader $ZE) (term $(term $ZE))"

echo "== 14. (review 1) a worker restarts (new generation): merges go on, it claims again"
WK=$(for s in s1 s2 s3; do [ $s != "$(leader $ZE)" ] && echo $s && break; done); WP=$(port_of $WK)
stop_pid $T/$WK.pid; start_server ${WK#s} || exit 1
C0=$(ev $WP SharedMergeTreeMergeMutationAssignmentSuccessful)
qp $WP "INSERT INTO d.e $MANY SELECT number + 100 FROM numbers(144)"
check "merged after the restart" "1" "$(wait_merged e 90 8)"
check "the restarted worker claims again" "1" "$(for _ in $(seq 1 60); do [ $(ev $WP SharedMergeTreeMergeMutationAssignmentSuccessful) -gt $C0 ] && break; sleep 0.5; done; [ $(ev $WP SharedMergeTreeMergeMutationAssignmentSuccessful) -gt $C0 ] && echo 1 || echo 0)"
check "no intention left" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path IN (SELECT '$ZE/parts/' || name FROM system.zookeeper WHERE path = '$ZE/parts') AND name LIKE 'intention-%'" 0 60)"

echo "== 15. (review 1) the coordinator does not answer for 3 s (frozen): the workers' requests fail, then all goes on"
CP=$(port_of $(leader $ZE)); CPID=$(cat $T/$(leader $ZE).pid)
qp $WP "INSERT INTO d.e $MANY SELECT number + 1000 FROM numbers(72)"
kill -STOP "$CPID"; sleep 3; kill -CONT "$CPID"
check "merged after the pause" "1" "$(wait_merged e 90 8)"
check "nothing stays assigned" "0" "$(wait_eq $CP "SELECT value FROM system.metrics WHERE metric = 'CoordinatedMergesCoordinatorAssignedMerges'" 0 30)"
check "rows" "1|1|1" "$(for p in 9601 9602 9603; do [ "$(wait_eq $p "SELECT count() FROM d.e" 288 60)" = 288 ] && echo -n 1 || echo -n 0; [ $p = 9603 ] || echo -n "|"; done)"

echo "== 16. (review 1) coordinators change while merges are assigned (late assignments): the result stays right"
q1 "INSERT INTO d.e $MANY SELECT number + 2000 FROM numbers(144)" &
INS=$!
for i in 1 2 3 4; do
    N=$(q1 "SELECT name FROM system.zookeeper WHERE path = '$ZE/merge_coordinator' ORDER BY name LIMIT 1")
    kc "rm '$ZE/merge_coordinator/$N'" >/dev/null
    sleep 1.5
done
wait $INS
check "rows on all replicas" "1|1|1" "$(for p in 9601 9602 9603; do [ "$(wait_eq $p "SELECT count() FROM d.e" 432 60)" = 432 ] && echo -n 1 || echo -n 0; [ $p = 9603 ] || echo -n "|"; done)"
check "no intention left" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path IN (SELECT '$ZE/parts/' || name FROM system.zookeeper WHERE path = '$ZE/parts') AND name LIKE 'intention-%'" 0 60)"
check "no overlapping active parts" "0" "$(q1 "SELECT count() FROM system.parts p1, system.parts p2 WHERE p1.database = 'd' AND p1.table = 'e' AND p1.active AND p2.database = 'd' AND p2.table = 'e' AND p2.active AND p1.partition_id = p2.partition_id AND p1.name < p2.name AND p1.min_block_number <= p2.max_block_number AND p2.min_block_number <= p1.max_block_number")"
echo "info: late assignments dropped by workers: $(cat $T/s1/server.log $T/s2/server.log $T/s3/server.log | grep -c 'the coordinator changed')"

echo "== 12. metrics go back to zero when the tables stop"
for p in 9601 9602 9603; do for t in a s o x m p tr wf e; do qp $p "DETACH TABLE d.$t SYNC" >/dev/null; done; done
check "coordinator and worker metrics" "0|0|0" "$(S=0; for p in 9601 9602 9603; do S=$((S + $(met $p CoordinatedMergesCoordinatorAssignedMerges))); done; echo $S)|$(S=0; for p in 9601 9602 9603; do S=$((S + $(met $p CoordinatedMergesCoordinatorRunningMerges))); done; echo $S)|$(S=0; for p in 9601 9602 9603; do S=$((S + $(met $p CoordinatedMergesWorkerAssignedMerges))); done; echo $S)"
check "election nodes removed" "0" "$(nodes $ZA)"

echo "info: LOGICAL_ERROR in logs: $(cat $T/s1/server.err.log $T/s2/server.err.log $T/s3/server.err.log 2>/dev/null | grep -c LOGICAL_ERROR)"
stop_pid $T/s3.pid
echo "PASS=$PASS FAIL=$FAIL"
