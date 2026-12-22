#!/bin/bash
# Step 13 E: parallel replicas finish + make_distributed_plan missing-part load. Two replicas on 9601/9602 with one
# Keeper; a single-shard two-replica cluster `pr` (TCP ports for parallel replicas, stateless_worker_port for the
# distributed-plan fragments), a stateless_worker_client for the initiator and a stateless_worker_server on each node.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper

CFG13=$T/cfg13; rm -rf $CFG13; mkdir -p $CFG13; cp $CFG/*.xml $CFG13/
for i in 1 2; do
    cat >> $CFG13/server$i.xml <<'EOF'
<remote_servers><pr><shard><replica><host>127.0.0.1</host><port>9601</port><stateless_worker_port>9611</stateless_worker_port></replica><replica><host>127.0.0.1</host><port>9602</port><stateless_worker_port>9612</stateless_worker_port></replica></shard></pr></remote_servers>
<stateless_worker_client><enabled>1</enabled><cluster>pr</cluster></stateless_worker_client>
<stateless_worker_server><enabled>1</enabled></stateless_worker_server>
<distributed_query><temporary_files_storage><type>s3</type><endpoint from_env="SMT_S3_ENDPOINT"/><access_key_id from_env="SMT_S3_AK"/><secret_access_key from_env="SMT_S3_SK"/><endpoint_subpath>dp_tmp/</endpoint_subpath></temporary_files_storage></distributed_query>
EOF
    sed -i 's#</clickhouse>##' $CFG13/server$i.xml
    echo '</clickhouse>' >> $CFG13/server$i.xml
done
CFG=$CFG13
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"

S="SETTINGS async_insert = 0"
NOBG="max_bytes_to_merge_at_max_space_in_pool = 1, merge_selecting_sleep_ms = 300"
PR="enable_parallel_replicas = 2, cluster_for_parallel_replicas = 'pr', max_parallel_replicas = 2"
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"

n=0
mk() { n=$((n+1)); local u; u=$(printf "15151515-0000-4000-8000-%012d" $n); q1 "CREATE TABLE d.$1 UUID '$u' (k UInt64, v UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS $2"; q2 "CREATE TABLE d.$1 UUID '$u' (k UInt64, v UInt64) ENGINE = SharedMergeTree ORDER BY k SETTINGS $2"; Z="/clickhouse/tables/$u/default"; }
waitrows() { wait_eq 9602 "SELECT count() FROM d.$1" "$2" 60; }

echo "== 1. parallel replicas (new analyzer): sum over both replicas equals local"
mk big "$NOBG"
q1 "INSERT INTO d.big $S SELECT number, number % 7 FROM numbers(100000)"
waitrows big 100000 >/dev/null
LOCAL=$(q1 "SELECT sum(v), count() FROM d.big")
check "local sum" "$(printf '299995\t100000')" "$LOCAL"
check "parallel sum (new analyzer)" "$LOCAL" "$(q1 "SELECT sum(v), count() FROM d.big SETTINGS $PR" 2>&1)"

echo "== 2. parallel replicas (old analyzer) goes through read()"
check "parallel sum (old analyzer)" "$LOCAL" "$(q1 "SELECT sum(v), count() FROM d.big SETTINGS $PR, allow_experimental_analyzer = 0" 2>&1)"

echo "== 3. select_sequential_consistency reads locally after sync (early return)"
q1 "INSERT INTO d.big $S SELECT number, number % 7 FROM numbers(50000, 1)"
check "sequential read sees the new row" "100001" "$(q1 "SELECT count() FROM d.big SETTINGS select_sequential_consistency = 1" 2>&1)"

echo "== 4. custom key sampling equals local (GROUP BY)"
mk ck "$NOBG"
q1 "INSERT INTO d.ck $S SELECT number, number % 5 FROM numbers(60000)"
waitrows ck 60000 >/dev/null
CKL=$(q1 "SELECT k % 2, sum(v), count() FROM d.ck GROUP BY k % 2 ORDER BY k % 2")
CK=$(q1 "SELECT k % 2, sum(v), count() FROM d.ck GROUP BY k % 2 ORDER BY k % 2 SETTINGS enable_parallel_replicas = 2, cluster_for_parallel_replicas = 'pr', max_parallel_replicas = 2, parallel_replicas_mode = 'custom_key_sampling', parallel_replicas_custom_key = 'k'" 2>&1)
check "custom key sampling equals local" "$CKL" "$CK"

echo "== 5. lagging replica: s2 stops its view update, s1 inserts, s2 as initiator misses the new part"
mk lag "$NOBG"
q1 "INSERT INTO d.lag $S SELECT number, number % 3 FROM numbers(1000)"
waitrows lag 1000 >/dev/null
q2 "SYSTEM STOP VIRTUAL PARTS UPDATE d.lag"
q1 "INSERT INTO d.lag $S SELECT number, number % 3 FROM numbers(1000, 1000)"
check "s1 sees the new part" "2000" "$(wait_eq 9601 "SELECT count() FROM d.lag" 2000)"
check "s2 still has only the old part" "1000" "$(q2 "SELECT count() FROM d.lag")"
check "s2 as initiator misses the new part (parallel)" "1000" "$(q2 "SELECT count() FROM d.lag SETTINGS $PR" 2>&1)"
q2 "SYSTEM START VIRTUAL PARTS UPDATE d.lag"
check "s2 catches up after START" "2000" "$(waitrows lag 2000)"

echo "== 6. make_distributed_plan missing-part load"
mk dp "$NOBG"
q1 "INSERT INTO d.dp $S SELECT number, number % 11 FROM numbers(80000)"
waitrows dp 80000 >/dev/null
q2 "SYSTEM STOP VIRTUAL PARTS UPDATE d.dp"
q1 "INSERT INTO d.dp $S SELECT number, number % 11 FROM numbers(80000, 40000)"
check "s1 sees the new part" "120000" "$(wait_eq 9601 "SELECT count() FROM d.dp" 120000)"
check "s2 misses the new part" "80000" "$(q2 "SELECT count() FROM d.dp")"
DPLAN="make_distributed_plan = 1, cluster_for_parallel_replicas = 'pr', distributed_plan_force_exchange_kind = 'Persisted', distributed_plan_default_reader_bucket_count = 8"
DP=$(q1 "SELECT sum(v), count() FROM d.dp SETTINGS $DPLAN" 2>&1)
check "make_distributed_plan returns the full sum" "$(printf '599995\t120000')" "$DP"
check "the missing part is now loaded on s2" "120000" "$(waitrows dp 120000)"
# The on-demand load keeps no extra reference: its part has the same refcount as a part loaded by the catch-up.
check "no extra reference to the on-demand loaded part" "1" "$(q2 "SELECT uniqExact(refcount) = 1 FROM system.parts WHERE database = 'd' AND table = 'dp' AND active")"
q2 "SYSTEM START VIRTUAL PARTS UPDATE d.dp"

echo "== 7. SYSTEM STOP FETCHES: s2 stops loading new parts, removals still apply; START loads them"
q1 "CREATE TABLE d.sf UUID '15151515-0000-4000-8000-0000000000f1' (k UInt64, v UInt64) ENGINE = SharedMergeTree PARTITION BY k >= 1000 ORDER BY k SETTINGS $NOBG"
q2 "CREATE TABLE d.sf UUID '15151515-0000-4000-8000-0000000000f1' (k UInt64, v UInt64) ENGINE = SharedMergeTree PARTITION BY k >= 1000 ORDER BY k SETTINGS $NOBG"
q1 "INSERT INTO d.sf $S SELECT number, 1 FROM numbers(1000)"
waitrows sf 1000 >/dev/null
q2 "SYSTEM STOP FETCHES d.sf"
q1 "INSERT INTO d.sf $S SELECT number, 1 FROM numbers(1000, 500)"
check "s1 sees the new part" "1500" "$(wait_eq 9601 "SELECT count() FROM d.sf" 1500)"
sleep 5
check "s2 does not load the new part while fetches are stopped" "1000" "$(q2 "SELECT count() FROM d.sf")"
q1 "ALTER TABLE d.sf DROP PARTITION 0"
check "s2 still applies the removal of the old partition" "0" "$(waitrows sf 0)"
q2 "SYSTEM START FETCHES d.sf"
check "s2 loads the new part after START FETCHES" "500" "$(waitrows sf 500)"

echo "PASS=$PASS FAIL=$FAIL"
stop_all
