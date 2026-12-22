#!/bin/bash
# Step 13 C: convertTableEngineForCloud / allowPreserveEngine and the three Shared hooks in InterpreterCreateQuery.
# cloud_mode_engine: 0 nothing, 1 -> Replicated*, 2 -> Shared*, 3 same as 2 but keep the original engine on an explicit remote
# disk, 4 same as 3 plus Distributed -> Alias. Only a fresh non-temporary CREATE with cloud_mode = 1 is converted, once.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper

# A graphite_rollup section so the Graphite variant can be created. The remote disk is smt_disk (policy s3_with_keeper),
# the implicit local disk is `default`.
CFG13=$T/cfg13; rm -rf $CFG13; mkdir -p $CFG13; cp $CFG/*.xml $CFG13/
sed -i 's#</clickhouse>#<graphite_rollup><default><function>sum</function></default></graphite_rollup></clickhouse>#' $CFG13/server1.xml $CFG13/server2.xml
CFG=$CFG13
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"

# mq <cloud_mode> <cloud_mode_engine> <sql>: runs the sql on s1 in one session with the cloud settings set.
mq() { timeout 120 "$CH" client --port 9601 --database d --multiquery -q "SET cloud_mode = $1; SET cloud_mode_engine = $2; $3" 2>&1 < /dev/null; }
eng() { q1 "SELECT engine FROM system.tables WHERE database = 'd' AND name = '$1'"; }
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"

echo "== 1. cloud_mode off (server default and explicit 0): nothing is rewritten"
q1 "CREATE TABLE d.off (k UInt64) ENGINE = MergeTree ORDER BY k"
check "default cloud_mode leaves MergeTree" "MergeTree" "$(eng off)"
mq 0 2 "CREATE TABLE d.off0 (k UInt64) ENGINE = MergeTree ORDER BY k"
check "cloud_mode = 0 leaves MergeTree" "MergeTree" "$(eng off0)"

echo "== 2. cloud_mode_engine = 0: nothing is rewritten"
mq 1 0 "CREATE TABLE d.e0 (k UInt64) ENGINE = MergeTree ORDER BY k"
check "engine 0 leaves MergeTree" "MergeTree" "$(eng e0)"

echo "== 3. mode 1: plain MergeTree family -> Replicated*"
mq 1 1 "CREATE TABLE d.m1 (k UInt64) ENGINE = MergeTree ORDER BY k"
check "MergeTree -> ReplicatedMergeTree" "ReplicatedMergeTree" "$(eng m1)"
mq 1 1 "CREATE TABLE d.m1c (k UInt64, sign Int8) ENGINE = CollapsingMergeTree(sign) ORDER BY k"
check "Collapsing -> ReplicatedCollapsing" "ReplicatedCollapsingMergeTree" "$(eng m1c)"
mq 1 1 "CREATE TABLE d.m1r (k UInt64, ver UInt64) ENGINE = ReplacingMergeTree(ver) ORDER BY k"
check "Replacing -> ReplicatedReplacing" "ReplicatedReplacingMergeTree" "$(eng m1r)"
mq 1 1 "CREATE TABLE d.m1a (k UInt64) ENGINE = AggregatingMergeTree ORDER BY k"
check "Aggregating -> ReplicatedAggregating" "ReplicatedAggregatingMergeTree" "$(eng m1a)"
mq 1 1 "CREATE TABLE d.m1s (k UInt64, v UInt64) ENGINE = SummingMergeTree(v) ORDER BY k"
check "Summing -> ReplicatedSumming" "ReplicatedSummingMergeTree" "$(eng m1s)"
mq 1 1 "CREATE TABLE d.m1o (k UInt64, v String) ENGINE = CoalescingMergeTree(v) ORDER BY k"
check "Coalescing -> ReplicatedCoalescing" "ReplicatedCoalescingMergeTree" "$(eng m1o)"
mq 1 1 "CREATE TABLE d.m1g (k UInt64) ENGINE = GraphiteMergeTree('graphite_rollup') ORDER BY k"
check "Graphite -> ReplicatedGraphite" "ReplicatedGraphiteMergeTree" "$(eng m1g)"
mq 1 1 "CREATE TABLE d.m1v (k UInt64, sign Int8, version UInt64) ENGINE = VersionedCollapsingMergeTree(sign, version) ORDER BY k"
check "VersionedCollapsing -> ReplicatedVersionedCollapsing" "ReplicatedVersionedCollapsingMergeTree" "$(eng m1v)"
mq 1 1 "CREATE TABLE d.m1rep (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k"
check "Replicated stays in mode 1" "ReplicatedMergeTree" "$(eng m1rep)"
mq 1 1 "CREATE TABLE d.m1shr (k UInt64) ENGINE = SharedMergeTree ORDER BY k"
check "Shared stays in mode 1" "SharedMergeTree" "$(eng m1shr)"

echo "== 4. mode 2: plain -> Shared, Replicated -> Shared (prefix dedup), Shared stays"
mq 1 2 "CREATE TABLE d.m2 (k UInt64) ENGINE = MergeTree ORDER BY k"
check "MergeTree -> SharedMergeTree" "SharedMergeTree" "$(eng m2)"
mq 1 2 "CREATE TABLE d.m2r (k UInt64, ver UInt64, is_deleted UInt8) ENGINE = ReplacingMergeTree(ver, is_deleted) ORDER BY k"
check "Replacing(ver, is_deleted) -> SharedReplacing (params kept)" "SharedReplacingMergeTree" "$(eng m2r)"
check "Replacing params in engine_full" "1" "$(q1 "SELECT engine_full LIKE '%SharedReplacingMergeTree%ver%is_deleted%' FROM system.tables WHERE database = 'd' AND name = 'm2r'")"
mq 1 2 "CREATE TABLE d.m2c (k UInt64, sign Int8) ENGINE = CollapsingMergeTree(sign) ORDER BY k"
check "Collapsing -> SharedCollapsing" "SharedCollapsingMergeTree" "$(eng m2c)"
mq 1 2 "CREATE TABLE d.m2v (k UInt64, sign Int8, version UInt64) ENGINE = VersionedCollapsingMergeTree(sign, version) ORDER BY k"
check "VersionedCollapsing -> SharedVersionedCollapsing" "SharedVersionedCollapsingMergeTree" "$(eng m2v)"
mq 1 2 "CREATE TABLE d.m2rep (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k"
check "Replicated -> Shared (not SharedReplicated)" "SharedMergeTree" "$(eng m2rep)"
mq 1 2 "CREATE TABLE d.m2shr (k UInt64) ENGINE = SharedMergeTree ORDER BY k"
check "Shared stays in mode 2" "SharedMergeTree" "$(eng m2shr)"

echo "== 5. mode 3: an explicit remote disk/policy keeps the original engine; a local one does not"
mq 1 3 "CREATE TABLE d.pd (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS disk = 'smt_disk'"
check "explicit remote disk preserves MergeTree" "MergeTree" "$(eng pd)"
mq 1 3 "CREATE TABLE d.pp (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 's3_with_keeper'"
check "explicit remote policy preserves MergeTree" "MergeTree" "$(eng pp)"
mq 1 3 "CREATE TABLE d.pl (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS disk = 'default'"
check "explicit local disk does not preserve" "SharedMergeTree" "$(eng pl)"

echo "== 6. mode 4: Distributed -> Alias (columns cleared, (db, table) extracted)"
mq 0 0 "CREATE TABLE d.target UUID '15151515-0000-4000-8000-000000000001' (k UInt64) ENGINE = SharedMergeTree ORDER BY k"
mq 1 4 "CREATE TABLE d.a1 (k UInt64, v String) ENGINE = Distributed('no_such_cluster', 'd', 'target')"
check "Distributed -> Alias" "Alias" "$(eng a1)"
mq 1 4 "CREATE TABLE d.a2 ENGINE = Distributed('no_such_cluster', '', 'target')"
check "empty db uses the current database" "Alias" "$(eng a2)"
mq 1 4 "CREATE TABLE d.a3 ENGINE = Distributed('no_such_cluster', currentDatabase(), 'target')"
check "currentDatabase() resolves" "Alias" "$(eng a3)"
mq 0 0 "INSERT INTO d.a1 SELECT number FROM numbers(3)"
check "a1 reads through to the target" "3" "$(q1 "SELECT count() FROM d.target")"
mq 0 0 "INSERT INTO d.a2 SELECT number FROM numbers(2)"
check "a2 forwards to the current-database target" "5" "$(q1 "SELECT count() FROM d.target")"
mq 0 0 "INSERT INTO d.a3 SELECT number FROM numbers(1)"
check "a3 forwards to the currentDatabase() target" "6" "$(q1 "SELECT count() FROM d.target")"
check "a1 dropped its own Distributed columns (v String)" "1" "$(q1 "SELECT create_table_query NOT LIKE '%String%' FROM system.tables WHERE database = 'd' AND name = 'a1'")"
mq 1 4 "CREATE TABLE d.pd4 (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS disk = 'smt_disk'"
check "mode 4 keeps the mode-3 remote-disk exception" "MergeTree" "$(eng pd4)"

echo "== 7. ATTACH is not rewritten"
mq 0 0 "CREATE TABLE d.att (k UInt64) ENGINE = MergeTree ORDER BY k"
q1 "DETACH TABLE d.att"
mq 1 2 "ATTACH TABLE d.att"
check "short ATTACH keeps the stored engine" "MergeTree" "$(eng att)"

echo "== 8. a temporary table is not rewritten"
OUT=$(mq 1 2 "CREATE TEMPORARY TABLE tmp1 (k UInt64) ENGINE = MergeTree ORDER BY k; SELECT engine FROM system.tables WHERE name = 'tmp1'")
check "temporary table keeps MergeTree" "MergeTree" "$(echo "$OUT" | tail -1)"

echo "== 9. AS SELECT / OR REPLACE are converted exactly once"
mq 1 2 "CREATE TABLE d.ctas ENGINE = MergeTree ORDER BY k AS SELECT number AS k FROM numbers(5)"
check "AS SELECT converts once" "SharedMergeTree" "$(eng ctas)"
check "AS SELECT data populated" "5" "$(q1 "SELECT count() FROM d.ctas")"
mq 1 2 "CREATE TABLE d.repl (k UInt64) ENGINE = MergeTree ORDER BY k"
mq 1 2 "CREATE OR REPLACE TABLE d.repl (k UInt64) ENGINE = MergeTree ORDER BY k"
check "OR REPLACE converts once" "SharedMergeTree" "$(eng repl)"

echo "== 10. a materialized view inner table is converted too"
mq 0 0 "CREATE TABLE d.mvsrc UUID '15151515-0000-4000-8000-000000000002' (k UInt64) ENGINE = SharedMergeTree ORDER BY k"
mq 1 2 "CREATE MATERIALIZED VIEW d.mv ENGINE = MergeTree ORDER BY k AS SELECT k FROM d.mvsrc"
check "MV engine" "MaterializedView" "$(q1 "SELECT engine FROM system.tables WHERE database = 'd' AND name = 'mv'")"
check "MV inner engine converted" "SharedMergeTree" "$(q1 "SELECT engine FROM system.tables WHERE database = 'd' AND name LIKE '.inner_id.%'")"

echo "== 11. mode 3/4: an explicit remote disk keeps a Replicated engine too (decided before Replicated -> Shared)"
# The only configured remote disk is the Keeper disk, on which ReplicatedMergeTree refuses to run: its refusal proves the engine
# was kept. An inline plain S3 disk shows the kept engine working end to end.
OUT=$(mq 1 3 "CREATE TABLE d.rp3k (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k SETTINGS disk = 'smt_disk'")
check "mode 3: Replicated on the named remote disk is kept (RMT itself refuses the Keeper disk)" "1" "$(echo "$OUT" | grep -q "ReplicatedMergeTree doesn't work with 's3_with_keeper'" && echo 1 || echo "$OUT")"
OUT=$(mq 1 4 "CREATE TABLE d.rp4 (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k SETTINGS storage_policy = 's3_with_keeper'")
check "mode 4: Replicated on the remote policy is kept" "1" "$(echo "$OUT" | grep -q "ReplicatedMergeTree doesn't work with 's3_with_keeper'" && echo 1 || echo "$OUT")"
mq 1 3 "CREATE TABLE d.rp3 (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k SETTINGS disk = disk(type = 's3', endpoint = '${SMT_S3_ENDPOINT}ils3/', access_key_id = '$SMT_S3_AK', secret_access_key = '$SMT_S3_SK')"
check "mode 3: Replicated on an inline S3 disk stays" "ReplicatedMergeTree" "$(eng rp3)"
check "mode 3: its disk setting is kept" "1" "$(q1 "SELECT position(engine_full, 'disk(') > 0 FROM system.tables WHERE database = 'd' AND name = 'rp3'")"
mq 0 0 "INSERT INTO d.rp3 SELECT number FROM numbers(7)"
check "mode 3: the kept table works" "7" "$(q1 "SELECT count() FROM d.rp3")"
mq 1 2 "CREATE TABLE d.rp2 (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k SETTINGS disk = 'smt_disk'"
check "mode 2: no exception, Replicated -> Shared" "SharedMergeTree" "$(eng rp2)"
mq 1 3 "CREATE TABLE d.rl3 (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k SETTINGS disk = 'default'"
check "mode 3: Replicated on a local disk -> Shared" "SharedMergeTree" "$(eng rl3)"
check "mode 3: the local disk setting is dropped" "0" "$(q1 "SELECT engine_full LIKE '%disk%' FROM system.tables WHERE database = 'd' AND name = 'rl3'")"

echo "== 12. inline disk(...): a known local type converts, an unknown type is refused (not guessed)"
LD=$T/inline_local_disk/; mkdir -p $LD
mq 1 3 "CREATE TABLE d.il (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS disk = disk(type = 'local', path = '$LD')"
check "inline local disk does not preserve" "SharedMergeTree" "$(eng il)"
OUT=$(mq 1 3 "CREATE TABLE d.iu (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS disk = disk(type = 'no_such_type', path = '$LD')")
check "inline disk of an unknown type is refused" "1" "$(echo "$OUT" | grep -q 'Cannot tell whether the inline disk' && echo 1 || echo "$OUT")"
check "nothing created for the refused one" "0" "$(q1 "SELECT count() FROM system.tables WHERE database = 'd' AND name = 'iu'")"
OUT=$(mq 1 3 "CREATE TABLE d.iw (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS disk = disk(type = 'cache', path = '$LD', max_size = '1Mi')")
check "a cache disk without a wrapped disk is refused" "1" "$(echo "$OUT" | grep -q 'Cannot tell whether the inline disk' && echo 1 || echo "$OUT")"

echo "== 13. a Replicated database: the converted CREATE carries no user UUID (database_replicated_allow_explicit_uuid = 0)"
q1 "CREATE DATABASE dr ENGINE = Replicated('/$SMT_RUN/dr', 's1', 'r1')"
OUT=$(timeout 120 "$CH" client --port 9601 --database dr --multiquery -q "SET cloud_mode = 1; SET cloud_mode_engine = 2; SET database_replicated_allow_explicit_uuid = 0; CREATE TABLE dr.t (k UInt64) ENGINE = MergeTree ORDER BY k" 2>&1 < /dev/null)
check "CREATE in a Replicated database succeeds" "1" "$(echo "$OUT" | grep -q Exception && echo "$OUT" || echo 1)"
check "converted to Shared in the Replicated database" "SharedMergeTree" "$(q1 "SELECT engine FROM system.tables WHERE database = 'dr' AND name = 't'")"
q1 "INSERT INTO dr.t SELECT number FROM numbers(10)"
check "and writable" "10" "$(q1 "SELECT count() FROM dr.t")"

echo "== 14. an Ordinary database: the converted CREATE behaves as the same engine written by hand (no 'UUID specified' error)"
q1 "CREATE DATABASE dord ENGINE = Ordinary SETTINGS allow_deprecated_database_ordinary = 1" 2>/dev/null || timeout 60 "$CH" client --port 9601 --multiquery -q "SET allow_deprecated_database_ordinary = 1; CREATE DATABASE dord ENGINE = Ordinary" < /dev/null
code_of_out() { echo "$1" | grep -o '(\([A-Z_]*\))' | head -1; }
HAND=$(timeout 60 "$CH" client --port 9601 --multiquery -q "SET cloud_mode = 0; CREATE TABLE dord.h (k UInt64) ENGINE = ReplicatedMergeTree ORDER BY k" 2>&1 < /dev/null)
CONV=$(timeout 60 "$CH" client --port 9601 --multiquery -q "SET cloud_mode = 1; SET cloud_mode_engine = 1; CREATE TABLE dord.c (k UInt64) ENGINE = MergeTree ORDER BY k" 2>&1 < /dev/null)
check "converted CREATE: no 'Table UUID specified' error" "0" "$(echo "$CONV" | grep -c 'UUID specified')"
check "converted CREATE ends as the hand-written one" "$(code_of_out "$HAND")" "$(code_of_out "$CONV")"
check "Ordinary: a plain MergeTree stays creatable with mode 0" "" "$(timeout 60 "$CH" client --port 9601 --multiquery -q "SET cloud_mode = 1; SET cloud_mode_engine = 0; CREATE TABLE dord.p (k UInt64) ENGINE = MergeTree ORDER BY k" 2>&1 < /dev/null)"

echo "== 15. a materialized view inner table in a Replicated database / mode 3 keeps the rules"
q1 "CREATE TABLE dr.mvsrc (k UInt64) ENGINE = SharedMergeTree ORDER BY k" >/dev/null 2>&1
OUT=$(timeout 120 "$CH" client --port 9601 --database dr --multiquery -q "SET cloud_mode = 1; SET cloud_mode_engine = 2; CREATE MATERIALIZED VIEW dr.mv ENGINE = MergeTree ORDER BY k AS SELECT k FROM dr.mvsrc" 2>&1 < /dev/null)
check "MV with an inner engine in a Replicated database" "1" "$(echo "$OUT" | grep -q Exception && echo "$OUT" || echo 1)"
check "its inner engine converted" "SharedMergeTree" "$(q1 "SELECT engine FROM system.tables WHERE database = 'dr' AND name LIKE '.inner_id.%'")"
mq 1 3 "CREATE MATERIALIZED VIEW d.mv3 ENGINE = MergeTree ORDER BY k SETTINGS disk = 'smt_disk' AS SELECT k FROM d.mvsrc"
check "mode 3: MV inner engine on a remote disk keeps MergeTree" "MergeTree" "$(q1 "SELECT engine FROM system.tables WHERE database = 'd' AND name = '.inner_id.' || toString((SELECT uuid FROM system.tables WHERE database = 'd' AND name = 'mv3'))")"

echo "== 16. mode 2 maps the remaining variants (with their parameters) and a Replicated variant"
mq 1 2 "CREATE TABLE d.m2a (k UInt64) ENGINE = AggregatingMergeTree ORDER BY k"
check "Aggregating -> SharedAggregating" "SharedAggregatingMergeTree" "$(eng m2a)"
mq 1 2 "CREATE TABLE d.m2s (k UInt64, v UInt64) ENGINE = SummingMergeTree(v) ORDER BY k"
check "Summing(v) -> SharedSumming(v)" "1" "$(q1 "SELECT engine = 'SharedSummingMergeTree' AND engine_full LIKE '%SharedSummingMergeTree(%v)%' FROM system.tables WHERE database = 'd' AND name = 'm2s'")"
mq 1 2 "CREATE TABLE d.m2o (k UInt64, v String) ENGINE = CoalescingMergeTree(v) ORDER BY k"
check "Coalescing(v) -> SharedCoalescing(v)" "1" "$(q1 "SELECT engine = 'SharedCoalescingMergeTree' AND engine_full LIKE '%SharedCoalescingMergeTree(%v)%' FROM system.tables WHERE database = 'd' AND name = 'm2o'")"
mq 1 2 "CREATE TABLE d.m2g (Path String, Value Float64, Time UInt32, Timestamp UInt32) ENGINE = GraphiteMergeTree('graphite_rollup') ORDER BY (Path, Time)"
check "Graphite(section) -> SharedGraphite(section)" "1" "$(q1 "SELECT engine = 'SharedGraphiteMergeTree' AND position(engine_full, 'graphite_rollup') > 0 FROM system.tables WHERE database = 'd' AND name = 'm2g'")"
mq 1 2 "CREATE TABLE d.m2rc (k UInt64, sign Int8) ENGINE = ReplicatedCollapsingMergeTree(sign) ORDER BY k"
check "ReplicatedCollapsing(sign) -> SharedCollapsing(sign)" "1" "$(q1 "SELECT engine = 'SharedCollapsingMergeTree' AND engine_full LIKE '%SharedCollapsingMergeTree(%sign)%' FROM system.tables WHERE database = 'd' AND name = 'm2rc'")"

echo "PASS=$PASS FAIL=$FAIL"
stop_all
