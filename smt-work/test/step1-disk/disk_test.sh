#!/bin/bash
# Step-1 tests of MetadataStorageFromKeeper with plain MergeTree on a s3_with_keeper disk.
set -u
. "$(dirname "$0")/common.sh"
stop_all
rm -rf $T/keeper $T/s1 $T/s2
setup_env
echo "== S3 prefix and Keeper root: $ROOT"
start_keeper
start_server 1 || exit 1
start_server 2 || exit 1

P="SETTINGS storage_policy = 's3_with_keeper'"
children() { q1 "SELECT count() FROM system.zookeeper WHERE path = '$1'"; }
part_path() { q1 "SELECT trimRight(path, '/') FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND name = '$2'"; }
s3_objects() { q1 "SELECT count() FROM s3(smt_s3, filename = '**', format = 'One')"; }
dead_batches() { children "$ROOT/_blob_manager/dead"; }
wait_dead_empty() { for _ in $(seq 1 60); do [ "$(dead_batches)" = 0 ] && return 0; sleep 1; done; return 1; }

echo "== tree and blob manager"
check "root exists" 1 "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/' AND name = '$SMT_RUN'")"
check "_blob_manager children" "dead,links,refcount" "$(q1 "SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.zookeeper WHERE path = '$ROOT/_blob_manager'")"

echo "== create, insert"
q1 "CREATE TABLE m (k UInt64, s String) ENGINE = MergeTree ORDER BY k $P"
for i in 1 2 3; do q1 "INSERT INTO m SELECT number + $i * 1000, toString(number) FROM numbers(1000)"; done
check "rows after 3 inserts" 3000 "$(q1 "SELECT count() FROM m")"
check "3 compact parts" "3 Compact" "$(q1 "SELECT concat(toString(count()), ' ', any(part_type)) FROM system.parts WHERE table = 'm' AND active")"
PP=$(part_path m all_1_1_0)
echo "   part path: $PP"
check "part dir is a Keeper node" 1 "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$(dirname $PP)' AND name = 'all_1_1_0' AND value = ''")"
NC=$(children $PP); echo "   compact part all_1_1_0: $NC file nodes ($(q1 "SELECT arrayStringConcat(arraySort(groupArray(name)), ' ') FROM system.zookeeper WHERE path = '$PP'"))"
check "no tmp_insert left in Keeper" 0 "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$(dirname $PP)' AND name LIKE 'tmp%'")"

q1 "CREATE TABLE w (k UInt64, a String, b Array(UInt32), c Nullable(Float64)) ENGINE = MergeTree ORDER BY k $P, min_bytes_for_wide_part = 0"
q1 "INSERT INTO w SELECT number, toString(number), [number], number FROM numbers(1000)"
WP=$(part_path w all_1_1_0)
check "wide part type" Wide "$(q1 "SELECT part_type FROM system.parts WHERE table = 'w' AND active")"
NW=$(children $WP); echo "   wide part all_1_1_0 (4 columns): $NW file nodes"
echo "   bytes of part file records: compact $(q1 "SELECT sum(length(value)) FROM system.zookeeper WHERE path = '$PP'"), wide $(q1 "SELECT sum(length(value)) FROM system.zookeeper WHERE path = '$WP'")"

echo "== merge"
q1 "OPTIMIZE TABLE m FINAL"
check "one part after merge" "all_1_3_1" "$(q1 "SELECT name FROM system.parts WHERE table = 'm' AND active")"
check "rows after merge" 3000 "$(q1 "SELECT count() FROM m")"
check "checksum after merge" "$(q1 "SELECT sum(number + i*1000) FROM numbers(1000) ARRAY JOIN [1,2,3] AS i")" "$(q1 "SELECT sum(k) FROM m")"

echo "== rename: DETACH/ATTACH PARTITION move committed directories"
q1 "ALTER TABLE m DETACH PARTITION tuple()"
check "rows after detach" 0 "$(q1 "SELECT count() FROM m")"
check "detached dir in Keeper" 1 "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$(dirname $PP)/detached' AND name = 'all_1_3_1'")"
q1 "ALTER TABLE m ATTACH PARTITION tuple()"
check "rows after attach" 3000 "$(q1 "SELECT count() FROM m")"

echo "== hard links: ATTACH PARTITION FROM, FREEZE"
q1 "CREATE TABLE m3 AS m"
q1 "ALTER TABLE m3 ATTACH PARTITION tuple() FROM m"
check "rows in m3" 3000 "$(q1 "SELECT count() FROM m3")"
L=$(children $ROOT/_blob_manager/links); echo "   link records: $L"
check "link records created" 1 "$([ "$L" -gt 0 ] && echo 1 || echo 0)"
q1 "ALTER TABLE m FREEZE WITH NAME 'f1'"
check "freeze ok" 1 "$(q1 "SELECT count() > 0 FROM system.zookeeper WHERE path = '$ROOT/shadow/f1'")"
q1 "ALTER TABLE m UNFREEZE WITH NAME 'f1'"
O_BEFORE=$(s3_objects)
q1 "DROP TABLE m SYNC"
check "m3 readable after source dropped" "$(q1 "SELECT sum(number + i*1000) FROM numbers(1000) ARRAY JOIN [1,2,3] AS i")" "$(q1 "SELECT sum(k) FROM m3")"
check "mutation on linked files" 0 "$(q1 "ALTER TABLE m3 UPDATE s = 'x' WHERE k % 2 = 0 SETTINGS mutations_sync = 2" | wc -l)"
check "mutation result" 1500 "$(q1 "SELECT countIf(s = 'x') FROM m3")"

echo "== restart keeps data"
stop_pid $T/s1.pid; start_server 1 || exit 1
check "m3 after restart" 3000 "$(q1 "SELECT count() FROM m3")"
check "w after restart" 1000 "$(q1 "SELECT count() FROM w")"

echo "== second server sees the same tree"
U=$(q1 "SELECT uuid FROM system.tables WHERE name = 'w'")
check "s2 sees part dir" "$NW" "$(q2 "SELECT count() FROM system.zookeeper WHERE path = '$WP'")"
q2 "ATTACH TABLE w2 UUID '$U' (k UInt64, a String, b Array(UInt32), c Nullable(Float64)) ENGINE = MergeTree ORDER BY k $P, min_bytes_for_wide_part = 0"
check "s2 reads same data" "$(q1 "SELECT sum(k), sum(length(a)) FROM w")" "$(q2 "SELECT sum(k), sum(length(a)) FROM w2")"
q2 "DETACH TABLE w2 PERMANENTLY"

echo "== Keeper frozen during inserts: commits with unknown outcome"
q1 "CREATE TABLE f (k UInt64) ENGINE = MergeTree ORDER BY k $P"
OK=$T/inserts.ok; : > $OK
for i in $(seq 1 40); do ( for j in 1 2 3 4 5; do n=$((i*10+j)); q1 "INSERT INTO f VALUES ($n)" 60 >/dev/null && [ -z "$(q1 "SELECT 1 WHERE 0" 5)" ] && echo $n >> $OK; done ) & done
sleep 1; KP=$(cat $T/keeper.pid); kill -STOP $KP; echo "   keeper $KP stopped for 15 s"; sleep 15; kill -CONT $KP
wait
for _ in $(seq 1 60); do alive 9501 && break; sleep 1; done
echo "   inserts reported OK: $(wc -l < $OK) of 200; rows: $(q1 "SELECT count() FROM f")"
check "every OK insert is in the table" 0 "$(q1 "SELECT count() FROM (SELECT arrayJoin([$(paste -sd, $OK)]) AS v) WHERE v NOT IN (SELECT k FROM f)")"
grep -c "outcome of transaction" $T/s1/server.log | sed 's/^/   unknown outcomes logged: /'
grep "Transaction .* was" $T/s1/server.log | sed 's/.*Transaction/   Transaction/' | sort | uniq -c | head -5
check "referenced objects all exist in S3" 0 "$(q1 "SELECT count() FROM system.remote_data_paths WHERE disk_name = 'smt_disk' AND remote_path NOT IN (SELECT substring(_path, position(_path, '$SMT_RUN')) FROM s3(smt_s3, filename = '**', format = 'One'))")"
check "no proof records left" 0 "$(for _ in $(seq 1 100); do c=$(children $ROOT/_transactions/$(q1 "SELECT serverUUID()")/smt_disk); [ "$c" = 0 ] && break; sleep 1; done; echo $c)"
q1 "DROP TABLE f SYNC"

echo "== DROP removes nodes, BlobKiller removes objects"
q1 "SYSTEM STOP MERGES"
O1=$(s3_objects)
q1 "DROP TABLE w SYNC"
check "w dir gone from Keeper" 0 "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$(dirname $(dirname $WP))' AND name = '$(basename $(dirname $WP))'")"
wait_dead_empty; check "dead queue drained" 0 "$(dead_batches)"
O2=$(s3_objects); echo "   S3 objects before/after DROP w: $O1 -> $O2"
check "objects removed" 1 "$([ "$O2" -lt "$O1" ] && echo 1 || echo 0)"
q1 "DROP TABLE m3 SYNC"
wait_dead_empty
check "links all released" 0 "$(children $ROOT/_blob_manager/links)"
check "no objects left in S3" 0 "$(s3_objects)"

echo "== concurrent FREEZE WITH NAME: the disk CAS conflict (setReadOnly / createHardLink) is digested by the replay retry"
q1 "CREATE TABLE mf (k UInt64, s String) ENGINE = MergeTree ORDER BY k $P, min_bytes_for_wide_part = 0"
q1 "INSERT INTO mf SELECT number, toString(number) FROM numbers(500)"
FA_OUT=$T/freeze_fa.out; FB_OUT=$T/freeze_fb.out; : > $FA_OUT; : > $FB_OUT
( q1 "ALTER TABLE mf FREEZE WITH NAME 'fa'" 90 > $FA_OUT 2>&1 ) &
( q1 "ALTER TABLE mf FREEZE WITH NAME 'fb'" 90 > $FB_OUT 2>&1 ) &
wait
check "both snapshots exist" "1|1" "$(q1 "SELECT count() > 0 FROM system.zookeeper WHERE path = '$ROOT/shadow/fa'")|$(q1 "SELECT count() > 0 FROM system.zookeeper WHERE path = '$ROOT/shadow/fb'")"
check "both freeze commands succeeded" 0 "$(cat $FA_OUT $FB_OUT | grep -c 'Exception')"
q1 "ALTER TABLE mf UNFREEZE WITH NAME 'fa'"; q1 "ALTER TABLE mf UNFREEZE WITH NAME 'fb'"
q1 "DROP TABLE mf SYNC"
wait_dead_empty

echo "== $PASS passed, $FAIL failed"
[ "${KEEP:-0}" = 1 ] || stop_all
