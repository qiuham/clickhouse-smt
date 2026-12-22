#!/bin/bash
# Step 13 F: backup/restore attachment. Two replicas on 9601/9602; BACKUP/RESTORE against S3.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper
# A two-replica cluster for ON CLUSTER restore (and the distributed DDL path it needs).
CFG13=$T/cfg13; rm -rf $CFG13; mkdir -p $CFG13; cp $CFG/*.xml $CFG13/
for i in 1 2; do
    cat >> $CFG13/server$i.xml <<'EOF'
<remote_servers><pr><shard><replica><host>127.0.0.1</host><port>9601</port></replica><replica><host>127.0.0.1</host><port>9602</port></replica></shard></pr></remote_servers>
<distributed_ddl><path>/clickhouse/task_queue/ddl</path></distributed_ddl>
EOF
    sed -i 's#</clickhouse>##' $CFG13/server$i.xml
    echo '</clickhouse>' >> $CFG13/server$i.xml
done
CFG=$CFG13
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"

S="SETTINGS async_insert = 0"
NOBG="max_bytes_to_merge_at_max_space_in_pool = 1, merge_selecting_sleep_ms = 300"
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"
BKU="${SMT_S3_ENDPOINT}bk"; BK="S3('$BKU', '$SMT_S3_AK', '$SMT_S3_SK')"
BKU2="${SMT_S3_ENDPOINT}bk2"; BK2="S3('$BKU2', '$SMT_S3_AK', '$SMT_S3_SK')"
BKU3="${SMT_S3_ENDPOINT}bk3"; BK3="S3('$BKU3', '$SMT_S3_AK', '$SMT_S3_SK')"

n=0
mk() { n=$((n+1)); local u; u=$(printf "16161616-0000-4000-8000-%012d" $n); q1 "CREATE TABLE d.$1 UUID '$u' (k UInt64, v String) ENGINE = SharedMergeTree ORDER BY k SETTINGS $2"; q2 "CREATE TABLE d.$1 UUID '$u' (k UInt64, v String) ENGINE = SharedMergeTree ORDER BY k SETTINGS $2"; Z="/clickhouse/tables/$u/default"; }
hash1() { q1 "SELECT count(), sum(cityHash64(k, v)) FROM d.$1" 2>&1; }
waitrows() { wait_eq 9602 "SELECT count() FROM d.$1" "$2" 60; }
# A BACKUP/RESTORE command succeeded when its output carries no exception.
okout() { local o; o=$(q1 "$1" 2>&1); if echo "$o" | grep -q Exception; then echo "$o"; else echo OK; fi; }

echo "== 1. BACKUP on one replica, RESTORE AS a new table, data equal"
mk src "$NOBG"
q1 "INSERT INTO d.src $S SELECT number, toString(number % 13) FROM numbers(50000)"
waitrows src 50000 >/dev/null
H=$(hash1 src)
check "backup" "OK" "$(okout "BACKUP TABLE d.src TO $BK")"
check "restore as new table" "OK" "$(okout "RESTORE TABLE d.src AS d.src2 FROM $BK")"
check "restored rows" "$H" "$(hash1 src2)"
check "original intact" "$H" "$(hash1 src)"

echo "== 2. restore into an existing (empty) table created on both replicas"
mk dst "$NOBG"
check "restore into existing empty table" "OK" "$(okout "RESTORE TABLE d.src AS d.dst FROM $BK")"
check "restored rows" "50000" "$(q1 "SELECT count() FROM d.dst")"
check "s2 sees the restored data (shared tree)" "50000" "$(waitrows dst 50000)"

echo "== 3. allow_non_empty_tables = 1 appends the restored parts"
mk ane "$NOBG"
q1 "INSERT INTO d.ane $S SELECT number, 'old' FROM numbers(1000)"
check "restore with allow_non_empty_tables" "OK" "$(okout "RESTORE TABLE d.src AS d.ane FROM $BK SETTINGS allow_non_empty_tables = 1")"
check "rows after non-empty restore" "51000" "$(wait_eq 9601 "SELECT count() FROM d.ane" 51000)"
check "old rows still there" "1000" "$(q1 "SELECT count() FROM d.ane WHERE v = 'old'")"

echo "== 4. RESTORE ON CLUSTER into the same new table (the restore lock lets one replica restore)"
mk con "$NOBG"
check "on cluster restore" "OK" "$(okout "RESTORE TABLE d.src AS d.con ON CLUSTER pr FROM $BK")"
check "rows after on cluster restore" "50000" "$(q1 "SELECT count() FROM d.con")"
check "s2 rows" "50000" "$(waitrows con 50000)"

echo "== 5. ReplicatedMergeTree backup restores as SharedMergeTree"
q1 "CREATE TABLE d.r UUID '18181818-0000-4000-8000-000000000001' (k UInt64, v String) ENGINE = ReplicatedMergeTree ORDER BY k"
q1 "INSERT INTO d.r $S SELECT number, toString(number % 7) FROM numbers(3000)"
RH=$(q1 "SELECT count(), sum(cityHash64(k, v)) FROM d.r")
check "replicated backup" "OK" "$(okout "BACKUP TABLE d.r TO $BK2")"
check "restore replicated as shared" "OK" "$(okout "RESTORE TABLE d.r AS d.rs FROM $BK2 SETTINGS restore_replicated_merge_tree_to_shared_merge_tree = 1")"
check "restored engine is SharedMergeTree" "SharedMergeTree" "$(q1 "SELECT engine FROM system.tables WHERE database = 'd' AND name = 'rs'")"
check "restored rows" "$RH" "$(hash1 rs)"

echo "== 6. blobs.list parts restore (no inline files: the blobs.list references separate objects)"
mk bl "$NOBG, shared_merge_tree_use_blobs_list_for_parts = 1, shared_merge_tree_blobs_list_inline_file_max_bytes = 0"
q1 "INSERT INTO d.bl $S SELECT number, toString(number % 17) FROM numbers(20000)"
waitrows bl 20000 >/dev/null
BH=$(hash1 bl)
check "blobs.list backup" "OK" "$(okout "BACKUP TABLE d.bl TO $BK3")"
check "blobs.list restore" "OK" "$(okout "RESTORE TABLE d.bl AS d.bl2 FROM $BK3")"
check "blobs.list restored rows" "$BH" "$(hash1 bl2)"

echo "== 7. inline files (threshold > 0): BACKUP/RESTORE of both formats"
BKU4="${SMT_S3_ENDPOINT}bk4"; BK4="S3('$BKU4', '$SMT_S3_AK', '$SMT_S3_SK')"
mk il "$NOBG, shared_merge_tree_use_blobs_list_for_parts = 1, shared_merge_tree_blobs_list_inline_file_max_bytes = 1024"
q1 "INSERT INTO d.il $S SELECT number, toString(number % 19) FROM numbers(20000)"
waitrows il 20000 >/dev/null
IH=$(hash1 il)
# Default settings (allow_checksums_from_remote_paths = 1): an inline file has no remote objects, so its checksum is made by
# reading its content (BackupEntryWithChecksumCalculation, CLOUD block); files with objects keep the checksum from their objects.
check "blobs.list inline backup (default settings)" "OK" "$(okout "BACKUP TABLE d.il TO $BK4")"
check "blobs.list inline restore" "OK" "$(okout "RESTORE TABLE d.il AS d.il2 FROM $BK4")"
check "blobs.list inline restored rows" "$IH" "$(hash1 il2)"
check "the restored inline table is readable" "OK" "$(okout "SELECT * FROM d.il2 FORMAT Null")"
check "the restored inline table can be backed up again (default settings)" "OK" "$(okout "BACKUP TABLE d.il2 TO S3('${SMT_S3_ENDPOINT}bk4r', '$SMT_S3_AK', '$SMT_S3_SK')")"
check "the same table backs up with checksums by reading too" "OK" "$(okout "BACKUP TABLE d.il TO S3('${SMT_S3_ENDPOINT}bk4d', '$SMT_S3_AK', '$SMT_S3_SK') SETTINGS allow_checksums_from_remote_paths = 0")"
BKU5="${SMT_S3_ENDPOINT}bk5"; BK5="S3('$BKU5', '$SMT_S3_AK', '$SMT_S3_SK')"
mk pf "$NOBG, shared_merge_tree_use_blobs_list_for_parts = 0"
q1 "INSERT INTO d.pf $S SELECT number, toString(number % 23) FROM numbers(20000)"
waitrows pf 20000 >/dev/null
PH=$(hash1 pf)
check "per-file backup" "OK" "$(okout "BACKUP TABLE d.pf TO $BK5")"
# Restore the per-file backup into a blobs.list table with inline files, and the inline backup into a per-file table.
mk pf2 "$NOBG, shared_merge_tree_use_blobs_list_for_parts = 1, shared_merge_tree_blobs_list_inline_file_max_bytes = 1024"
check "per-file backup restored into a blobs.list inline table" "OK" "$(okout "RESTORE TABLE d.pf AS d.pf2 FROM $BK5 SETTINGS allow_different_table_def = 1")"
check "rows" "$PH" "$(hash1 pf2)"
mk il3 "$NOBG, shared_merge_tree_use_blobs_list_for_parts = 0"
check "inline backup restored into a per-file table" "OK" "$(okout "RESTORE TABLE d.il AS d.il3 FROM $BK4 SETTINGS allow_different_table_def = 1")"
check "rows" "$IH" "$(hash1 il3)"

echo "== 8. restore_broken_parts_as_detached = 1: a broken part goes to the shared detached/, objects kept, then dropped"
BKU6="${SMT_S3_ENDPOINT}bk6"; BK6="S3('$BKU6', '$SMT_S3_AK', '$SMT_S3_SK')"
mk br "$NOBG, shared_merge_tree_use_blobs_list_for_parts = 0"
q1 "INSERT INTO d.br $S SELECT number, toString(number) FROM numbers(12345)"
waitrows br 12345 >/dev/null
check "backup for the broken part" "OK" "$(okout "BACKUP TABLE d.br TO $BK6")"
CNT=$(q1 "SELECT _path FROM s3('$BKU6/**/count.txt', '$SMT_S3_AK', '$SMT_S3_SK', 'RawBLOB') LIMIT 1")
check "found count.txt of the part in the backup" "1" "$([ -n "$CNT" ] && echo 1 || echo 0)"
CNTURL="$(echo "$SMT_S3_ENDPOINT" | grep -o '^https\?://[^/]*')/$CNT"
# Same size, not a number: the size checks pass, loading the part fails.
q1 "INSERT INTO FUNCTION s3('$CNTURL', '$SMT_S3_AK', '$SMT_S3_SK', 'RawBLOB') SETTINGS s3_truncate_on_insert = 1 SELECT 'abcde'"
check "the backed-up count.txt is broken" "abcde" "$(q1 "SELECT * FROM s3('$CNTURL', '$SMT_S3_AK', '$SMT_S3_SK', 'RawBLOB')")"
OUT=$(q1 "RESTORE TABLE d.br AS d.br2 FROM $BK6" 2>&1)
check "without the setting the restore fails" "1" "$(echo "$OUT" | grep -q Exception && echo 1 || echo "$OUT")"
q1 "DROP TABLE IF EXISTS d.br2 SYNC" >/dev/null 2>&1; q2 "DROP TABLE IF EXISTS d.br2 SYNC" >/dev/null 2>&1
mk br3 "$NOBG, shared_merge_tree_use_blobs_list_for_parts = 0"
PD=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z' AND name = 'path_on_disk'"); PD=${PD%/}
check "with the setting the restore succeeds" "OK" "$(okout "RESTORE TABLE d.br AS d.br3 FROM $BK6 SETTINGS restore_broken_parts_as_detached = 1")"
check "no rows restored" "0" "$(q1 "SELECT count() FROM d.br3")"
DN=$(q1 "SELECT name FROM system.detached_parts WHERE database = 'd' AND table = 'br3'")
check "broken part in detached/ on s1" "1" "$(echo "$DN" | grep -c '^broken-from-backup_all_')"
check "the same detached part on s2 (shared detached/)" "$DN" "$(wait_eq 9602 "SELECT name FROM system.detached_parts WHERE database = 'd' AND table = 'br3'" "$DN" 30)"
check "its files are kept (objects not removed)" "1" "$(q1 "SELECT count() > 0 FROM system.zookeeper WHERE path = '/$SMT_RUN/$PD/detached/$DN'")"
OUT=$(q1 "ALTER TABLE d.br3 ATTACH PART '$DN'" 2>&1)
check "a broken part cannot be attached" "1" "$(echo "$OUT" | grep -q Exception && echo 1 || echo "$OUT")"
check "drop detached" "" "$(q1 "ALTER TABLE d.br3 DROP DETACHED PART '$DN' SETTINGS allow_drop_detached = 1")"
check "gone on s1" "0" "$(q1 "SELECT count() FROM system.detached_parts WHERE database = 'd' AND table = 'br3'")"
check "gone on s2" "0" "$(wait_eq 9602 "SELECT count() FROM system.detached_parts WHERE database = 'd' AND table = 'br3'" 0 30)"

echo "== 9. unfinished mutations: backed up without the killed ones; RESTORE does not re-create them (as RMT)"
BKU7="${SMT_S3_ENDPOINT}bk7"; BK7="S3('$BKU7', '$SMT_S3_AK', '$SMT_S3_SK')"
mk mu "$NOBG"
q1 "INSERT INTO d.mu $S SELECT number, 'a' FROM numbers(1000)"
waitrows mu 1000 >/dev/null
q1 "SYSTEM STOP MERGES d.mu"; q2 "SYSTEM STOP MERGES d.mu"
q1 "ALTER TABLE d.mu UPDATE v = 'killed' WHERE 1 SETTINGS mutations_sync = 0"
q1 "KILL MUTATION WHERE database = 'd' AND table = 'mu' SYNC" >/dev/null
q1 "ALTER TABLE d.mu UPDATE v = 'pending' WHERE 1 SETTINGS mutations_sync = 0"
check "two mutation entries, one killed" "2|1" "$(q1 "SELECT count(), countIf(is_killed) FROM system.mutations WHERE database = 'd' AND table = 'mu'" | tr '\t' '|')"
check "backup with an unfinished mutation" "OK" "$(okout "BACKUP TABLE d.mu TO $BK7")"
check "only the unfinished mutation is in the backup" "1" "$(q1 "SELECT count() FROM s3('$BKU7/**/mutations/*.txt', '$SMT_S3_AK', '$SMT_S3_SK', 'RawBLOB')")"
check "the backed-up entry is the pending one" "1" "$(q1 "SELECT count() FROM s3('$BKU7/**/mutations/*.txt', '$SMT_S3_AK', '$SMT_S3_SK', 'RawBLOB') WHERE position(raw_blob, 'pending') > 0")"
check "restore" "OK" "$(okout "RESTORE TABLE d.mu AS d.mu2 FROM $BK7")"
check "restored rows are the backed-up parts (mutation not applied)" "1000|0" "$(q1 "SELECT count(), countIf(v != 'a') FROM d.mu2" | tr '\t' '|')"
check "no mutation re-created on restore (as RMT, MergeTreeData.cpp:9116)" "0" "$(q1 "SELECT count() FROM system.mutations WHERE database = 'd' AND table = 'mu2'")"
q1 "SYSTEM START MERGES d.mu"; q2 "SYSTEM START MERGES d.mu"

echo "PASS=$PASS FAIL=$FAIL"
stop_all
