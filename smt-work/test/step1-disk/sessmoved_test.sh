#!/bin/bash
# Commit with new objects whose multi fails the session check (ZSESSIONMOVED = unknown outcome):
# the proof record must be read after the fence, found absent, and the insert must fail with its objects removed.
. /work/test-official/cfg/common.sh
ROOT=/$SMT_RUN
U=$(q1 "SELECT serverUUID()")
S3C="SELECT count() FROM s3(smt_s3, filename = '**', format = 'One')"
q1 "CREATE TABLE IF NOT EXISTS g (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 's3_with_keeper'"
q1 "SYSTEM STOP MERGES g"
q1 "INSERT INTO g VALUES (1)"
R0=$(q1 "SELECT count() FROM g"); O0=$(q1 "$S3C")
L0=$(grep -ac "outcome of transaction" $T/s1/server.log)
"$CH" keeper-client -h 127.0.0.1 -p 9581 -q "set '/clickhouse/sessions/zookeeper/$U' 'bump'"
out=$(q1 "INSERT INTO g VALUES (2)")
echo "insert: $(echo "$out" | head -1 | cut -c1-200)"
R1=$(q1 "SELECT count() FROM g")
sleep 1; O1=$(q1 "$S3C")
check "insert not visible" "$R0" "$R1"
check "insert reported failure" 1 "$([ -n "$out" ] && echo 1 || echo 0)"
check "unknown outcome went through the proof record" 1 "$(( $(grep -ac 'outcome of transaction' $T/s1/server.log) - L0 ))"
grep -a "Transaction .* was" $T/s1/server.log | tail -1 | sed -E 's/.*(Transaction .*)/   \1/'
check "objects of the failed insert removed" "$O0" "$O1"
check "no proof record left" 0 "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ROOT/_transactions/$U/smt_disk'")"
q1 "INSERT INTO g VALUES (3)"
check "next insert works" 2 "$(q1 "SELECT count() FROM g")"
q1 "DROP TABLE g SYNC"
echo "== $PASS passed, $FAIL failed"
