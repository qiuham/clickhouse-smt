#!/bin/bash
# Round 3: with deleted_objects_delay_sec = 0 a committed removal is mature at once, so wait_for_blob_removal (default on)
# waits until the next removal rounds removed it: DROP ... SYNC returns with the objects already gone.
set -u
. "$(dirname "$0")/common.sh"
stop_all; rm -rf $T/keeper $T/s1 $T/s2
export SMT_DELETE_DELAY=0
setup_env
start_keeper; start_server 1 || exit 1
S3C="SELECT count() FROM s3(smt_s3, filename = '**', format = 'One')"
q1 "CREATE TABLE z (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 's3_with_keeper'"
q1 "SYSTEM STOP MERGES z"
for i in 1 2 3; do q1 "INSERT INTO z SELECT number FROM numbers(1000)"; done
O1=$(q1 "$S3C")
S=$(date +%s%N); q1 "DROP TABLE z SYNC"; MS=$(( ($(date +%s%N) - S) / 1000000 ))
O2=$(q1 "$S3C"); D=$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ROOT/_blob_manager/dead'")
echo "   delay 0: DROP took $MS ms; S3 objects $O1 -> $O2 right after DROP; dead batches $D"
check "objects already removed when DROP returns" 0 "$O2"
check "dead queue empty when DROP returns" 0 "$D"
stop_all
echo "== $PASS passed, $FAIL failed"
