#!/bin/bash
# Keeper frozen (SIGSTOP of our own Keeper, longer than the 10 s operation timeout) while 20 clients insert continuously.
set -u
. "$(dirname "$0")/common.sh"
setup_env
P="SETTINGS storage_policy = 's3_with_keeper'"
children() { q1 "SELECT count() FROM system.zookeeper WHERE path = '$1'"; }
q1 "DROP TABLE IF EXISTS f3 SYNC"
q1 "CREATE TABLE f3 (k UInt64) ENGINE = MergeTree ORDER BY k $P"
OK=$T/inserts3.ok; : > $OK; END=$(( $(date +%s) + 70 ))
for i in $(seq 1 20); do ( j=0; while [ $(date +%s) -lt $END ]; do j=$((j+1)); n=$((i*100000+j)); q1 "INSERT INTO f3 VALUES ($n)" 90 >/dev/null && echo $n >> $OK; done ) & done
sleep 5; KP=$(cat $T/keeper.pid); kill -STOP $KP; echo "   keeper $KP stopped for 40 s"; sleep 40; kill -CONT $KP
wait
for _ in $(seq 1 60); do alive 9501 && break; sleep 1; done
TOTAL=$(cat $T/inserts3.try 2>/dev/null)
echo "   inserts reported OK: $(wc -l < $OK); rows: $(q1 "SELECT count() FROM f3")"
check "every OK insert is in the table" 0 "$(q1 "SELECT count() FROM (SELECT arrayJoin([$(paste -sd, $OK)]) AS v) WHERE v NOT IN (SELECT k FROM f3)")"
check "every row was reported OK (no success hidden as failure)" "$(wc -l < $OK)" "$(q1 "SELECT count() FROM f3")"
echo "   unknown outcomes: $(grep -c 'outcome of transaction' $T/s1/server.log); decided: $(grep -o 'Transaction [0-9a-f-]* was [a-z ]*committed' $T/s1/server.log | sed 's/Transaction [0-9a-f-]* //' | sort | uniq -c | tr '\n' ';')"
check "referenced objects all exist in S3" 0 "$(q1 "SELECT count() FROM system.remote_data_paths WHERE disk_name = 'smt_disk' AND remote_path NOT IN (SELECT substring(_path, position(_path, '$SMT_RUN')) FROM s3(smt_s3, filename = '**', format = 'One'))")"
U=$(q1 "SELECT serverUUID()")
for _ in $(seq 1 120); do c=$(children $ROOT/_transactions/$U/smt_disk); [ "$c" = 0 ] && break; sleep 1; done
check "no proof records left" 0 "$c"
echo "== $PASS passed, $FAIL failed"
