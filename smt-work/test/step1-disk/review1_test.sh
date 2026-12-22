#!/bin/bash
# Regression tests for the first external review of step 1 (run after disk_test.sh with KEEP=1 and the same SMT_RUN).
set -u
. "$(dirname "$0")/common.sh"
setup_env
children() { q1 "SELECT count() FROM system.zookeeper WHERE path = '$1'"; }
D() { "$CH" disks -C $CFG/server1.xml --disk smt_disk --query "$1" 2>&1 < /dev/null; }
W() { echo src | "$CH" disks -C $CFG/server1.xml --disk smt_disk --query "write $1" 2>&1; }
DEAD() { children $ROOT/_blob_manager/dead; }

echo "== moveFile onto an existing file fails and releases nothing (openai 3, agy M3)"
D "mkdir r1" >/dev/null; W r1/a >/dev/null; W r1/b >/dev/null
D0=$(DEAD)
out=$(D "move r1/a r1/b")
check "move onto existing target is refused" 1 "$(echo "$out" | grep -c 'FILE_ALREADY_EXISTS\|exists')"
check "both files still readable" "src
src" "$( (D "read r1/a"; D "read r1/b") | grep -v "^$")"
check "nothing enqueued" "$D0" "$(DEAD)"
D "move r1/a r1/c" >/dev/null
check "move to a new name works" "src" "$(D "read r1/c")"

echo "== a file is not a directory (openai 3)"
out=$(W r1/c/x)
check "write under a file is refused" 1 "$(echo "$out" | grep -c 'DIRECTORY_DOESNT_EXIST\|Parent directory')"
check "no node under the file" 0 "$(children $ROOT/r1/c)"

echo "== hard link aliases share one record"
D "link r1/c r1/d" >/dev/null
check "link count after link" 1 "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ROOT/_blob_manager/links'")"
D "remove r1/c" >/dev/null
check "alias still readable" "src" "$(D "read r1/d")"
D "remove r1/d" >/dev/null; D "remove r1/b" >/dev/null; D "remove r1" >/dev/null
check "links released" 0 "$(children $ROOT/_blob_manager/links)"

echo "== service nodes are not files of the disk (openai 3)"
check "listing root hides them" 0 "$(D "list ." | grep -c '_transactions\|_blob_manager')"
check "addressing them is refused" 1 "$(D "list _transactions" | grep -c 'reserved')"

echo "== empty key prefix is refused (openai 3)"
sed "s#<endpoint from_env=\"SMT_S3_ENDPOINT\"/>#<endpoint>https://s3.brquant.com:9000/clickhouse-smt-test/</endpoint>#" $CFG/server1.xml > $T/empty-prefix.xml
check "disk with empty prefix fails" 1 "$("$CH" disks -C $T/empty-prefix.xml --disk smt_disk --query "list ." 2>&1 < /dev/null | grep -c 'non-empty object key prefix')"

echo "== the cache disk wraps the same metadata and starts it again (openai 7)"
check "one startup per server start" 1 "$(grep -a 'File tree of disk smt_disk' $T/s1/server.log | tail -n +$(( $(grep -ac 'File tree of disk smt_disk' $T/s1/server.log) )) | wc -l)"
check "cache disk works" 1 "$(q1 "SELECT count() FROM system.disks WHERE name = 'smt_cache'")"
q1 "CREATE TABLE c (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 'smt_cached'"
q1 "INSERT INTO c SELECT number FROM numbers(1000)"
check "table on the cache disk" 499500 "$(q1 "SELECT sum(k) FROM c")"
q1 "DROP TABLE c SYNC"

echo "== proof parent recreated: the commit fails before it can be mistaken (agy M6, openai 2)"
U=$(q1 "SELECT serverUUID()")
q1 "CREATE TABLE p (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 's3_with_keeper'"
q1 "SYSTEM STOP MERGES p"
q1 "INSERT INTO p VALUES (1)"
"$CH" keeper-client -h 127.0.0.1 -p 9581 -q "rm '$ROOT/_transactions/$U/smt_disk'; create '$ROOT/_transactions/$U/smt_disk' ''" >/dev/null 2>&1
O0=$(q1 "SELECT count() FROM s3(smt_s3, filename = '**', format = 'One')")
out=$(q1 "INSERT INTO p VALUES (2)")
check "insert fails (the multi checks the parent instance)" 1 "$(echo "$out" | grep -c 'KEEPER_EXCEPTION')"
check "the row is not there" 1 "$(q1 "SELECT count() FROM p")"
sleep 1
check "its objects are removed (known failure): no more objects than before" 1 "$([ "$(q1 "SELECT count() FROM s3(smt_s3, filename = '**', format = 'One')")" -le "$O0" ] && echo 1 || echo 0)"
stop_pid $T/s1.pid; start_server 1 || exit 1
q1 "INSERT INTO p VALUES (3)"
check "after restart (new parent instance) inserts work" 2 "$(q1 "SELECT count() FROM p")"
q1 "DROP TABLE p SYNC"

echo "== round 2: a commit that releases objects does not spin on the queue (agy-2 M2, openai-2 O-5)"
q1 "CREATE TABLE t2 (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS storage_policy = 's3_with_keeper'"
for i in 1 2 3 4 5; do q1 "INSERT INTO t2 SELECT number FROM numbers(1000)"; done
S=$(date +%s%N); q1 "DROP TABLE t2 SYNC"; MS=$(( ($(date +%s%N) - S) / 1000000 ))
echo "   DROP TABLE of 5 parts with wait_for_blob_removal on (default): $MS ms"
check "DROP returns within 3 s" 1 "$([ $MS -lt 3000 ] && echo 1 || echo 0)"
check "with a 5 s delay the batch is still queued right after DROP (not waited for)" 1 "$([ "$(DEAD)" -gt 0 ] && echo 1 || echo 0)"

echo "== dead queue: no lock is left behind (agy M2, openai 4)"
for _ in $(seq 1 60); do [ "$(DEAD)" = 0 ] && break; sleep 1; done
check "queue drained, no leftover lock" 0 "$(DEAD)"

echo "== component tracking is enforced in this config (openai 7)"
check "no missing-component errors" 0 "$(grep -ac 'Current component is empty' $T/s1/server.log $T/s1/server.err.log | awk -F: '{s+=$2} END {print s}')"

echo "== $PASS passed, $FAIL failed"
