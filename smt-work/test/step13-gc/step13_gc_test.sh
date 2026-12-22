#!/bin/bash
# Step 13 A: cross-format copy object orphan reclamation (pending_copies records + the garbage-cleaner program).
# The pending copy record is written before the S3 copies and removed by the commit multi (or transitioned to aborted on the
# cancellation path). A record left behind by a crash/retired server is reclaimed here into the dead queue (never S3 directly).
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"
kc() { timeout 30 "$CH" keeper-client --host 127.0.0.1 --port 9681 -q "$1" 2>&1 < /dev/null; }
gc() { timeout 60 "$CH" shared-merge-tree-garbage-cleaner --keeper-address 127.0.0.1:9681 --keeper-path "/$SMT_RUN" --min-age-sec "$1" 2>&1 < /dev/null; }
direct() { kc "get_direct_children_number '/$SMT_RUN/$1'" | tail -1; }
refcounts() { direct "_blob_manager/refcount"; }
deadcount() { direct "_blob_manager/dead"; }
pcnodes() { kc "get_all_children_number '/$SMT_RUN/_blob_manager/pending_copies'" | tail -1; }
haslist() { q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/$1' AND name = 'blobs.list'"; }
active() { q1 "SELECT arrayStringConcat(groupArray(name), ' ') FROM (SELECT name FROM system.parts WHERE database = 'd' AND table = '$1' AND active ORDER BY name)"; }
hash() { "$CH" client --port "$1" -q "SELECT count(), sum(cityHash64(k, v)) FROM d.$2" 2>&1 < /dev/null; }

S="SETTINGS async_insert = 0"
FAST="old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
NOBG="max_bytes_to_merge_at_max_space_in_pool = 1, merge_selecting_sleep_ms = 300"
WIDE="min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0"
OFF="shared_merge_tree_use_blobs_list_for_parts = 0"
COLS="(k UInt64, v String)"
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"
PC0=$(pcnodes)   # the empty namespaces of the two servers (no records yet)

echo "== 1. a committed cross-format copy removes its record and publishes the objects (no orphan, no mis-deletion)"
n=0
mk() { n=$((n+1)); local u; u=$(printf "13131313-0000-4000-8000-%012d" $n); q1 "CREATE TABLE d.$1 UUID '$u' $COLS ENGINE = SharedMergeTree ORDER BY k SETTINGS $2"; q2 "CREATE TABLE d.$1 UUID '$u' $COLS ENGINE = SharedMergeTree ORDER BY k SETTINGS $2"; Z="/clickhouse/tables/$u/default"; PD=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z' AND name = 'path_on_disk'"); PD=${PD%/}; }
mk gc "$OFF, $WIDE, $NOBG, $FAST"
q1 "INSERT INTO d.gc $S SELECT number, 'a' FROM numbers(100)"
q1 "ALTER TABLE d.gc MODIFY SETTING shared_merge_tree_use_blobs_list_for_parts = 1"
q1 "INSERT INTO d.gc $S SELECT number + 1000, 'a' FROM numbers(100)"
check "old part per-file, new part blobs.list" "1" "$([ "$(haslist "$PD/$(active gc | cut -d' ' -f1)")" = 0 ] && [ "$(haslist "$PD/$(active gc | awk '{print $NF}')")" = 1 ] && echo 1 || echo 0)"
# A mutation over both formats hard-links the per-file columns into the new blobs.list part: cross-format object copies.
H=$(hash 9601 gc)
check "mutation over both formats (the copy path)" "" "$(q1 "ALTER TABLE d.gc UPDATE v = 'b' WHERE k % 2 = 0 SETTINGS mutations_sync = 2")"
check "all parts blobs.list after the mutation (the per-file objects were copied)" "1" "$(ok=1; for p in $(active gc); do [ "$(haslist "$PD/$p")" = 1 ] || ok=0; done; echo $ok)"
check "rows after mutation" "200|100" "$(q1 "SELECT count(), countIf(v = 'b') FROM d.gc" | tr '\t' '|')"
check "the copy record was removed by the commit" "$PC0" "$(pcnodes)"
check "dead queue drained" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/dead'" 0 90)"
check "objects still read without the filesystem cache" "$(q1 "SELECT count(), sum(cityHash64(k, v)) FROM d.gc")" "$(q1 "SELECT count(), sum(cityHash64(k, v)) FROM d.gc SETTINGS enable_filesystem_cache = 0")"

echo "== 2. a lost reply on a cross-format mutation does not delete the published objects"
q1 "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op"; q2 "SYSTEM ENABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op"
check "mutation with a lost reply" "" "$(q1 "ALTER TABLE d.gc UPDATE v = 'c' WHERE k < 10 SETTINGS mutations_sync = 2")"
q1 "SYSTEM DISABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op"; q2 "SYSTEM DISABLE FAILPOINT smt_commit_merge_mutate_zk_fail_after_op"
check "mutated once" "10" "$(q1 "SELECT countIf(v = 'c') FROM d.gc")"
check "the copy record was removed by the commit" "$PC0" "$(pcnodes)"
check "dead queue drained" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/dead'" 0 90)"
check "objects still read after the lost reply" "$(q1 "SELECT count(), sum(cityHash64(k, v)) FROM d.gc")" "$(q1 "SELECT count(), sum(cityHash64(k, v)) FROM d.gc SETTINGS enable_filesystem_cache = 0")"

echo "== 3. a leftover prepared record (a crashed/retired server) is reclaimed into dead by the program, then by BlobKiller"
FAKE="00000000-0000-0000-0000-000000000000"
NS="/$SMT_RUN/_blob_manager/pending_copies/$FAKE/smt_disk"
kc "touch '/$SMT_RUN/_blob_manager/pending_copies/$FAKE'"
kc "touch '$NS'"
rid=rec3
kc "create '$NS/$rid' '1\ncopy\nprepared\n$rid\n1\n100\tgc-key-3\n'"
check "prepared record present" "1" "$(kc "exists '$NS/$rid'")"
OUT=$(gc 0)
check "program reclaims the prepared record (age 0)" "1" "$(echo "$OUT" | grep -q 'Reclaimed 1' && echo 1 || echo 0)"
check "record moved out of pending_copies" "0" "$(kc "exists '$NS/$rid'")"
check "dead queue has the batch" "1" "$([ "$(deadcount)" -ge 1 ] && echo 1 || echo "$(deadcount)")"
check "BlobKiller drains the dead queue (objects removed)" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/dead'" 0 90)"

echo "== 4. an aborted record is terminal: reclaimed regardless of age"
rid=rec4
kc "create '$NS/$rid' '1\ncopy\naborted\n$rid\n1\n100\tgc-key-4\n'"
OUT=$(gc 100000)
check "program reclaims the aborted record despite the age" "1" "$(echo "$OUT" | grep -q 'Reclaimed 1' && echo 1 || echo 0)"
check "record gone" "0" "$(kc "exists '$NS/$rid'")"
check "dead queue drains again" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/dead'" 0 90)"

echo "== 5. a young prepared record is not reclaimed"
rid=rec5
kc "create '$NS/$rid' '1\ncopy\nprepared\n$rid\n1\n100\tgc-key-5\n'"
OUT=$(gc 60)
check "young prepared record kept" "1" "$(kc "exists '$NS/$rid'")"
kc "rm '$NS/$rid'"

echo "== 6. two reclaimers racing on one record: exactly one wins"
rid=rec6
kc "create '$NS/$rid' '1\ncopy\nprepared\n$rid\n1\n100\tgc-key-6\n'"
( gc 0 > $T/gc6.1 2>&1 ) & ( gc 0 > $T/gc6.2 2>&1 ) & wait
WINS=$(( $(grep -o 'Reclaimed [0-9]*' $T/gc6.1 2>/dev/null | awk '{s+=$2} END {print s+0}') + $(grep -o 'Reclaimed [0-9]*' $T/gc6.2 2>/dev/null | awk '{s+=$2} END {print s+0}') ))
check "exactly one reclaimer wins" "1" "$WINS"
check "record gone" "0" "$(kc "exists '$NS/$rid'")"
check "dead queue drains" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/dead'" 0 90)"

echo "== 7. abort that wins the record blocks a late commit (version CAS): the record is not removed"
rid=rec7
kc "create '$NS/$rid' '1\ncopy\nprepared\n$rid\n1\n100\tgc-key-7\n'"
kc "set '$NS/$rid' '1\ncopy\naborted\n$rid\n1\n100\tgc-key-7\n' 0"
RMOUT=$(kc "rm '$NS/$rid' 0")
check "late remove fails on the version" "1" "$(echo "$RMOUT" | grep -qi 'version\|badversion\|not match' && echo 1 || echo 0)"
check "record still there (aborted)" "1" "$(kc "exists '$NS/$rid'")"
OUT=$(gc 100000)
check "aborted record reclaimed" "1" "$(echo "$OUT" | grep -q 'Reclaimed 1' && echo 1 || echo 0)"
check "dead queue drains" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/dead'" 0 90)"

echo "== 8. a restart does not lose the reclaimer (the program finds a record left by a retired server)"
rid=rec8
kc "create '$NS/$rid' '1\ncopy\nprepared\n$rid\n1\n100\tgc-key-8\n'"
stop_pid $T/s1.pid; start_server 1 || exit 1
OUT=$(gc 0)
check "program still finds the record after a restart" "1" "$(echo "$OUT" | grep -q 'Reclaimed 1' && echo 1 || echo 0)"
check "record gone" "0" "$(kc "exists '$NS/$rid'")"
check "dead queue drains" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/dead'" 0 90)"

echo "== 9a. a real abort: the commit of a cross-format mutation is refused (intention changed), the record is aborted and its objects removed"
q1 "SYSTEM ENABLE FAILPOINT smt_commit_merge_change_version_before_op"; q2 "SYSTEM ENABLE FAILPOINT smt_commit_merge_change_version_before_op"
ABORTS0=$(cat $T/s1/server.log $T/s2/server.log 2>/dev/null | grep -c 'Aborted the pending copy record')
# A table with one per-file part only: the first merge/mutate commit is the cross-format one.
mk ab "$OFF, $WIDE, $NOBG, $FAST"
q1 "INSERT INTO d.ab $S SELECT number + 5000, 'p' FROM numbers(50)"
q1 "ALTER TABLE d.ab MODIFY SETTING shared_merge_tree_use_blobs_list_for_parts = 1"
q1 "SYSTEM ENABLE FAILPOINT smt_commit_merge_change_version_before_op"; q2 "SYSTEM ENABLE FAILPOINT smt_commit_merge_change_version_before_op"
check "mutation over both formats with a refused first commit" "" "$(q1 "ALTER TABLE d.ab UPDATE v = 'e' WHERE k >= 5000 SETTINGS mutations_sync = 2")"
q1 "SYSTEM DISABLE FAILPOINT smt_commit_merge_change_version_before_op"; q2 "SYSTEM DISABLE FAILPOINT smt_commit_merge_change_version_before_op"
check "mutation applied after the retry" "50" "$(q1 "SELECT countIf(v = 'e') FROM d.ab")"
ABORTS1=$(cat $T/s1/server.log $T/s2/server.log 2>/dev/null | grep -c 'Aborted the pending copy record')
check "the refused commit aborted its copy record and removed the copies itself" "1" "$([ "$ABORTS1" -gt "$ABORTS0" ] && echo 1 || echo "$ABORTS0 -> $ABORTS1")"
# PC0 + the two namespace nodes of the fake retired server (section 3, removed in section 9).
check "no record left (aborted ones removed after the copies went)" "$((PC0 + 2))" "$(pcnodes)"
check "no abort left to the reclaimer" "0" "$(grep -c 'is left for the reclaimer' $T/s1/server.log $T/s2/server.log 2>/dev/null | awk -F: '{s+=$2} END {print s+0}')"
check "objects of the published parts still read" "$(q1 "SELECT count(), sum(cityHash64(k, v)) FROM d.ab")" "$(q1 "SELECT count(), sum(cityHash64(k, v)) FROM d.ab SETTINGS enable_filesystem_cache = 0")"

echo "== 9b. broken records are skipped (no huge allocation, no crash) and kept for a human"
kc "create '$NS/bad1' '1\ncopy\nprepared\nbad1\n99999999999999\n'"
kc "create '$NS/bad2' '1\ncopy\ncommitted\nbad2\n0\n'"
kc "create '$NS/bad3' '1\ncopy\naborted\nbad3\n1\n100\tgc-key-b3\ntrailing'"
OUT=$(gc 0)
check "program survives broken records" "0" "$(echo "$OUT" | grep -c 'Reclaimed [1-9]')"
check "broken records kept" "1|1|1" "$(kc "exists '$NS/bad1'")|$(kc "exists '$NS/bad2'")|$(kc "exists '$NS/bad3'")"
kc "rm '$NS/bad1'"; kc "rm '$NS/bad2'"; kc "rm '$NS/bad3'"

echo "== 9c. an aborted record is finished once (idempotent): three reclaimers, one dead batch"
rid=rec9c
D0=$(deadcount)
kc "create '$NS/$rid' '1\ncopy\naborted\n$rid\n2\n100\tgc-key-9c1\n100\tgc-key-9c2\n'"
( gc 100000 > $T/gc9.1 2>&1 ) & ( gc 100000 > $T/gc9.2 2>&1 ) & wait
OUT=$(gc 100000)
WINS=$(( $(grep -o 'Reclaimed [0-9]*' $T/gc9.1 $T/gc9.2 2>/dev/null | awk '{s+=$2} END {print s+0}') + $(echo "$OUT" | grep -o 'Reclaimed [0-9]*' | awk '{s+=$2} END {print s+0}') ))
check "exactly one reclaimer finishes the aborted record" "1" "$WINS"
check "record gone" "0" "$(kc "exists '$NS/$rid'")"
check "dead queue drains" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/dead'" 0 90)"

echo "== 9. drop: no refcount node left, the dead queue drains"
q1 "DROP TABLE d.gc SYNC" >/dev/null; q2 "DROP TABLE d.gc SYNC" >/dev/null
q1 "DROP TABLE d.ab SYNC" >/dev/null; q2 "DROP TABLE d.ab SYNC" >/dev/null
check "no refcount node left" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/_blob_manager/refcount'" 0 90)"
kc "rmr '/$SMT_RUN/_blob_manager/pending_copies/$FAKE'" >/dev/null
check "no leftover pending records" "$PC0" "$(pcnodes)"
check "no errors about pending copies in the logs" "0" "$(grep -c 'pending copy\|pending_copies.*\(LOGICAL_ERROR\|CORRUPTED\)' $T/s1/server.err.log $T/s2/server.err.log 2>/dev/null | awk -F: '{s+=$2} END {print s+0}')"

echo "PASS=$PASS FAIL=$FAIL"
stop_all
