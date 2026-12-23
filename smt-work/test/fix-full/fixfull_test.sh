#!/bin/bash
# Full-project fix plan, batch 1 (docs/2026-12-20-full-project-fix-plan.md, section 10): minimal reproductions of F2, F3a, F3b,
# F4, F11, F12, F13. Uses the step-2 directory and ports with its own copies of the server configurations: both servers run
# with `enforce_keeper_component_tracking` (F4: a Keeper request without a component is a LOGICAL_ERROR).
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper
CFGF=$T/cfg-fixfull; rm -rf $CFGF; mkdir -p $CFGF; cp $CFG/*.xml $CFGF/
sed -i 's#</clickhouse>#<enforce_keeper_component_tracking>1</enforce_keeper_component_tracking><max_zookeeper_pooled_connections>4</max_zookeeper_pooled_connections></clickhouse>#' $CFGF/server1.xml $CFGF/server2.xml
CFG=$CFGF
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"
S="SETTINGS async_insert = 0"
MANY="SETTINGS async_insert = 0, max_block_size = 1, max_insert_block_size = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0"
FAST="old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0"
n=0
mk() {  # mk <table> <settings> [columns] [extra]: creates the table on both replicas (same UUID); Keeper path in $Z
    n=$((n+1)); U=$(printf "77777777-0000-4000-8000-%012d" $n)
    local cols=${3:-"(k UInt64, v String)"} extra=${4:-"PARTITION BY tuple() ORDER BY k"}
    q1 "CREATE TABLE d.$1 UUID '$U' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"
    q2 "CREATE TABLE d.$1 UUID '$U' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"
    Z="/clickhouse/tables/$U/default"
}
zcount() { q1 "SELECT count() FROM system.zookeeper WHERE path = '$1'"; }
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"

echo "== F4. the system tables of outdated and condemned parts with keeper component tracking"
mk c "$FAST"
q1 "INSERT INTO d.c $S VALUES (1, 'a')"; q1 "INSERT INTO d.c $S VALUES (2, 'b')"; q1 "OPTIMIZE TABLE d.c FINAL"
check "outdated parts readable" "1" "$(q1 "SELECT count() >= 0 FROM system.shared_merge_tree_outdated_parts")"
check "condemned parts readable" "1" "$(q2 "SELECT count() >= 0 FROM system.shared_merge_tree_condemned_parts")"
check "virtual parts readable (mutation_version column)" "1" "$(q1 "SELECT count() > 0 FROM system.virtual_parts WHERE database = 'd' AND table = 'c' AND mutation_version >= 0")"

echo "== F3a. deduplication hashes leave by the window (official clearOldBlocks: 'now' is the newest hash)"
mk w "$FAST, replicated_deduplication_window_seconds = 10"
q1 "INSERT INTO d.w $S VALUES (1, 'a')"
q1 "INSERT INTO d.w $S VALUES (1, 'a')"
check "deduplicated inside the window" "1" "$(q1 "SELECT count() FROM d.w")"
sleep 12
q1 "INSERT INTO d.w $S VALUES (2, 'b')"   # moves 'now' forward
check "the old hash is removed after the window" "1" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$Z/deduplication_hashes'" 1 30)"
q1 "INSERT INTO d.w $S VALUES (1, 'a')"
check "the same block inserts again after the window" "3" "$(q1 "SELECT count() FROM d.w")"
mk wn "$FAST, replicated_deduplication_window = 3"
for i in 1 2 3 4 5; do q1 "INSERT INTO d.wn $S VALUES ($i, 'x')"; done
check "only the last 3 hashes kept" "3" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$Z/deduplication_hashes'" 3 30)"
q1 "INSERT INTO d.wn $S VALUES (1, 'x')"; q1 "INSERT INTO d.wn $S VALUES (5, 'x')"
check "first row inserts again, last row deduplicated" "6|2" "$(q1 "SELECT count() FROM d.wn")|$(q1 "SELECT countIf(k = 1) FROM d.wn")"

echo "== F3b. old memo buckets are closed and removed"
mk m "$FAST, shared_merge_tree_memo_ids_remove_timeout_seconds = 5"
q1 "INSERT INTO d.m $S VALUES (1, 'a')"
B1=$(q1 "SELECT name FROM system.zookeeper WHERE path = '$Z/memo_ids' ORDER BY name LIMIT 1")
check "a bucket with one memo id" "1" "$(zcount "$Z/memo_ids/$B1")"
# Close B1 by hand (as the cleaner does): a new publish must not go into it.
q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('$B1', '$Z/memo_ids', 'closed')"
R=""; for _ in $(seq 1 10); do R=$(q1 "INSERT INTO d.m SETTINGS async_insert = 0, insert_keeper_max_retries = 100, insert_keeper_retry_max_backoff_ms = 2000 VALUES (2, 'b')" 200); [ -z "$R" ] && break; sleep 5; done
check "insert after the bucket was closed" "|2" "$R|$(q1 "SELECT count() FROM d.m")"
check "the closed bucket got no new memo id" "1" "$(zcount "$Z/memo_ids/$B1")"
B2=$(q1 "SELECT name FROM system.zookeeper WHERE path = '$Z/memo_ids' AND name != '$B1' ORDER BY name DESC LIMIT 1")
# B1 expires 60 + 5 s + the session timeout (6 s) after its ctime (Keeper time); a new bucket moves 'now' forward.
sleep 75
q1 "INSERT INTO d.m $S VALUES (3, 'c')"
check "the expired bucket is removed" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$Z/memo_ids' AND name = '$B1'" 0 30)"
B3=$(q1 "SELECT name FROM system.zookeeper WHERE path = '$Z/memo_ids' ORDER BY name DESC LIMIT 1")
check "the newest bucket stays open" "open" "$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z/memo_ids' AND name = '$B3'")"
echo "info: buckets B1=$B1 B2=$B2 B3=$B3, left: $(q1 "SELECT groupArray(name) FROM system.zookeeper WHERE path = '$Z/memo_ids'")"
check "rows" "3" "$(q1 "SELECT count() FROM d.m")"

echo "== F12. FORGET PARTITION refuses a partition with patch parts left; the cleanup moves them first"
LWS="enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2'"
mk f "$FAST, $LWS, max_bytes_to_merge_at_max_space_in_pool = 1" "(k UInt64, v UInt64)" "PARTITION BY k % 2 ORDER BY k"
for i in 0 2 4; do q1 "INSERT INTO d.f $S VALUES ($i, $i)"; done
q1 "INSERT INTO d.f $S VALUES (1, 1)"
q1 "UPDATE d.f SET v = v + 100 WHERE k % 2 = 0 SETTINGS enable_lightweight_update = 1"
check "patch partition of partition 0" "1" "$(q1 "SELECT count() > 0 FROM system.zookeeper WHERE path = '$Z/parts' AND name LIKE 'patch-%-0'")"
for q in q1 q2; do $q "ALTER TABLE d.f MODIFY SETTING remove_unused_patch_parts = 0"; done
for p in $(q1 "SELECT name FROM system.parts WHERE database = 'd' AND table = 'f' AND active AND partition_id = '0'"); do q1 "ALTER TABLE d.f DROP PART '$p'"; done
check "partition 0 has no data part" "0" "$(wait_eq 9601 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'f' AND active AND partition_id = '0'" 0 30)"
R=""; for _ in $(seq 1 30); do R=$(q1 "ALTER TABLE d.f FORGET PARTITION 0" 2>&1); echo "$R" | grep -q 'has patch parts' && break; sleep 1; done
check "forget refused while a patch is left (CANNOT_FORGET_PARTITION)" "1|1" "$(echo "$R" | grep -c 'CANNOT_FORGET_PARTITION')|$(echo "$R" | grep -c 'has patch parts')"
check "block numbers of partition 0 kept" "1" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$Z/block_numbers' AND name = '0'")"
for q in q1 q2; do $q "ALTER TABLE d.f MODIFY SETTING remove_unused_patch_parts = 1"; done
R=""; for _ in $(seq 1 60); do R=$(q1 "ALTER TABLE d.f FORGET PARTITION 0" 2>&1); [ -z "$R" ] && break; sleep 1; done
check "forget after the patches went through outdated_parts" "" "$R"
q1 "INSERT INTO d.f $S VALUES (6, 6)"
check "a new partition 0 is not changed by the old patch" "6" "$(q1 "SELECT sum(v) FROM d.f WHERE k % 2 = 0 SETTINGS apply_patch_parts = 1")"

echo "== F11. DETACH PARTITION concurrent with merges loses no data"
mk x "$FAST, merge_selecting_sleep_ms = 100" "(k UInt64)" "PARTITION BY tuple() ORDER BY k"
# Merges all the time on both replicas while the partition is detached and attached again.
touch $T/optimize.run
( while [ -f $T/optimize.run ]; do q1 "OPTIMIZE TABLE d.x" >/dev/null 2>&1; q2 "OPTIMIZE TABLE d.x" >/dev/null 2>&1; done ) &
OPL=$!
EXP=0; BAD=0
ROUNDS=${F11_ROUNDS:-80}
for i in $(seq 1 $ROUNDS); do
    q1 "INSERT INTO d.x $MANY SELECT number + $((i * 100)) FROM numbers(30)"
    EXP=$((EXP + 30 * i * 100 + 435))
    R=$(q1 "ALTER TABLE d.x DETACH PARTITION tuple()")
    [ -z "$R" ] || echo "info: detach $i: $R"
    q1 "ALTER TABLE d.x ATTACH PARTITION tuple()" >/dev/null
    GOT=$(q1 "SELECT sum(k) FROM d.x")
    [ "$GOT" = "$EXP" ] || { BAD=$((BAD + 1)); echo "info: round $i expected $EXP got $GOT"; EXP=$GOT; }
done
rm -f $T/optimize.run; wait $OPL
check "no rows lost over $ROUNDS rounds" "0" "$BAD"
HITS=$(cat $T/s1/server.log $T/s2/server.log | grep -c "went away while it was read")
echo "info: reads again after a consumed source (the window of F11 hit): $HITS"

echo "== F13. SYSTEM RESTART REPLICAS with concurrent DROP TABLE"
ERR=0
for r in 1 2 3; do
    for i in $(seq 1 20); do q1 "CREATE TABLE d.r${r}_$i (k UInt64) ENGINE = SharedMergeTree ORDER BY k" >/dev/null; done
    ( for i in $(seq 1 20); do q1 "DROP TABLE d.r${r}_$i SYNC" >/dev/null; done ) &
    DP=$!
    for _ in 1 2 3 4 5; do R=$(q1 "SYSTEM RESTART REPLICAS" 300); [ -z "$R" ] || { ERR=$((ERR + 1)); echo "info: $R" | head -2; }; done
    wait $DP
done
check "RESTART REPLICAS never failed" "0" "$ERR"

echo "== traces of the official tests: the level of adopted parts (03283), the text of OPTIMIZE (00029), no old syntax"
n=$((n+1)); LU=$(printf "77777777-0000-4000-8000-%012d" $n)
q1 "CREATE TABLE d.lv UUID '$LU' (a UInt64, b UInt64) ENGINE = SharedReplacingMergeTree ORDER BY a"
q1 "SYSTEM STOP MERGES d.lv"
q1 "INSERT INTO d.lv SETTINGS async_insert = 0, optimize_on_insert = 1 VALUES (1, 1) (1, 2) (2, 3)"
q1 "INSERT INTO d.lv SETTINGS async_insert = 0, optimize_on_insert = 1 VALUES (4, 3) (5, 4)"
q1 "ALTER TABLE d.lv DETACH PARTITION tuple()"; q1 "ALTER TABLE d.lv ATTACH PARTITION tuple()"
levels() { q1 "SELECT groupArray(level) FROM (SELECT level FROM system.parts WHERE database = 'd' AND table = '$1' AND active ORDER BY name)"; }
check "ATTACH keeps the level of a collapsed part" "[1,1]" "$(levels lv)"
q1 "CREATE TABLE d.lv2 UUID '77777777-0000-4000-8000-8888888888f2' (a UInt64, b UInt64) ENGINE = SharedReplacingMergeTree ORDER BY a"; q1 "SYSTEM STOP MERGES d.lv2"
q1 "ALTER TABLE d.lv2 REPLACE PARTITION tuple() FROM d.lv"
check "REPLACE PARTITION keeps the level" "[1,1]" "$(levels lv2)"
q1 "CREATE TABLE d.lv3 UUID '77777777-0000-4000-8000-8888888888f3' (a UInt64, b UInt64) ENGINE = SharedMergeTree ORDER BY a"; q1 "SYSTEM STOP MERGES d.lv3"
q1 "INSERT INTO d.lv3 $S VALUES (1, 1)"
NOOP=$(q1 "OPTIMIZE TABLE d.lv3 PARTITION ID 'nosuch' FINAL SETTINGS optimize_throw_if_noop = 1")
check "the noop text of OPTIMIZE" "yes" "$(case "$NOOP" in *"Cannot select parts for optimization"*) echo yes;; *) echo "$NOOP" | head -c 400;; esac)"
OLDS=$(q1 "CREATE TABLE d.old UUID '77777777-0000-4000-8000-8888888888f4' (d Date, k UInt64) ENGINE = SharedMergeTree(d, k, 8192) SETTINGS allow_deprecated_syntax_for_merge_tree = 1")
check "the old syntax is refused, no table" "yes|0" "$(case "$OLDS" in *Exception*) echo yes;; *) echo "[$OLDS]";; esac)|$(q1 "SELECT count() FROM system.tables WHERE database = 'd' AND name = 'old'")"

echo "== F2. a SharedMergeTree table of a lazy_load_tables database (StorageTableProxy)"
q1 "CREATE DATABASE dl ENGINE = Atomic SETTINGS lazy_load_tables = 1"
q1 "CREATE TABLE dl.t UUID '77777777-0000-4000-8000-999999999999' (k UInt64) ENGINE = SharedMergeTree ORDER BY k"
q1 "INSERT INTO dl.t $S VALUES (1)"
q1 "DETACH DATABASE dl"; q1 "ATTACH DATABASE dl"
check "a proxy after the attach" "TableProxy" "$(q1 "SELECT engine FROM system.tables WHERE database = 'dl' AND name = 't'")"
check "RESTART REPLICA through the proxy" "" "$(q1 "SYSTEM RESTART REPLICA dl.t")"
check "WAIT LOADING PARTS through the proxy" "" "$(q1 "SYSTEM WAIT LOADING PARTS dl.t")"
mk lp "$FAST" "(k UInt64)" "ORDER BY k"
check "REPLACE PARTITION from the proxy" "1" "$(q1 "ALTER TABLE d.lp REPLACE PARTITION tuple() FROM dl.t"; q1 "SELECT count() FROM d.lp")"
q1 "DETACH DATABASE dl"; q1 "ATTACH DATABASE dl"
check "MOVE PARTITION to the proxy" "2" "$(q1 "ALTER TABLE d.lp MOVE PARTITION tuple() TO TABLE dl.t"; q1 "SELECT count() FROM dl.t")"

echo "== F16. ATTACH PARTITION with a covering and covered detached parts, twice"
mk a16 "$FAST" "(k UInt64)" "ORDER BY k"
q1 "SYSTEM STOP MERGES d.a16"; q2 "SYSTEM STOP MERGES d.a16"
q1 "INSERT INTO d.a16 $S VALUES (1)"; q1 "INSERT INTO d.a16 $S VALUES (2)"
q1 "ALTER TABLE d.a16 DETACH PART 'all_0_0_0'"; q1 "ALTER TABLE d.a16 DETACH PART 'all_1_1_0'"
# The block numbers start again from 0 after FORGET: the same rows written again and merged give all_0_1_1, which covers both.
R=""; for _ in $(seq 1 30); do R=$(q1 "ALTER TABLE d.a16 FORGET PARTITION tuple()" 2>&1); [ -z "$R" ] && break; sleep 1; done
check "forget the empty partition" "" "$R"
# The old directories leave the shared tree after the parts are removed; until then an insert skips their block numbers.
SP="/$SMT_RUN/$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z' AND name = 'path_on_disk'")"
check "old part directories removed" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '${SP%/}' AND name IN ('all_0_0_0', 'all_1_1_0')" 0 90)"
q1 "INSERT INTO d.a16 $S VALUES (1)"; q1 "INSERT INTO d.a16 $S VALUES (2)"
q1 "SYSTEM START MERGES d.a16"; q2 "SYSTEM START MERGES d.a16"
q1 "OPTIMIZE TABLE d.a16 FINAL"
check "merged part all_0_1_1" "all_0_1_1" "$(wait_eq 9601 "SELECT name FROM system.parts WHERE database = 'd' AND table = 'a16' AND active" all_0_1_1 30)"
q1 "ALTER TABLE d.a16 DETACH PARTITION tuple()"
check "detached: the covering part and the two covered ones" "all_0_0_0,all_0_1_1,all_1_1_0" "$(q1 "SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.detached_parts WHERE database = 'd' AND table = 'a16'")"
check "first ATTACH exits with 0" "0" "$(timeout 60 "$CH" client --port 9601 -q "ALTER TABLE d.a16 ATTACH PARTITION tuple()" > /dev/null 2>&1 < /dev/null; echo $?)"
check "first ATTACH: only the covering part, rows once" "2|3" "$(q1 "SELECT count() FROM d.a16")|$(q1 "SELECT sum(k) FROM d.a16")"
check "the covered parts are renamed inactive_" "inactive_all_0_0_0,inactive_all_1_1_0" "$(q1 "SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.detached_parts WHERE database = 'd' AND table = 'a16'")"
check "second ATTACH exits with 0" "0" "$(timeout 60 "$CH" client --port 9601 -q "ALTER TABLE d.a16 ATTACH PARTITION tuple()" > /dev/null 2>&1 < /dev/null; echo $?)"
check "second ATTACH attaches nothing again (s1)" "2|3" "$(q1 "SELECT count() FROM d.a16")|$(q1 "SELECT sum(k) FROM d.a16")"
check "second ATTACH attaches nothing again (s2, caught up)" "2|3" "$(wait_eq 9602 "SELECT concat(toString(count()), '|', toString(sum(k))) FROM d.a16" "2|3" 30)"
check "detached after the second ATTACH: the two inactive_ only" "inactive_all_0_0_0,inactive_all_1_1_0" "$(q1 "SELECT arrayStringConcat(arraySort(groupArray(name)), ',') FROM system.detached_parts WHERE database = 'd' AND table = 'a16'")"

echo "== F1. config reload of the Keeper address: main session creation fails, the pool follows the accepted config, back again"
# A = Keeper at 9681 directly; B = the same Keeper through a TCP forwarder at 19181 (started and stopped by PID). The forwarder
# writes the number of connections it accepted and the number open now into $T/fwd.state ("accepted open").
cat > $T/fwd.py <<'PYEOF'
import socket, threading, sys
state = {'accepted': 0, 'open': 0}
lock = threading.Lock()
def write():
    with open(sys.argv[1] + '.tmp', 'w') as f:
        f.write('%d %d\n' % (state['accepted'], state['open']))
    import os; os.replace(sys.argv[1] + '.tmp', sys.argv[1])
def pipe(a, b, owner):
    try:
        while True:
            d = a.recv(65536)
            if not d: break
            b.sendall(d)
    except Exception: pass
    finally:
        for s in (a, b):
            try: s.close()
            except Exception: pass
        if owner:
            with lock:
                state['open'] -= 1; write()
srv = socket.socket(); srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); srv.bind(('127.0.0.1', 19181)); srv.listen(64)
with lock: write()
while True:
    c, _ = srv.accept()
    u = socket.create_connection(('127.0.0.1', 9681))
    with lock:
        state['accepted'] += 1; state['open'] += 1; write()
    threading.Thread(target=pipe, args=(c, u, True), daemon=True).start()
    threading.Thread(target=pipe, args=(u, c, False), daemon=True).start()
PYEOF
POOL="$FAST, shared_merge_tree_use_zookeeper_connection_pool = 1"
mk p1 "$POOL" "(k UInt64)" "ORDER BY k"
q1 "INSERT INTO d.p1 $S VALUES (1)"
# ins <k>: inserts k until the INSERT exits with 0 (the exit code, not an empty output: a silent timeout must not pass).
ins() {
    local r rc
    for _ in $(seq 1 60); do
        r=$(timeout 30 "$CH" client --port 9601 -q "INSERT INTO d.p1 $S VALUES ($1)" 2>&1 < /dev/null); rc=$?
        [ $rc = 0 ] && { echo ok; return; }
        sleep 1
    done
    echo "rc=$rc $(echo "$r" | head -1)"
}
cfgchanged() { grep -c "reason: 'Config changed'" $T/s1/server.log; }
mainport() { q1 "SELECT port FROM system.zookeeper_connection WHERE name = 'default'"; }
fwdstate() { cat $T/fwd.state 2>/dev/null || echo "none"; }
setport() {  # setport <from> <to>: exactly one replacement in the config of s1, else FAIL
    local before after
    before=$(grep -c "<port>$1</port></node><session_timeout_ms>" $CFG/server1.xml)
    sed -i "s#<port>$1</port></node><session_timeout_ms>#<port>$2</port></node><session_timeout_ms>#" $CFG/server1.xml
    after=$(grep -c "<port>$2</port></node><session_timeout_ms>" $CFG/server1.xml)
    check "config of s1 switched from $1 to $2" "1|1" "$before|$after"
}
R1=$(q1 "SELECT replica_name FROM system.replicas WHERE database = 'd' AND table = 'p1'")
active_czxid() { q1 "SELECT czxid FROM system.zookeeper WHERE path = '$Z/replicas/$R1' AND name = 'is_active'"; }
check "main session on A at the start" "9681" "$(mainport)"
# 0. An unrelated config change: no session is finalized, the pooled table is not re-activated (is_active is the same node).
C0=$(cfgchanged); A0=$(active_czxid)
sed -i 's#<level>debug</level>#<level>trace</level>#' $CFG/server1.xml; sleep 8
check "unrelated config change: no session finalized with 'Config changed'" "$C0" "$(cfgchanged)"
check "unrelated config change: is_active of the pooled table not created again" "$A0" "$(active_czxid)"
# 1. A -> B while B is down: the new main session cannot be created; the pool and the old main session are finalized.
setport 9681 19181; sleep 15
check "A -> B: sessions finalized with 'Config changed'" "1" "$([ $(cfgchanged) -gt $C0 ] && echo 1 || echo "$C0 -> $(cfgchanged)")"
check "A -> B with B down: the pooled table cannot write" "1" "$(timeout 20 "$CH" client --port 9601 -q "INSERT INTO d.p1 $S VALUES (2)" > /dev/null 2>&1 < /dev/null; [ $? != 0 ] && echo 1 || echo 0)"
# 2. B comes up: the pool and the main session are built from B.
python3 $T/fwd.py $T/fwd.state > /dev/null 2>&1 & FWD=$!
check "B up: pooled table writes again" "ok" "$(ins 3)"
check "B up: the main session works on B" "19181" "$(for _ in $(seq 1 30); do p=$(mainport); [ "$p" = 19181 ] && break; sleep 1; done; echo "$p")"
check "B up: the forwarder carries connections" "1" "$(read a o < $T/fwd.state; [ "$a" -gt 0 ] && [ "$o" -gt 0 ] && echo 1 || fwdstate)"
# 3. Back to A: the pooled sessions on B are finalized, every connection through the forwarder closes.
C1=$(cfgchanged)
setport 19181 9681; sleep 15
check "B -> A: sessions finalized with 'Config changed'" "1" "$([ $(cfgchanged) -gt $C1 ] && echo 1 || echo "$C1 -> $(cfgchanged)")"
check "back to A: pooled table writes" "ok" "$(ins 4)"
check "back to A: the main session on A" "9681" "$(mainport)"
check "back to A: no connection open through B any more" "0" "$(for _ in $(seq 1 30); do read a o < $T/fwd.state; [ "$o" = 0 ] && break; sleep 1; done; echo "$o")"
# 4. B goes away.
check "the forwarder is the process started here" "python3 $T/fwd.py $T/fwd.state" "$(ps -o args= -p $FWD 2>/dev/null)"
kill $FWD 2>/dev/null; for _ in $(seq 1 20); do kill -0 $FWD 2>/dev/null || break; sleep 0.5; done
check "the forwarder stopped" "1" "$(kill -0 $FWD 2>/dev/null && echo 0 || echo 1)"
sleep 10
check "B gone: pooled table still writes (pool on A)" "ok" "$(ins 5)"
check "rows 3, 4, 5 once each (row 2 was not written)" "0|1|1|1" "$(q1 "SELECT countIf(k = 2), countIf(k = 3), countIf(k = 4), countIf(k = 5) FROM d.p1" | tr '\t' '|')"

kc() { timeout 30 "$CH" keeper-client --host 127.0.0.1 --port 9681 -q "$1" 2>&1 < /dev/null; }

echo "== F9-M12/window 1. an unfinished MODIFY plus a later ADD does not block INSERT into a new partition"
mk m12 "$FAST, shared_merge_tree_enable_coordinated_merges = 0, merge_selecting_sleep_ms = 100, finished_mutations_to_keep = 1" "(k UInt64, v String DEFAULT 'old', n UInt64 DEFAULT k)" "PARTITION BY k % 2 ORDER BY k"
q1 "INSERT INTO d.m12 $S VALUES (2, 'old', 2)"
q1 "SYSTEM STOP MERGES d.m12"; q2 "SYSTEM STOP MERGES d.m12"
q1 "ALTER TABLE d.m12 MODIFY COLUMN n UInt32 SETTINGS alter_sync = 0"   # v1, data stage unfinished
q1 "ALTER TABLE d.m12 ADD COLUMN w UInt8 DEFAULT 9 SETTINGS alter_sync = 0"  # v2, pure structure
check "Keeper published v2 while the replicas must stay at v1" "2|1|1" "$(wait_eq 9601 "SELECT version FROM system.zookeeper WHERE path = '$Z' AND name = 'metadata'" 2 30)|$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'")|$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s2' AND name = 'metadata_version'")"
check "M12: INSERT into a new partition succeeds without waiting for the old ALTER" "0" "$(timeout 15 "$CH" client --port 9601 -q "INSERT INTO d.m12 (k) SETTINGS async_insert = 0, insert_deduplication_token = 'f9-m12-new' VALUES (1)" > /dev/null 2>&1 < /dev/null; echo $?)"
check "the new partition has a v1 part outside the ALTER's original partition set" "1" "$(q1 "SELECT countIf(value LIKE '%metadata_version: 1%') FROM system.zookeeper WHERE path = '$Z/parts/1'")"
q1 "SYSTEM START MERGES d.m12"; q2 "SYSTEM START MERGES d.m12"
check "both replicas reach v2" "2|2" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 2 60)|$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s2' AND name = 'metadata_version'" 2 60)"
check "the old and new partitions both convert" "2|3|18|UInt32" "$(wait_eq 9601 "SELECT count() FROM d.m12" 2 60)|$(q1 "SELECT sum(n) FROM d.m12")|$(q1 "SELECT sum(w) FROM d.m12")|$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'm12' AND name = 'n'")"
check "the new partition converts on s2 too" "1|9" "$(wait_eq 9602 "SELECT concat(toString(n), '|', toString(w)) FROM d.m12 WHERE k = 1" "1|9" 60)"

echo "== F9 window 1. a detached v0 part ATTACH-ed after FORGET uses table-wide RENAME/DROP conversions, not the old partition instance"
mk w1 "$FAST, shared_merge_tree_enable_coordinated_merges = 0, merge_selecting_sleep_ms = 100, finished_mutations_to_keep = 10, shared_merge_tree_inactive_replica_cutoff_seconds = 1" "(k UInt64, v String DEFAULT 'old', n UInt64 DEFAULT k, a String DEFAULT 'old-a')" "PARTITION BY k % 2 ORDER BY k"
q1 "INSERT INTO d.w1 $S VALUES (1, 'sentinel', 1, 'old-a')"
q1 "ALTER TABLE d.w1 DETACH PARTITION 1"
stop_pid $T/s2.pid
q1 "ALTER TABLE d.w1 RENAME COLUMN v TO v2 SETTINGS alter_sync = 1, mutations_sync = 1"
q1 "ALTER TABLE d.w1 DROP COLUMN a SETTINGS alter_sync = 1, mutations_sync = 1"
q1 "ALTER TABLE d.w1 ADD COLUMN a Int32 DEFAULT 42 SETTINGS alter_sync = 1, mutations_sync = 1"
q1 "ALTER TABLE d.w1 MODIFY COLUMN n UInt32 SETTINGS alter_sync = 1, mutations_sync = 1"
q1 "ALTER TABLE d.w1 FORGET PARTITION 1"
sleep 8
check "the ALTER history is kept before ATTACH" "1" "$(q1 "SELECT count() >= 2 FROM system.zookeeper WHERE path = '$Z/mutations'")"
q1 "ALTER TABLE d.w1 ATTACH PARTITION 1"
check "the v0 record is really attached into the new partition instance" "1" "$(q1 "SELECT countIf(value LIKE '%metadata_version: 0%') FROM system.zookeeper WHERE path = '$Z/parts/1'")"
check "RENAME and DROP + same-name ADD convert the attached old part" "1|sentinel|42|UInt32" "$(q1 "SELECT count() FROM d.w1")|$(q1 "SELECT v2 FROM d.w1")|$(q1 "SELECT a FROM d.w1")|$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'w1' AND name = 'n'")"
start_server 2 || exit 1
check "the returning replica reads the same converted values" "4|sentinel|42|UInt32" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s2' AND name = 'metadata_version'" 4 60)|$(wait_eq 9602 "SELECT v2 FROM d.w1" sentinel 60)|$(q2 "SELECT a FROM d.w1")|$(q2 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'w1' AND name = 'n'")"

echo "== F9 v4. a part made with v0 is published after this replica advances to v1"
mk w9 "$FAST" "(k UInt64, v String)" "ORDER BY k"
q1 "SYSTEM ENABLE FAILPOINT smt_add_part_sleep_after_add_before_commit"
( timeout 30 "$CH" client --port 9601 -q "INSERT INTO d.w9 SETTINGS async_insert = 0, insert_keeper_max_retries = 0, insert_deduplication_token = 'f9-window1' VALUES (1, 'a')" > $T/f9-w1.out 2>&1 < /dev/null; echo $? > $T/f9-w1.rc ) & WP=$!
sleep 1
q2 "ALTER TABLE d.w9 ADD COLUMN z UInt32 DEFAULT 7 SETTINGS alter_sync = 0"
check "s1 advances while the v0 part is waiting" "1" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 1 15)"
wait $WP
q1 "SYSTEM DISABLE FAILPOINT smt_add_part_sleep_after_add_before_commit"
check "the INSERT succeeds" "0|" "$(cat $T/f9-w1.rc)|$(cat $T/f9-w1.out)"
check "both replicas read it with the new structure" "1	a	7|1	a	7" "$(q1 "SELECT * FROM d.w9")|$(wait_eq 9602 "SELECT * FROM d.w9" "1	a	7" 30)"

echo "== F9 v4. a part made with v0 gets its block number after ADD, RENAME, DROP and MODIFY: reads, merges, a new session"
slow() {  # slow <table> <columns> <expressions> <seconds>: the structure is taken at the start, the part is written at the end
    ( timeout 90 "$CH" client --port 9601 -q "INSERT INTO d.$1 ($2) SELECT $3 FROM numbers($4) WHERE NOT ignore(sleepEachRow(1)) SETTINGS async_insert = 0, max_threads = 1, max_block_size = 100, function_sleep_max_microseconds_per_block = 100000000" > $T/slow-$1.out 2>&1 < /dev/null; echo $? > $T/slow-$1.rc ) & SLOW=$!; sleep 1; }
mk h9 "$FAST, merge_selecting_sleep_ms = 100, shared_merge_tree_enable_coordinated_merges = 0" "(k UInt64, v String, n UInt64, old UInt64)" "ORDER BY k"
q1 "INSERT INTO d.h9 $S VALUES (100, 'a', 1100, 2100)"
slow h9 "k, v, n, old" "number, 'x', number + 1000, number + 2000" 16
q2 "ALTER TABLE d.h9 ADD COLUMN z UInt32 DEFAULT 7 SETTINGS alter_sync = 2"
q2 "ALTER TABLE d.h9 RENAME COLUMN old TO renamed SETTINGS alter_sync = 2"
q2 "ALTER TABLE d.h9 DROP COLUMN v SETTINGS alter_sync = 2"
q2 "ALTER TABLE d.h9 MODIFY COLUMN n UInt32 SETTINGS alter_sync = 2"
check "h9: the ALTERs do not wait for the INSERT" "0" "$(q1 "SELECT count() - 1 FROM d.h9")"
wait $SLOW
check "h9: the INSERT succeeds" "0|" "$(cat $T/slow-h9.rc)|$(cat $T/slow-h9.out)"
H9="SELECT count(), sum(k), sum(n), sum(renamed), sum(z), any(toTypeName(n)) FROM d.h9"; H9R="17	220	17220	34220	119	UInt32"
check "h9: both replicas read the old part" "$H9R|$H9R" "$(q1 "$H9")|$(wait_eq 9602 "$H9" "$H9R" 30)"
q1 "OPTIMIZE TABLE d.h9 FINAL"
check "h9: the same after the merge" "$H9R|$H9R" "$(q1 "$H9")|$(wait_eq 9602 "$H9" "$H9R" 30)"
check "h9: the old column is gone from the part" "0" "$(q1 "SELECT countIf(column IN ('old', 'v')) FROM system.parts_columns WHERE database = 'd' AND table = 'h9' AND active")"

echo "== F9 v4. the ALTER entries a waiting INSERT needs are removed: the INSERT is refused, nothing is left"
mk h10 "$FAST, merge_selecting_sleep_ms = 100, shared_merge_tree_enable_coordinated_merges = 0, finished_mutations_to_keep = 1" "(k UInt64, a UInt64)" "ORDER BY k"
slow h10 "k, a" "number, number" 14
q1 "ALTER TABLE d.h10 RENAME COLUMN a TO b SETTINGS alter_sync = 2"
q1 "ALTER TABLE d.h10 RENAME COLUMN b TO c SETTINGS alter_sync = 2"
q1 "ALTER TABLE d.h10 RENAME COLUMN c TO e SETTINGS alter_sync = 2"
check "h10: two entries are removed" "1" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$Z/mutations'" 1 10)"
check "h10: the history says so" "closed: 2 removed: 2" "$(kc "get '$Z/alter_history'" | tr '\n' ' ' | grep -o 'closed: [0-9]* removed: [0-9]*')"
wait $SLOW
check "h10: refused as too old" "1|1" "$(grep -c ABORTED $T/slow-h10.out)|$(grep -c 'are not kept any more' $T/slow-h10.out)"
check "h10: no row, no lock" "0|0" "$(q1 "SELECT count() FROM d.h10")|$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$Z/block_numbers/all' AND name LIKE 'block-%'")"
check "h10: a new INSERT is accepted" "|1" "$(q1 "INSERT INTO d.h10 $S VALUES (1, 1)")|$(q1 "SELECT count() FROM d.h10")"

echo "== a merge of patches keeps their structure version: a RENAME made after them is still applied on another replica"
mk pmv "$FAST, enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2', max_bytes_to_merge_at_max_space_in_pool = 1" "(id UInt64, a UInt64)" "ORDER BY id"
q1 "INSERT INTO d.pmv $S VALUES (1, 0), (2, 0)"
q1 "UPDATE d.pmv SET a = 11 WHERE id = 1 SETTINGS enable_lightweight_update = 1"
q1 "UPDATE d.pmv SET a = 22 WHERE id = 2 SETTINGS enable_lightweight_update = 1"
kc "create '$Z/block_numbers/all/block-0' ''" >/dev/null   # holds the data stage of the ALTER
q1 "ALTER TABLE d.pmv RENAME COLUMN a TO b SETTINGS alter_sync = 0"
wait_eq 9601 "SELECT count() FROM system.columns WHERE database = 'd' AND table = 'pmv' AND name = 'b'" 1 20 >/dev/null
PMP=$(q1 "SELECT DISTINCT partition_id FROM system.parts WHERE database = 'd' AND table = 'pmv' AND active AND name LIKE 'patch-%'")
q1 "OPTIMIZE TABLE d.pmv PARTITION ID '$PMP' FINAL" | head -c 300
echo "info: patches after OPTIMIZE: $(q1 "SELECT groupArray(name) FROM system.parts WHERE database = 'd' AND table = 'pmv' AND active AND name LIKE 'patch-%'")"
q2 "DETACH TABLE d.pmv"; q2 "ATTACH TABLE d.pmv"
check "pmv: both replicas read the updates by the new name" "11,22|11,22" "$(q1 "SELECT arrayStringConcat(groupArray(toString(b)), ',') FROM (SELECT b FROM d.pmv ORDER BY id)")|$(wait_eq 9602 "SELECT arrayStringConcat(groupArray(toString(b)), ',') FROM (SELECT b FROM d.pmv ORDER BY id)" "11,22" 30)"
kc "rm '$Z/block_numbers/all/block-0'" >/dev/null
check "pmv: the same after the ALTER is done" "1|11,22" "$(wait_eq 9601 "SELECT min(is_done) FROM system.mutations WHERE database = 'd' AND table = 'pmv'" 1 60)|$(q2 "SELECT arrayStringConcat(groupArray(toString(b)), ',') FROM (SELECT b FROM d.pmv ORDER BY id)")"

echo "== F9 window 2. an UPDATE whose replica advances before the publish is computed again with the new structure"
LWS="enable_block_number_column = 1, enable_block_offset_column = 1, patch_parts_version = 'v2'"
mk p9 "$FAST, $LWS" "(id UInt64, c1 UInt64)" "ORDER BY id"
q1 "INSERT INTO d.p9 $S VALUES (1, 1)"
q1 "SYSTEM ENABLE FAILPOINT smt_add_part_sleep_after_add_before_commit"
( timeout 30 "$CH" client --port 9601 -q "UPDATE d.p9 SET c1 = c1 + 1 WHERE 1 SETTINGS enable_lightweight_update = 1, insert_keeper_max_retries = 1" > $T/f9-w2.out 2>&1 < /dev/null; echo $? > $T/f9-w2.rc ) & PP=$!
sleep 1
PD=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z' AND name = 'path_on_disk'"); SP="/$SMT_RUN/${PD%/}"
check "the patch files are not on the disk before the publish" "0" "$(q1 "SELECT count() > 0 FROM system.zookeeper WHERE path = '$SP' AND name LIKE 'patch-%'")"
check "the paused patch is not published yet" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$Z/parts' AND name LIKE 'patch-%'")"
q2 "ALTER TABLE d.p9 ADD COLUMN z UInt32 DEFAULT 9 SETTINGS alter_sync = 0"
check "s1 advances while the v0 patch is waiting" "1" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 1 15)"
wait $PP
q1 "SYSTEM DISABLE FAILPOINT smt_add_part_sleep_after_add_before_commit"
check "the UPDATE succeeds" "0|" "$(cat $T/f9-w2.rc)|$(cat $T/f9-w2.out)"
check "applied once, on both replicas" "2	9|2	9" "$(q1 "SELECT c1, z FROM d.p9 SETTINGS apply_patch_parts = 1")|$(wait_eq 9602 "SELECT c1, z FROM d.p9 SETTINGS apply_patch_parts = 1" "2	9" 30)"
check "one patch on the shared disk, none left of the first attempt" "1" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$SP' AND name LIKE 'patch-%'")"
check "its record has the new structure version" "1" "$(q1 "SELECT countIf(value LIKE '%metadata_version: 1%') FROM system.zookeeper WHERE path IN (SELECT '$Z/parts/' || name FROM system.zookeeper WHERE path = '$Z/parts' AND name LIKE 'patch-%')")"

echo "== F9 M4. an UPDATE with zero Keeper retries is computed again too and leaves no lock"
mk p9z "$FAST, $LWS" "(id UInt64, c1 UInt64)" "ORDER BY id"
q1 "INSERT INTO d.p9z $S VALUES (1, 1)"
q1 "SYSTEM ENABLE FAILPOINT smt_add_part_sleep_after_add_before_commit"
( timeout 30 "$CH" client --port 9601 -q "UPDATE d.p9z SET c1 = c1 + 1 WHERE 1 SETTINGS enable_lightweight_update = 1, insert_keeper_max_retries = 0" > $T/f9-p9z.out 2>&1 < /dev/null; echo $? > $T/f9-p9z.rc ) & PZ=$!
sleep 1
q2 "ALTER TABLE d.p9z ADD COLUMN z UInt32 DEFAULT 5 SETTINGS alter_sync = 0"
wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 1 15 >/dev/null
wait $PZ
q1 "SYSTEM DISABLE FAILPOINT smt_add_part_sleep_after_add_before_commit"
check "p9z: the UPDATE succeeds" "|2" "$(cat $T/f9-p9z.out)|$(q1 "SELECT c1 FROM d.p9z")"
check "p9z: no block lock is left" "0|0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$Z/block_numbers/all' AND name LIKE 'block-%'")|$(q1 "SELECT count() FROM system.zookeeper WHERE path IN (SELECT '$Z/block_numbers/' || name FROM system.zookeeper WHERE path = '$Z/block_numbers' AND name LIKE 'patch-%') AND name LIKE 'block-%'")"
q1 "UPDATE d.p9z SET c1 = c1 + 1 WHERE 1 SETTINGS enable_lightweight_update = 1, insert_keeper_max_retries = 0"
check "p9z: another update succeeds" "3|5" "$(q1 "SELECT c1 FROM d.p9z SETTINGS apply_patch_parts = 1")|$(q1 "SELECT z FROM d.p9z")"

echo "== F9 v4 truncation. an offline replica beyond the cutoff does not hold the ALTER entries"
mk off9 "$FAST, shared_merge_tree_enable_coordinated_merges = 0, merge_selecting_sleep_ms = 100, finished_mutations_to_keep = 1, shared_merge_tree_inactive_replica_cutoff_seconds = 1" "(k UInt64, n UInt64 DEFAULT k)" "ORDER BY k"
q1 "INSERT INTO d.off9 $S VALUES (1, 1)"
stop_pid $T/s2.pid
q1 "ALTER TABLE d.off9 MODIFY COLUMN n UInt32 SETTINGS alter_sync = 1, mutations_sync = 1"
q1 "ALTER TABLE d.off9 MODIFY COLUMN n UInt16 SETTINGS alter_sync = 1, mutations_sync = 1"
q1 "ALTER TABLE d.off9 MODIFY COLUMN n UInt64 SETTINGS alter_sync = 1, mutations_sync = 1"
sleep 8
check "the offline replica is still at v0" "0" "$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s2' AND name = 'metadata_version'")"
check "the finished entries are removed" "1" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$Z/mutations'" 1 30)"
start_server 2 || exit 1
check "the returning replica reaches v3 and reads the round-tripped value" "3|UInt64|1" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s2' AND name = 'metadata_version'" 3 60)|$(wait_eq 9602 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'off9' AND name = 'n'" UInt64 60)|$(q2 "SELECT n FROM d.off9")"

echo "== a replica paused for longer than the cutoff: its old parts, the ALTERs it did not see, a partition created again"
AW="$FAST, shared_merge_tree_enable_coordinated_merges = 0, merge_selecting_sleep_ms = 100, finished_mutations_to_keep = 1, shared_merge_tree_inactive_replica_cutoff_seconds = 1"
mk aw1 "$AW" "(k UInt64, a UInt64)" "ORDER BY k"; ZA1=$Z
q1 "INSERT INTO d.aw1 $S SELECT number, number + 1000 FROM numbers(10)"
mk aw2 "$AW" "(p UInt8, v String)" "PARTITION BY p ORDER BY v"; ZA2=$Z
q1 "INSERT INTO d.aw2 $S VALUES (1, 'old1'), (2, 'old2')"
q2 "INSERT INTO d.aw2 $S VALUES (3, 'old3')"   # a part this replica committed itself
check "s2 has the parts" "10|3" "$(wait_eq 9602 "SELECT count() FROM d.aw1" 10 30)|$(wait_eq 9602 "SELECT count() FROM d.aw2" 3 30)"
AWPID=$(cat $T/s2.pid); kill -STOP $AWPID
check "s2 is inactive" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZA1/replicas/s2' AND name = 'is_active'" 0 60)"
q1 "ALTER TABLE d.aw1 RENAME COLUMN a TO b SETTINGS alter_sync = 1, mutations_sync = 1"
q1 "ALTER TABLE d.aw1 RENAME COLUMN b TO c SETTINGS alter_sync = 1, mutations_sync = 1"
q1 "ALTER TABLE d.aw1 RENAME COLUMN c TO e SETTINGS alter_sync = 1, mutations_sync = 1"
check "the entries s2 did not see are removed" "1" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZA1/mutations'" 1 60)"
for x in 1 3; do q1 "ALTER TABLE d.aw2 DROP PARTITION $x"; done
for x in 1 3; do R=x; for _ in $(seq 1 60); do R=$(q1 "ALTER TABLE d.aw2 FORGET PARTITION $x" 2>&1); [ -z "$R" ] && break; sleep 1; done; check "FORGET PARTITION $x" "" "$R"; done
AWD=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$ZA2' AND name = 'path_on_disk'"); AWD="/$SMT_RUN/${AWD%/}"
check "the old directories are removed" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$AWD' AND match(name, '^[13]_')" 0 90)"
for x in 1 3; do q1 "INSERT INTO d.aw2 $S VALUES ($x, 'new$x')"; done
check "the new parts have the names of the old ones" "1_0_0_0,3_0_0_0" "$(q1 "SELECT arrayStringConcat(groupArray(name), ',') FROM (SELECT name FROM system.parts WHERE database = 'd' AND table = 'aw2' AND active AND partition_id != '2' ORDER BY name)")"
kill -CONT $AWPID
BADR=0; GOODR=0; ERRR=0
for _ in $(seq 1 60); do
    R=$(timeout 20 "$CH" client --port 9602 -q "SELECT sum(e), count() FROM d.aw1" 2>&1 < /dev/null)
    case "$R" in "10045	10") GOODR=$((GOODR + 1)); [ $GOODR -ge 8 ] && break;; *Exception*) ERRR=$((ERRR + 1));; *) BADR=$((BADR + 1)); echo "info: wrong read: $R";; esac
    sleep 0.2
done
echo "info: reads of the returning replica: $GOODR right, $ERRR refused, $BADR wrong"
check "no wrong read, and it reads again" "0|1" "$BADR|$([ $GOODR -ge 8 ] && echo 1 || echo 0)"
check "the partitions created again are read, not the old parts of the same names" "new1,new3,old2" "$(wait_eq 9602 "SELECT arrayStringConcat(groupArray(v), ',') FROM (SELECT v FROM d.aw2 ORDER BY v)" "new1,new3,old2" 60)"
check "writes of the returning replica" "|11" "$(q2 "INSERT INTO d.aw1 $S VALUES (100, 1)")|$(q2 "SELECT count() FROM d.aw1")"

echo "== F9 crash recovery. a pure structure .sql already at v1 is matched to the latest pair, not left falsely at v0"
mk pc9 "$FAST" "(k UInt64, v String)" "ORDER BY k"
q1 "INSERT INTO d.pc9 $S VALUES (1, 'a')"
q1 "ALTER TABLE d.pc9 ADD COLUMN z UInt32 DEFAULT 6 SETTINGS alter_sync = 1"
PC9_LOG_LINES=$(grep -c . $T/s1/server.log)
stop_pid $T/s1.pid
kc "set '$Z/replicas/s1/metadata_version' '0'" >/dev/null
check "replica version reset succeeds" "0" "$?"
start_server 1 || exit 1
check "startup restored the pure-structure version to v1" "1|UInt32|6" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 1 30)|$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'pc9' AND name = 'z'")|$(q1 "SELECT z FROM d.pc9")"
check "the startup comparison really ran" "1" "$([ $(tail -n +$((PC9_LOG_LINES + 1)) $T/s1/server.log | grep 'Resolved the local structure after restart' | grep -c 'd.pc9') -gt 0 ] && echo 1 || echo 0)"

echo "== F9 crash recovery. UInt64 -> UInt32 -> UInt64 cannot skip the unfinished intermediate ALTER on the only online replica"
mk cr9 "$FAST, shared_merge_tree_enable_coordinated_merges = 0, merge_selecting_sleep_ms = 100" "(k UInt64, n UInt64 DEFAULT k)" "ORDER BY k"
q1 "INSERT INTO d.cr9 $S VALUES (1, 1)"
stop_pid $T/s2.pid
q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('block-0', '$Z/block_numbers/all', '')"
q1 "ALTER TABLE d.cr9 MODIFY COLUMN n UInt32 SETTINGS alter_sync = 0"
q1 "ALTER TABLE d.cr9 MODIFY COLUMN n UInt64 SETTINGS alter_sync = 0"
check "public v2, local v1, with v1 held unfinished" "2|1" "$(wait_eq 9601 "SELECT version FROM system.zookeeper WHERE path = '$Z' AND name = 'metadata'" 2 30)|$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'")"
stop_pid $T/s1.pid
kc "set '$Z/replicas/s1/metadata_version' '0'" >/dev/null
check "replica version reset succeeds" "0" "$?"
start_server 1 || exit 1
sleep 3
check "restart stops at the matching unfinished v1, although latest v2 has the v0 type again" "1|UInt32" "$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'")|$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'cr9' AND name = 'n'")"
kc "rm '$Z/block_numbers/all/block-0'" >/dev/null
check "releasing the data stage advances to v2 without skipping work" "2|UInt64|1" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 2 60)|$(wait_eq 9601 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'cr9' AND name = 'n'" UInt64 60)|$(q1 "SELECT n FROM d.cr9")"
start_server 2 || exit 1

echo "== F9 M1. an unrecorded pure-structure v2 is not mislabeled v0 when Keeper is already v3"
mk mid9 "$FAST" "(k UInt64, a Int32 DEFAULT 5)" "ORDER BY k"
q1 "ALTER TABLE d.mid9 DROP COLUMN a SETTINGS alter_sync = 1"                 # v1 has a DROP entry
q1 "ALTER TABLE d.mid9 ADD COLUMN a Int32 DEFAULT 0 SETTINGS alter_sync = 1" # v2 is pure structure and has no entry
check "s1 reached the unrecorded intermediate v2" "2" "$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'")"
MID9_LOG_LINES=$(grep -c . $T/s1/server.log)
stop_pid $T/s1.pid
kc "set '$Z/replicas/s1/metadata_version' '0'" >/dev/null
check "replica version reset succeeds" "0" "$?"
check "M1: the persisted node really is v0 before the restart" "0" "$(kc "get '$Z/replicas/s1/metadata_version'")"
q2 "ALTER TABLE d.mid9 ADD COLUMN z UInt32 DEFAULT 9 SETTINGS alter_sync = 1"  # v3, while s1 is down
start_server 1 || exit 1
check "M1: activation replaces the unproven v2 with reachable v3" "3|Int32|UInt32" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 3 60)|$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'mid9' AND name = 'a'")|$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'mid9' AND name = 'z'")"
check "M1: the replacement is for mid9 in this startup" "1" "$(tail -n +$((MID9_LOG_LINES + 1)) $T/s1/server.log | grep 'Replacing the unproven local structure with reachable version 3' | grep -c 'd.mid9')"
q1 "INSERT INTO d.mid9 (k, a, z) SETTINGS async_insert = 0, insert_deduplication_token = 'f9-mid9' VALUES (1, 77, 9)"
check "M1: the new a keeps its non-default value and the old dropped a is not resurrected" "77|9|0" "$(q1 "SELECT a FROM d.mid9")|$(q1 "SELECT z FROM d.mid9")|$(q1 "SELECT countIf(a = 0) FROM d.mid9")"

echo "== F9 M1. local v0 does NOT match unfinished v1, but matches latest v2: recovery must still stop at v1"
mk rv9 "$FAST, shared_merge_tree_enable_coordinated_merges = 0, merge_selecting_sleep_ms = 100" "(k UInt64, n UInt64 DEFAULT k)" "ORDER BY k"
q1 "INSERT INTO d.rv9 $S VALUES (1, 1)"
stop_pid $T/s1.pid
q2 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('block-0', '$Z/block_numbers/all', '')"
q2 "ALTER TABLE d.rv9 MODIFY COLUMN n UInt32 SETTINGS alter_sync = 0"
q2 "ALTER TABLE d.rv9 MODIFY COLUMN n UInt64 SETTINGS alter_sync = 0"
check "rv9: offline local v0, public v2, v1 held unfinished" "2|0" "$(wait_eq 9602 "SELECT version FROM system.zookeeper WHERE path = '$Z' AND name = 'metadata'" 2 30)|$(q2 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'")"
stop_pid $T/s2.pid
kc "set '$Z/replicas/s1/metadata_version' '0'" >/dev/null
check "rv9: forcing v0 succeeds" "0" "$?"
start_server 1 || exit 1
check "rv9: the mismatched v0 is repaired to v_stop v1, never to same-shaped v2" "1|UInt32" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 1 30)|$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'rv9' AND name = 'n'")"
q1 "INSERT INTO d.rv9 (k, n) SETTINGS async_insert = 0, insert_deduplication_token = 'f9-rv9-stop' VALUES (2, 2)"
check "rv9: writes are allowed after reaching v_stop, before its data stage completes" "2" "$(q1 "SELECT count() FROM d.rv9")"
kc "rm '$Z/block_numbers/all/block-0'" >/dev/null
check "rv9: v2 is reached only after the data stage is released" "2|UInt64" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 2 60)|$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'rv9' AND name = 'n'")"
start_server 2 || exit 1

echo "== F9 M1. L == v_stop < H: a recovered unique online replica can read and write at v_stop without waiting for H"
mk eq9 "$FAST, shared_merge_tree_enable_coordinated_merges = 0, merge_selecting_sleep_ms = 100" "(k UInt64, n UInt64 DEFAULT k)" "ORDER BY k"
q1 "INSERT INTO d.eq9 $S VALUES (1, 1)"
stop_pid $T/s2.pid
q1 "INSERT INTO system.zookeeper (name, path, value) $S VALUES ('block-0', '$Z/block_numbers/all', '')"
q1 "ALTER TABLE d.eq9 MODIFY COLUMN n UInt32 SETTINGS alter_sync = 0"
q1 "ALTER TABLE d.eq9 ADD COLUMN z UInt32 DEFAULT 6 SETTINGS alter_sync = 0"
check "eq9: L=v_stop=1 and H=2" "1|2" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 1 30)|$(q1 "SELECT version FROM system.zookeeper WHERE path = '$Z' AND name = 'metadata'")"
stop_pid $T/s1.pid
kc "set '$Z/replicas/s1/metadata_version' '1'" >/dev/null
check "eq9: Keeper write succeeds and remains at v_stop" "0|1" "$?|$(kc "get '$Z/replicas/s1/metadata_version'")"
start_server 1 || exit 1
q1 "INSERT INTO d.eq9 (k, n) SETTINGS async_insert = 0, insert_deduplication_token = 'f9-eq9-stop' VALUES (2, 2)"
check "eq9: INSERT succeeds at v_stop while v1 is unfinished" "2|UInt32|0" "$(q1 "SELECT count() FROM d.eq9")|$(q1 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'eq9' AND name = 'n'")|$(q1 "SELECT value != '1' FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'")"
kc "rm '$Z/block_numbers/all/block-0'" >/dev/null
check "eq9: H is reached after the release" "2|12" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 2 60)|$(q1 "SELECT sum(z) FROM d.eq9")"
start_server 2 || exit 1

echo "== F9 multi-part INSERT. already committed partitions deduplicate on the same-token retry; no key is lost or repeated"
mk mp9 "$FAST" "(k UInt64, v String)" "PARTITION BY k % 2 ORDER BY k"
MP9SQL="INSERT INTO d.mp9 (k, v) SELECT number, 'x' FROM numbers(100) SETTINGS async_insert = 0, insert_deduplication_token = 'f9-multipart', max_block_size = 7, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 0"
( timeout 60 "$CH" client --port 9601 -q "$MP9SQL" > $T/f9-mp.out 2>&1 < /dev/null; echo $? > $T/f9-mp.rc ) & MP=$!
sleep 0.2
q2 "ALTER TABLE d.mp9 ADD COLUMN z UInt32 DEFAULT 8 SETTINGS alter_sync = 0"
wait $MP
MPRC=$(cat $T/f9-mp.rc)
check "the INSERT of many parts succeeds" "0|0" "$MPRC|$(grep -c . $T/f9-mp.out)"
check "all 100 keys exactly once on both replicas" "100|100|100|8" "$(wait_eq 9601 "SELECT count() FROM d.mp9" 100 60)|$(wait_eq 9602 "SELECT count() FROM d.mp9" 100 60)|$(q1 "SELECT count(DISTINCT k) FROM d.mp9")|$(q1 "SELECT min(z) FROM d.mp9")"

echo "== F9 first registration. an ALTER after strict validation prevents a stale replica registration"
mk rg9 "$FAST" "(k UInt64, v String)" "ORDER BY k"
# mk created both replicas; make a fresh table with only s1, then race s2's registration with an incompatible ADD.
q2 "DROP TABLE d.rg9 SYNC"
q2 "SYSTEM ENABLE FAILPOINT smt_sleep_in_constructor"
( timeout 30 "$CH" client --port 9602 -q "CREATE TABLE d.rg9 UUID '$U' (k UInt64, v String) ENGINE = SharedMergeTree ORDER BY k SETTINGS $FAST" > $T/f9-rg.out 2>&1 < /dev/null; echo $? > $T/f9-rg.rc ) & RP=$!
sleep 1
check "the s2 CREATE is alive at the registration pause before the ALTER" "1|1" "$(kill -0 $RP 2>/dev/null && echo 1 || echo 0)|$(q2 "SELECT count() > 0 FROM system.processes WHERE query LIKE 'CREATE TABLE d.rg9%'")"
q1 "ALTER TABLE d.rg9 ADD COLUMN z UInt32 DEFAULT 4 SETTINGS alter_sync = 0"
wait $RP
q2 "SYSTEM DISABLE FAILPOINT smt_sleep_in_constructor"
check "the stale CREATE fails instead of registering v0" "1" "$(grep -Ec 'INCOMPATIBLE_COLUMNS|METADATA_MISMATCH|ABORTED' $T/f9-rg.out)"
check "no s2 replica node was left behind" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$Z/replicas' AND name = 's2'")"
q2 "CREATE TABLE d.rg9 UUID '$U' (k UInt64, v String, z UInt32 DEFAULT 4) ENGINE = SharedMergeTree ORDER BY k SETTINGS $FAST"
check "registration with the current structure succeeds" "1" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$Z/replicas' AND name = 's2'")"

echo "== F9 stateless 01114. CLEAR COLUMN IN PARTITION changes only that partition, on reads and after a merge"
mk cl9 "$FAST" "(p UInt32, k UInt32, y UInt32, z UInt32)" "PARTITION BY p ORDER BY k"
q1 "INSERT INTO d.cl9 $S VALUES (1, 1, 11, 5), (2, 1, 21, 5)"; q1 "INSERT INTO d.cl9 $S VALUES (2, 2, 22, 5)"
q1 "ALTER TABLE d.cl9 CLEAR COLUMN y IN PARTITION 1 SETTINGS alter_sync = 2, mutations_sync = 2"
check "cl9: only partition 1 is cleared on both replicas" "(1,1,0),(2,1,21),(2,2,22)|(1,1,0),(2,1,21),(2,2,22)" "$(q1 "SELECT p, k, y FROM d.cl9 ORDER BY p, k FORMAT Values")|$(q2 "SELECT p, k, y FROM d.cl9 ORDER BY p, k FORMAT Values")"
q1 "OPTIMIZE TABLE d.cl9 PARTITION 2 FINAL"
check "cl9: the merge of partition 2 keeps its values" "1|(2,1,21),(2,2,22)" "$(q1 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'cl9' AND active AND partition = '2'")|$(q1 "SELECT p, k, y FROM d.cl9 WHERE p = 2 ORDER BY p, k FORMAT Values")"
q1 "INSERT INTO d.cl9 $S VALUES (3, 1, 31, 5)"; q1 "ALTER TABLE d.cl9 CLEAR COLUMN y SETTINGS alter_sync = 2, mutations_sync = 2"
q1 "INSERT INTO d.cl9 $S VALUES (2, 3, 23, 5)"; q1 "ALTER TABLE d.cl9 DROP COLUMN z SETTINGS alter_sync = 2, mutations_sync = 2"
check "cl9: CLEAR of all the partitions, then DROP" "(1,1,0),(2,1,0),(2,2,0),(2,3,23),(3,1,0)" "$(q1 "SELECT * FROM d.cl9 ORDER BY p, k FORMAT Values")"

echo "== F9 review 6. the CLEAR commands of one ALTER keep their own partitions; DROP and RENAME of it are for all"
CLV="SELECT p, k, y FROM d.TT ORDER BY p, k FORMAT Values"
mk cm9 "$FAST, min_bytes_for_wide_part = 0, $LWS" "(p UInt32, k UInt32, y UInt32, z UInt32)" "PARTITION BY p ORDER BY k"
q1 "INSERT INTO d.cm9 $S VALUES (1, 1, 11, 5), (2, 1, 21, 6)"
q1 "SYSTEM STOP MERGES d.cm9"; q2 "SYSTEM STOP MERGES d.cm9"
q1 "UPDATE d.cm9 SET y = y + 100 WHERE 1 SETTINGS enable_lightweight_update = 1"
q1 "ALTER TABLE d.cm9 CLEAR COLUMN y IN PARTITION 1, DROP COLUMN z SETTINGS alter_sync = 0"
check "cm9: both replicas have the structure before the mutation runs" "1|1" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 1 30)|$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s2' AND name = 'metadata_version'" 1 30)"
check "cm9: on the fly only partition 1 is cleared, also over the patch" "(1,1,0),(2,1,121)|(1,1,0),(2,1,121)" "$(q1 "${CLV/TT/cm9}")|$(q2 "${CLV/TT/cm9}")"
q1 "SYSTEM START MERGES d.cm9"; q2 "SYSTEM START MERGES d.cm9"
check "cm9: the mutation finished" "0" "$(wait_eq 9601 "SELECT count() FROM system.mutations WHERE database = 'd' AND table = 'cm9' AND NOT is_done" 0 60)"
q1 "OPTIMIZE TABLE d.cm9 FINAL"
check "cm9: the same after the mutation and a merge" "(1,1,0),(2,1,121)|(1,1,0),(2,1,121)" "$(q1 "${CLV/TT/cm9}")|$(q2 "${CLV/TT/cm9}")"
mk cv0 "$FAST, replicated_max_mutations_in_one_entry = 1" "(p UInt32, k UInt32, y UInt32, z UInt32)" "PARTITION BY p ORDER BY k"
q1 "INSERT INTO d.cv0 $S VALUES (1, 1, 11, 5)"; wait_eq 9602 "SELECT count() FROM d.cv0" 1 30 >/dev/null
q1 "SYSTEM STOP MERGES d.cv0"; q2 "SYSTEM STOP MERGES d.cv0"
q1 "ALTER TABLE d.cv0 UPDATE z = 99 WHERE 1 SETTINGS mutations_sync = 0"; q1 "ALTER TABLE d.cv0 CLEAR COLUMN y SETTINGS alter_sync = 0"
wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 1 30 >/dev/null
check "cv0: a pending CLEAR is read as zero also without the other mutations" "(1,1,0)|(1,1,0)" "$(q1 "SELECT p, k, y FROM d.cv0 FORMAT Values")|$(q1 "SELECT p, k, y FROM d.cv0 SETTINGS apply_patch_parts = 0 FORMAT Values")"
q1 "SYSTEM START MERGES d.cv0"; q2 "SYSTEM START MERGES d.cv0"
R=""; for _ in $(seq 1 200); do V=$(q1 "SELECT y FROM d.cv0"); [ "$V" = 0 ] || R="$R $V"; [ "$(q1 "SELECT count() FROM system.mutations WHERE database = 'd' AND table = 'cv0' AND NOT is_done")" = 0 ] && break; done
check "cv0: no read during the mutations returns the cleared value" "|0,99" "$R|$(q1 "SELECT y, z FROM d.cv0 FORMAT CSV")"
mk ck9 "$FAST" "(p UInt32, k UInt32, y UInt32)" "PARTITION BY p ORDER BY k"
q1 "INSERT INTO d.ck9 $S VALUES (1, 1, 11), (2, 1, 21)"; wait_eq 9602 "SELECT count() FROM d.ck9" 2 30 >/dev/null
q1 "SYSTEM STOP MERGES d.ck9"; q2 "SYSTEM STOP MERGES d.ck9"
q1 "ALTER TABLE d.ck9 CLEAR COLUMN y SETTINGS alter_sync = 0"
check "ck9: the structure version advanced" "1" "$(wait_eq 9601 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 1 30)"
q1 "KILL MUTATION WHERE database = 'd' AND table = 'ck9' SYNC" >/dev/null
q1 "SYSTEM START MERGES d.ck9"; q2 "SYSTEM START MERGES d.ck9"
check "ck9: a killed CLEAR changes nothing, also after a merge" "(1,1,11),(2,1,21)" "$(wait_eq 9601 "${CLV/TT/ck9}" "(1,1,11),(2,1,21)" 20)"
q1 "OPTIMIZE TABLE d.ck9 FINAL"; check "ck9: the values stay after OPTIMIZE" "(1,1,11),(2,1,21)" "$(q1 "${CLV/TT/ck9}")"
mk ca9 "$FAST, finished_mutations_to_keep = 0" "(p UInt32, k UInt32, y UInt32)" "PARTITION BY p ORDER BY k"
q1 "INSERT INTO d.ca9 $S VALUES (1, 1, 77)"; q1 "ALTER TABLE d.ca9 DETACH PARTITION 1"
q1 "ALTER TABLE d.ca9 CLEAR COLUMN y IN PARTITION 1 SETTINGS alter_sync = 2, mutations_sync = 2"
q1 "ALTER TABLE d.ca9 ATTACH PARTITION 1"
check "ca9: a part attached after CLEAR keeps its values" "(1,1,77)|(1,1,77)" "$(q1 "${CLV/TT/ca9}")|$(wait_eq 9602 "${CLV/TT/ca9}" "(1,1,77)" 30)"
q1 "OPTIMIZE TABLE d.ca9 FINAL"; check "ca9: also after a merge" "(1,1,77)" "$(q1 "${CLV/TT/ca9}")"

echo "== F9 review 6. a mutation that touches no rows clones an old-structure part with its structure version"
mk cv9 "$FAST, finished_mutations_to_keep = 0" "(k UInt32, x UInt32, v String)" "PARTITION BY tuple() ORDER BY k"
q1 "INSERT INTO d.cv9 $S VALUES (1, 1, 'sentinel')"; q1 "ALTER TABLE d.cv9 DETACH PARTITION tuple()"
q1 "ALTER TABLE d.cv9 RENAME COLUMN v TO v2 SETTINGS alter_sync = 2, mutations_sync = 2"; q1 "ALTER TABLE d.cv9 ATTACH PARTITION tuple()"
check "cv9: the attached part is read through the RENAME" "sentinel" "$(q1 "SELECT v2 FROM d.cv9")"
q1 "ALTER TABLE d.cv9 UPDATE x = x + 1 WHERE k = 999 SETTINGS mutations_sync = 2"
check "cv9: the clone keeps the structure version and the value" "1|sentinel|sentinel" "$(q1 "SELECT countIf(value LIKE '%metadata_version: 0%') FROM system.zookeeper WHERE path = '$Z/parts/all'")|$(q1 "SELECT v2 FROM d.cv9")|$(wait_eq 9602 "SELECT v2 FROM d.cv9" sentinel 30)"

echo "== F9 review 2. a session lost while another replica ALTERs: the same process restores its structure and writes again"
mk rc9 "$FAST" "(k UInt64, v String)" "ORDER BY k"
q1 "INSERT INTO d.rc9 $S VALUES (1, 'a')"
check "rc9: s1 is registered before the pause" "1" "$(zcount "$Z/replicas/s1' AND name = 'is_active")"
RC9_LINES=$(wc -l < $T/s1/server.log); RC9_PID=$(cat $T/s1.pid)
kill -STOP $RC9_PID
check "rc9: the session of the paused s1 expired" "0" "$(wait_eq 9602 "SELECT count() FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'is_active'" 0 60)"
q2 "ALTER TABLE d.rc9 ADD COLUMN z UInt32 DEFAULT 3 SETTINGS alter_sync = 0"
kill -CONT $RC9_PID
check "rc9: s1 restored v1 without a process restart" "1|UInt32|0" "$(wait_eq 9602 "SELECT value FROM system.zookeeper WHERE path = '$Z/replicas/s1' AND name = 'metadata_version'" 1 90)|$(wait_eq 9601 "SELECT type FROM system.columns WHERE database = 'd' AND table = 'rc9' AND name = 'z'" UInt32 60)|$(wait_eq 9601 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 'rc9'" 0 60)"
check "rc9: it went through the replacement during a reconnect" "1" "$([ $(tail -n +$((RC9_LINES + 1)) $T/s1/server.log | grep 'Replacing the unproven local structure' | grep -c 'd.rc9') -gt 0 ] && echo 1 || echo 0)"
q1 "INSERT INTO d.rc9 (k, v) $S VALUES (2, 'b')"
check "rc9: writable again" "2|6" "$(q1 "SELECT count() FROM d.rc9")|$(q1 "SELECT sum(z) FROM d.rc9")"

echo "== F9 review 2. a Replicated database: the structure applied in the background commits the digest of the database"
q1 "CREATE DATABASE rd ENGINE = Replicated('/$SMT_RUN/rd', 's1', 'r1')"; q2 "CREATE DATABASE rd ENGINE = Replicated('/$SMT_RUN/rd', 's1', 'r2')"
timeout 120 "$CH" client --port 9601 --database rd -q "CREATE TABLE rd.t (k UInt64) ENGINE = SharedMergeTree ORDER BY k" > $T/f9-rd.out 2>&1 < /dev/null
check "rd: the table exists on both replicas" "1|1" "$(q1 "SELECT count() FROM system.tables WHERE database = 'rd' AND name = 't'")|$(wait_eq 9602 "SELECT count() FROM system.tables WHERE database = 'rd' AND name = 't'" 1 60)"
q1 "INSERT INTO rd.t $S VALUES (1)"
rd_digest() { q1 "SELECT value FROM system.zookeeper WHERE path = '/$SMT_RUN/rd/replicas/s1|$1' AND name = 'digest'"; }
RD1=$(rd_digest r1); RD2=$(rd_digest r2)
is_num() { [[ "$1" =~ ^[0-9]+$ ]] && echo 1 || echo 0; }
check "rd: both digests are numbers before the ALTER" "1|1" "$(is_num "$RD1")|$(is_num "$RD2")"
timeout 120 "$CH" client --port 9601 --database rd -q "ALTER TABLE rd.t ADD COLUMN z UInt32 DEFAULT 4 SETTINGS alter_sync = 2" > $T/f9-rd2.out 2>&1 < /dev/null
check "rd: the ALTER succeeds" "0" "$?"
check "rd: the definition in the database has the column" "1" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/rd/metadata' AND name = 't' AND value LIKE '%\`z\` UInt32%'")"
check "rd: both replicas have the column" "UInt32|UInt32" "$(q1 "SELECT type FROM system.columns WHERE database = 'rd' AND table = 't' AND name = 'z'")|$(wait_eq 9602 "SELECT type FROM system.columns WHERE database = 'rd' AND table = 't' AND name = 'z'" UInt32 60)"
check "rd: an ALTER of the structure and the comment together is refused before the table (InterpreterAlterQuery)" "1|0" "$(timeout 60 "$CH" client --port 9601 --database rd -q "ALTER TABLE rd.t MODIFY COMMENT 'x', ADD COLUMN y UInt32" 2>&1 < /dev/null | grep -c QUERY_IS_PROHIBITED)|$(q1 "SELECT count() FROM system.columns WHERE database = 'rd' AND table = 't' AND name = 'y'")"
RD1B=$(rd_digest r1); RD2B=$(rd_digest r2)
check "rd: both digests in Keeper advanced to a new number" "1|1|1|1" "$(is_num "$RD1B")|$(is_num "$RD2B")|$([ "$RD1B" != "$RD1" ] && echo 1 || echo 0)|$([ "$RD2B" != "$RD2" ] && echo 1 || echo 0)"
RD_L1=$(wc -l < $T/s1/server.log); RD_L2=$(wc -l < $T/s2/server.log)
stop_pid $T/s1.pid; stop_pid $T/s2.pid
start_server 1 || exit 1; start_server 2 || exit 1
check "rd: the table is readable after the restart of both" "4|4" "$(wait_eq 9601 "SELECT z FROM rd.t" 4 60)|$(wait_eq 9602 "SELECT z FROM rd.t" 4 60)"
rd_active() { wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/rd/replicas/s1|$1' AND name = 'active'" 1 60; }
rd_log() { tail -n +$(($2 + 1)) $T/$1/server.log | grep -c "$3"; }
check "rd: both replicas of the database are active again" "1|1" "$(rd_active r1)|$(rd_active r2)"
check "rd: this start finished the initialization" "1|1" "$([ $(rd_log s1 $RD_L1 'DDLWorker(rd).*Finishing replica initialization') -gt 0 ] && echo 1 || echo 0)|$([ $(rd_log s2 $RD_L2 'DDLWorker(rd).*Finishing replica initialization') -gt 0 ] && echo 1 || echo 0)"
check "rd: no replica is lost by its digest" "0|0" "$(rd_log s1 $RD_L1 'Replica seems to be lost')|$(rd_log s2 $RD_L2 'Replica seems to be lost')"
check "rd: the digests did not change" "$RD1B|$RD2B" "$(rd_digest r1)|$(rd_digest r2)"
# A new replica of the database creates the table from the definition in Keeper, which must have the column.
R=$(q2 "DROP DATABASE rd SYNC"); check "rd: r2 dropped its database" "0||0" "$?|$R|$(q2 "SELECT count() FROM system.databases WHERE name = 'rd'")"
R=$(q2 "CREATE DATABASE rd ENGINE = Replicated('/$SMT_RUN/rd', 's1', 'r3')"); check "rd: r3 is created and active" "0||1" "$?|$R|$(rd_active r3)"
check "rd: a new replica gets the table with the column" "UInt32|4" "$(wait_eq 9602 "SELECT type FROM system.columns WHERE database = 'rd' AND table = 't' AND name = 'z'" UInt32 60)|$(wait_eq 9602 "SELECT z FROM rd.t" 4 60)"

echo "== F9 review 4. an ALTER in a Replicated database is sent again with the operations of its DDL task when the version of mutations moves"
R1=$(q1 "CREATE DATABASE re ENGINE = Replicated('/$SMT_RUN/re', 's1', 'r1')"); R2=$(q2 "CREATE DATABASE re ENGINE = Replicated('/$SMT_RUN/re', 's1', 'r2')")
check "re: both replicas created" "|" "$R1|$R2"
timeout 60 "$CH" client --port 9601 --database re -q "CREATE TABLE re.t (k UInt64, v UInt64) ENGINE = SharedMergeTree ORDER BY k" > $T/f9-re0.out 2>&1 < /dev/null
check "re: the table is created on both" "0|1" "$?|$(wait_eq 9602 "SELECT count() FROM system.tables WHERE database = 're' AND name = 't'" 1 60)"
REZ=$(q1 "SELECT zookeeper_path FROM system.replicas WHERE database = 're' AND table = 't'")
re_version() { q1 "SELECT version FROM system.zookeeper WHERE path = '$REZ' AND name = 'mutations'"; }
REV=$(re_version)
for _ in $(seq 1 20000); do echo "INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 SELECT 'mutations', '$REZ', '';"; done > $T/f9-re.sql
"$CH" client --port 9602 --queries-file $T/f9-re.sql > $T/f9-reb.out 2>&1 < /dev/null & REB=$!   # Moves the version of `mutations` all the time.
REF=0; for i in $(seq 1 12); do timeout 90 "$CH" client --port 9601 --database re -q "ALTER TABLE re.t ADD COLUMN c$i UInt32 DEFAULT $i SETTINGS distributed_ddl_task_timeout = 60, alter_sync = 1" > $T/f9-re$i.out 2>&1 < /dev/null || { REF=$((REF + 1)); tail -c 300 $T/f9-re$i.out; }; done
check "re: the version was still moving after the last ALTER" "1|1" "$(kill -0 $REB 2>/dev/null && echo 1 || echo 0)|$([ $(re_version) -gt $((REV + 100)) ] && echo 1 || echo 0)"
kill $REB 2>/dev/null; wait $REB 2>/dev/null
check "re: twelve ALTERs finished on every host" "0" "$REF"
check "re: both replicas and the definition have the columns" "12|12|1" "$(q1 "SELECT count() FROM system.columns WHERE database = 're' AND table = 't' AND name LIKE 'c%'")|$(wait_eq 9602 "SELECT count() FROM system.columns WHERE database = 're' AND table = 't' AND name LIKE 'c%'" 12 60)|$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/re/metadata' AND name = 't' AND value LIKE '%c12%'")"

echo "== F9 review 2. a patch publish with an unknown outcome is decided by its memo id"
mk pm9 "$FAST, $LWS, max_bytes_to_merge_at_max_space_in_pool = 1" "(id UInt64, c1 UInt64)" "ORDER BY id"
q1 "INSERT INTO d.pm9 $S VALUES (1, 1)"
memos() { q1 "SELECT count() FROM system.zookeeper WHERE path IN (SELECT '$Z/memo_ids/' || name FROM system.zookeeper WHERE path = '$Z/memo_ids')"; }
patch_objects() { local d; d=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z' AND name = 'path_on_disk'"); q1 "SELECT arraySort(groupArray(name)) FROM system.zookeeper WHERE path = '/$SMT_RUN/${d%/}' AND name LIKE 'patch-%'"; }
patch_locks() { q1 "SELECT count() FROM system.zookeeper WHERE path IN (SELECT '$Z/block_numbers/' || name FROM system.zookeeper WHERE path = '$Z/block_numbers') AND name LIKE 'block-%'"; }
armed() { q1 "SELECT enabled FROM system.fail_points WHERE name = 'smt_commit_write_zk_fail_$1'"; }   # A ONCE failpoint: 0 after it fired.
LWU="SETTINGS enable_lightweight_update = 1"
q1 "UPDATE d.pm9 SET c1 = c1 + 1 WHERE 1 $LWU"
check "pm9: the insert and the patch have one memo id each" "2" "$(memos)"
q1 "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
check "pm9: the failure after the operation is armed" "1" "$(armed after_op)"
R=$(q1 "UPDATE d.pm9 SET c1 = c1 + 1 WHERE 1 $LWU"); RC=$?
check "pm9: applied, response lost: the update succeeds, the failure fired" "0||0" "$RC|$R|$(armed after_op)"
q1 "SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op"
check "pm9: applied once, no lock left" "3|3|0" "$(q1 "SELECT c1 FROM d.pm9 SETTINGS apply_patch_parts = 1")|$(memos)|$(patch_locks)"
PM9_OBJ=$(patch_objects)
q1 "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
check "pm9: the failure before the operation is armed" "1" "$(armed before_op)"
R=$(q1 "UPDATE d.pm9 SET c1 = c1 + 1 WHERE 1 $LWU"); RC=$?
check "pm9: not sent: the update fails, the failure fired" "1|1|0" "$([ $RC != 0 ] && echo 1 || echo 0)|$(echo "$R" | grep -c KEEPER_EXCEPTION)|$(armed before_op)"
q1 "SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op"
check "pm9: nothing applied, no memo id, no object, no lock left" "3|3|$PM9_OBJ|0" "$(q1 "SELECT c1 FROM d.pm9 SETTINGS apply_patch_parts = 1")|$(memos)|$(patch_objects)|$(patch_locks)"
q1 "UPDATE d.pm9 SET c1 = c1 + 1 WHERE 1 $LWU"
check "pm9: the next update succeeds" "4" "$(q1 "SELECT c1 FROM d.pm9 SETTINGS apply_patch_parts = 1")"

check "no LOGICAL_ERROR in the logs" "0" "$(cat $T/s1/server.err.log $T/s2/server.err.log 2>/dev/null | grep -c 'LOGICAL_ERROR\|Logical error')"
echo "PASS=$PASS FAIL=$FAIL"
