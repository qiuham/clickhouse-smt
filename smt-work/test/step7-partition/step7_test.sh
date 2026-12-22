#!/bin/bash
# Design step 7 (delete ranges / blocking parts, partition commands, FORGET, empty-partition cleanup, FREEZE) tests.
cd "$(dirname "$0")"; . ./common.sh
setup_env
stop_all
rm -rf $T/s1 $T/s2 $T/keeper
start_keeper; start_server 1 || exit 1; start_server 2 || exit 1
echo "run $SMT_RUN"
kc() { timeout 30 "$CH" keeper-client --host 127.0.0.1 --port 9681 -q "$1" 2>&1 < /dev/null; }
ev() { "$CH" client --port "$1" -q "SELECT value FROM system.events WHERE event = '$2'" 2>/dev/null < /dev/null | awk 'END {print $1+0}'; }
S="SETTINGS async_insert = 0"
FAST="old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, reduce_blocking_parts_sleep_ms = 100, allow_reduce_blocking_parts_task = 1"
NOBG="max_bytes_to_merge_at_max_space_in_pool = 1, merge_selecting_sleep_ms = 300"
n=0
mk() {  # mk <table> <settings> [columns] [extra]
    n=$((n+1)); local u; u=$(printf "88888888-0000-4000-8000-%012d" $n)
    local cols=${3:-"(k UInt64)"} extra=${4:-"PARTITION BY tuple() ORDER BY k"}
    q1 "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"
    q2 "CREATE TABLE d.$1 UUID '$u' $cols ENGINE = SharedMergeTree $extra SETTINGS $2"
    Z="/clickhouse/tables/$u/default"
}
q1 "CREATE DATABASE d ENGINE = Atomic"; q2 "CREATE DATABASE d ENGINE = Atomic"

echo "== 1. DROP PARTITION: a delete range, both replicas stop seeing the partition, the range is reduced"
mk a "$FAST, $NOBG, reduce_blocking_parts_sleep_ms = 10000" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
for i in $(seq 1 6); do q1 "INSERT INTO d.a $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM d.a" 6 >/dev/null
q1 "SYSTEM STOP REDUCE BLOCKING PARTS d.a"; q2 "SYSTEM STOP REDUCE BLOCKING PARTS d.a"
check "drop partition 0" "" "$(q1 "ALTER TABLE d.a DROP PARTITION 0")"
check "range record written" "1" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$Z/parts/0' AND name LIKE '0_0_%999999999%'")"
check "s1 rows" "9" "$(q1 "SELECT sum(k) FROM d.a")"
check "s2 rows" "9" "$(wait_eq 9602 "SELECT sum(k) FROM d.a" 9)"
q1 "SYSTEM START REDUCE BLOCKING PARTS d.a"; q2 "SYSTEM START REDUCE BLOCKING PARTS d.a"
check "the range is reduced" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$Z/parts/0' AND name LIKE '0_0_%999999999%'" 0 40)"
check "HandleBlockingParts counted" "1" "$([ $(ev 9601 SharedMergeTreeHandleBlockingParts) -gt 0 ] && echo 1 || echo 0)"

echo "== 2. TRUNCATE: one multi, works with an empty partition too; all locks released"
mk t "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 3 ORDER BY k"
q1 "INSERT INTO d.t $S VALUES (1)"
q1 "INSERT INTO d.t $S VALUES (3)"
wait_eq 9602 "SELECT count() FROM d.t" 2 >/dev/null
check "truncate" "" "$(q1 "TRUNCATE TABLE d.t")"
check "empty after truncate" "0|0" "$(q1 "SELECT count() FROM d.t")|$(wait_eq 9602 "SELECT count() FROM d.t" 0)"
check "no block locks left" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path IN ('$Z/block_numbers/0', '$Z/block_numbers/1', '$Z/block_numbers/2') AND name LIKE 'block-%'")"

echo "== 3. DROP PART (single part, no fake range)"
mk p "$FAST, $NOBG"
for i in 1 2 3; do q1 "INSERT INTO d.p $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM d.p" 3 >/dev/null
N1=$(q1 "SELECT max(name) FROM system.parts WHERE database = 'd' AND table = 'p' AND active")
check "drop part $N1" "" "$(q1 "ALTER TABLE d.p DROP PART '$N1'")"
check "record gone, no range" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$Z/parts/all' AND name = '$N1'")"
check "rows" "3" "$(q1 "SELECT sum(k) FROM d.p")"
check "no range record" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$Z/parts/all' AND name LIKE '%999999999%'")"

echo "== 4. DETACH PARTITION: the parts move to detached/, the data is not lost"
mk e "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
for i in $(seq 1 6); do q1 "INSERT INTO d.e $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM d.e" 6 >/dev/null
check "detach partition 0" "" "$(q1 "ALTER TABLE d.e DETACH PARTITION 0")"
check "detached dirs exist" "3" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/' || (SELECT value FROM system.zookeeper WHERE path = '$Z' AND name = 'path_on_disk') || 'detached' AND name LIKE '0_%'")"
check "no partition 0" "9" "$(q1 "SELECT sum(k) FROM d.e")"

echo "== 5. FORGET PARTITION"
mk f "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
q1 "INSERT INTO d.f $S VALUES (1)"
q1 "INSERT INTO d.f $S VALUES (2)"
wait_eq 9602 "SELECT count() FROM d.f" 2 >/dev/null
q1 "ALTER TABLE d.f DROP PARTITION 0"
check "local parts of partition 0 gone" "0" "$(wait_eq 9601 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'f' AND partition_id = '0'" 0 30)"
check "partition 0 forgotten" "0" "$(q1 "ALTER TABLE d.f FORGET PARTITION 0" >/dev/null 2>&1; q1 "SELECT count() FROM system.zookeeper WHERE path = '$Z/parts' AND name = '0'")"
check "forgetting a partition with parts fails" "1" "$(q1 "ALTER TABLE d.f FORGET PARTITION 1" 2>&1 | grep -c 'CANNOT_FORGET_PARTITION')"

echo "== 6. deduplication hashes cleared before the range: same token inserts again"
mk h "$FAST, $NOBG" "(k UInt64, v UInt64)"
H="SETTINGS async_insert = 0, insert_deduplication_token = 'tok7'"
q1 "INSERT INTO d.h $H VALUES (1, 10)"
wait_eq 9602 "SELECT count() FROM d.h" 1 >/dev/null
q1 "ALTER TABLE d.h DROP PARTITION tuple()"
q1 "SYSTEM STOP REDUCE BLOCKING PARTS d.h"
check "same token inserts again" "" "$(q1 "INSERT INTO d.h $H VALUES (2, 20)")"
q1 "SYSTEM START REDUCE BLOCKING PARTS d.h"
check "rows" "20" "$(q1 "SELECT sum(v) FROM d.h")"

echo "== 7. a lock that never goes away: the command fails, no range written"
mk l "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
q1 "INSERT INTO d.l $S VALUES (1)"
q1 "INSERT INTO d.l $S VALUES (2)"
q1 "INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 VALUES ('block-0', '$Z/block_numbers/0', '')"
R=$(q1 "ALTER TABLE d.l DROP PARTITION 0 SETTINGS lock_acquire_timeout = 1" 2>&1)
check "times out" "1" "$(echo "$R" | grep -c 'TIMEOUT_EXCEEDED')"
check "no range written" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$Z/parts/0' AND name LIKE '0_0_%999999999%'")"
kc "rm '$Z/block_numbers/0/block-0'" >/dev/null
check "works after the lock is gone" "" "$(q1 "ALTER TABLE d.l DROP PARTITION 0")"

echo "== 9. ATTACH PARTITION: after DETACH the rows come back"
mk g "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
for i in $(seq 1 6); do q1 "INSERT INTO d.g $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM d.g" 6 >/dev/null
q1 "ALTER TABLE d.g DETACH PARTITION 0"
check "gone after detach" "9" "$(wait_eq 9601 "SELECT sum(k) FROM d.g" 9)"
check "attach partition 0" "" "$(q1 "ALTER TABLE d.g ATTACH PARTITION 0")"
check "rows back" "21|21" "$(wait_eq 9601 "SELECT sum(k) FROM d.g" 21 30)|$(wait_eq 9602 "SELECT sum(k) FROM d.g" 21 30)"
check "no detached dir left" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/' || (SELECT value FROM system.zookeeper WHERE path = '$Z' AND name = 'path_on_disk') || 'detached' AND name LIKE '0_%'")"

echo "== 10. MOVE PARTITION TO TABLE: the source partition empties, the target gets the rows"
mk mv1 "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
mk mv2 "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
for i in $(seq 1 6); do q1 "INSERT INTO d.mv1 $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM d.mv1" 6 >/dev/null
check "move partition 0" "" "$(q1 "ALTER TABLE d.mv1 MOVE PARTITION 0 TO TABLE d.mv2")"
check "mv1 lost partition 0" "9" "$(wait_eq 9601 "SELECT sum(k) FROM d.mv1" 9)"
check "mv2 got partition 0" "12" "$(wait_eq 9602 "SELECT sum(k) FROM d.mv2" 12 30)"
check "mv2 rows on s1" "12" "$(wait_eq 9601 "SELECT sum(k) FROM d.mv2" 12 30)"

echo "== 11. REPLACE PARTITION FROM"
mk rp1 "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
mk rp2 "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
q1 "INSERT INTO d.rp1 $S VALUES (1)"
q1 "INSERT INTO d.rp2 $S VALUES (100)"
wait_eq 9602 "SELECT count() FROM d.rp1" 1 >/dev/null
wait_eq 9602 "SELECT count() FROM d.rp2" 1 >/dev/null
check "replace partition 1 from rp1" "" "$(q1 "ALTER TABLE d.rp2 REPLACE PARTITION 1 FROM d.rp1")"
check "rp2 partition 1 replaced" "1" "$(wait_eq 9602 "SELECT sum(k) FROM d.rp2 WHERE k % 2 = 1" 1 30)"
check "rp1 unchanged" "1" "$(q1 "SELECT sum(k) FROM d.rp1")"
R=$(q1 "ALTER TABLE d.rp2 REPLACE PARTITION 0 FROM d.rp1" 2>&1)
check "replace from an empty source fails" "1" "$(echo "$R" | grep -c 'BAD_ARGUMENTS')"
check "allowed with the setting" "" "$(q1 "ALTER TABLE d.rp2 REPLACE PARTITION 0 FROM d.rp1 SETTINGS allow_replace_partition_from_empty_source = 1")"

echo "== 12. ATTACH PARTITION FROM"
mk af1 "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
mk af2 "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
q1 "INSERT INTO d.af1 $S VALUES (2)"
wait_eq 9602 "SELECT count() FROM d.af1" 1 >/dev/null
check "attach partition 0 from af1" "" "$(q1 "ALTER TABLE d.af2 ATTACH PARTITION 0 FROM d.af1")"
check "af2 got it" "2" "$(wait_eq 9602 "SELECT sum(k) FROM d.af2" 2 30)"
check "af1 unchanged" "2" "$(q1 "SELECT sum(k) FROM d.af1")"

echo "== 13. connection loss during a partition command: no partial range, the table recovers"
mk d "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
q1 "INSERT INTO d.d $S VALUES (1)"
q1 "INSERT INTO d.d $S VALUES (2)"
wait_eq 9602 "SELECT count() FROM d.d" 2 >/dev/null
q1 "INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 VALUES ('block-0', '$Z/block_numbers/0', '')"
KP=$(cat $T/keeper.pid); kill -STOP "$KP"
( R=$(timeout 30 "$CH" client --port 9601 -q "ALTER TABLE d.d DROP PARTITION 0 SETTINGS lock_acquire_timeout = 30" 2>&1); echo "$R" > $T/drop.d ) &
sleep 3
kill -9 "$KP"; rm -f $T/keeper.pid
wait
R=$(cat $T/drop.d)
echo "info: drop during the loss: $(echo "$R" | head -c 160)"
check "the drop failed cleanly" "1" "$(echo "$R" | grep -c 'Exception')"
start_keeper
check "s1 reconnects" "0" "$(wait_eq 9601 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 'd'" 0 90)"
check "s2 reconnects" "0" "$(wait_eq 9602 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 'd'" 0 90)"
check "no partial range" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$Z/parts/0' AND name LIKE '0_0_%999999999%'")"
check "rows intact" "3" "$(wait_eq 9602 "SELECT sum(k) FROM d.d" 3 60)"
kc "rm '$Z/block_numbers/0/block-0'" >/dev/null
check "drop works after recovery" "" "$(q1 "ALTER TABLE d.d DROP PARTITION 0")"

# A directory of the shared tree: has <table zk path> <sub dir or ''> <name>
shared_has() {
    local pd; pd=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$1' AND name = 'path_on_disk'"); pd=${pd%/}
    local dir="/$SMT_RUN/$pd"; [ -n "$2" ] && dir="$dir/$2"
    q1 "SELECT count() FROM system.zookeeper WHERE path = '$dir' AND name = '$3'"
}
log_count() { cat $T/s1/server.log $T/s2/server.log | grep -c "$1"; }

echo "== 14. (review 1) a lost answer of a partition command: resent, committed, or unknown"
mk u "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 3 ORDER BY k"
for i in 1 2 3 4 5 6; do q1 "INSERT INTO d.u $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM d.u" 6 >/dev/null
N0=$(log_count "decided: not committed"); C0=$(log_count "decided: committed")
q1 "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_before_op"
check "lost before the commit: the same request again, it succeeds" "" "$(q1 "ALTER TABLE d.u DROP PARTITION 0")"
q1 "SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_before_op"
check "decided not committed, resent" "1|12" "$([ $(log_count "decided: not committed") -gt $N0 ] && echo 1 || echo 0)|$(wait_eq 9601 "SELECT sum(k) FROM d.u" 12 20)"
q1 "SYSTEM STOP REDUCE BLOCKING PARTS d.u"; q2 "SYSTEM STOP REDUCE BLOCKING PARTS d.u"
q1 "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
check "lost after the commit: the range proves it, success" "" "$(q1 "ALTER TABLE d.u DROP PARTITION 1")"
q1 "SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op"
check "decided committed, applied once" "1|7" "$([ $(log_count "decided: committed") -gt $C0 ] && echo 1 || echo 0)|$(wait_eq 9601 "SELECT sum(k) FROM d.u" 7 20)"
q1 "SYSTEM START REDUCE BLOCKING PARTS d.u"; q2 "SYSTEM START REDUCE BLOCKING PARTS d.u"
P=$(q1 "SELECT name FROM system.parts WHERE database = 'd' AND table = 'u' AND active LIMIT 1")
q1 "SYSTEM ENABLE FAILPOINT smt_commit_write_zk_fail_after_op"
R=$(q1 "ALTER TABLE d.u DROP PART '$P'" 2>&1)
q1 "SYSTEM DISABLE FAILPOINT smt_commit_write_zk_fail_after_op"
check "DROP PART lost after the commit: nothing proves it, UNKNOWN" "1" "$(echo "$R" | grep -c 'UNKNOWN_STATUS_OF_TRANSACTION')"
check "and it was in fact applied (kept, not undone)" "0" "$(wait_eq 9601 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'u' AND active AND name = '$P'" 0 20)"

echo "== 15. (review 1) MOVE and REPLACE on a replica that has not loaded the source parts"
mk ma "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
mk mb "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
mk mc "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
q2 "SYSTEM STOP VIRTUAL PARTS UPDATE d.ma"
for i in 2 4 6 8; do q1 "INSERT INTO d.ma $S VALUES ($i)"; done
check "s2 has not loaded them" "0" "$(q2 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'ma' AND active")"
check "REPLACE on s2 from the unloaded source" "" "$(q2 "ALTER TABLE d.mc REPLACE PARTITION 0 FROM d.ma SETTINGS allow_replace_partition_from_empty_source = 1")"
check "MOVE on s2 from the unloaded source" "" "$(q2 "ALTER TABLE d.ma MOVE PARTITION 0 TO TABLE d.mb")"
q2 "SYSTEM START VIRTUAL PARTS UPDATE d.ma"
check "mb has the rows on both (target directories exist)" "20|20" "$(wait_eq 9601 "SELECT sum(k) FROM d.mb" 20 30)|$(wait_eq 9602 "SELECT sum(k) FROM d.mb" 20 30)"
check "mc has the rows on both" "20|20" "$(wait_eq 9601 "SELECT sum(k) FROM d.mc" 20 30)|$(wait_eq 9602 "SELECT sum(k) FROM d.mc" 20 30)"
check "ma lost them" "0|0" "$(wait_eq 9601 "SELECT count() FROM d.ma" 0 30)|$(wait_eq 9602 "SELECT count() FROM d.ma" 0 30)"

echo "== 16. (review 1) two replicas ATTACH the same detached directory at once (02443): attached once"
mk at "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
for i in 2 4 6; do q1 "INSERT INTO d.at $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM d.at" 3 >/dev/null
q1 "ALTER TABLE d.at DETACH PARTITION 0"
wait_eq 9602 "SELECT count() FROM d.at" 0 >/dev/null
( q1 "ALTER TABLE d.at ATTACH PARTITION 0" > $T/at.1 2>&1 ) & ( q2 "ALTER TABLE d.at ATTACH PARTITION 0" > $T/at.2 2>&1 ) & wait
echo "info: attach s1: $(head -c 120 $T/at.1) | s2: $(head -c 120 $T/at.2)"
check "rows once on both" "12|12" "$(wait_eq 9601 "SELECT sum(k) FROM d.at" 12 30)|$(wait_eq 9602 "SELECT sum(k) FROM d.at" 12 30)"
check "three parts, no duplicate" "3" "$(q1 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'at' AND active")"
check "detached/ consumed" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/' || (SELECT value FROM system.zookeeper WHERE path = '$Z' AND name = 'path_on_disk') || 'detached'")"

echo "== 17. (review 1) DETACH onto a name that is in detached/ already: the second gets _try1"
mk dc "$FAST, $NOBG"; ZDC=$Z
q1 "INSERT INTO d.dc $S VALUES (1)"
wait_eq 9602 "SELECT count() FROM d.dc" 1 >/dev/null
q1 "ALTER TABLE d.dc DETACH PARTITION tuple()"
check "the detached all_0_0_0" "1" "$(shared_has $ZDC detached all_0_0_0)"
check "its old directory is removed (parts killer)" "0" "$(for _ in $(seq 1 120); do D=$(shared_has $ZDC '' all_0_0_0); [ "$D" = 0 ] && break; sleep 1; done; echo $D)"
check "forget the partition (block numbers start again)" "" "$(q1 "ALTER TABLE d.dc FORGET PARTITION tuple()")"
q1 "INSERT INTO d.dc $S VALUES (2)"
check "a new all_0_0_0" "all_0_0_0" "$(q1 "SELECT name FROM system.parts WHERE database = 'd' AND table = 'dc' AND active")"
check "detach it again" "" "$(q1 "ALTER TABLE d.dc DETACH PARTITION tuple()")"
check "both kept: all_0_0_0 and all_0_0_0_try1" "1|1" "$(shared_has $ZDC detached all_0_0_0)|$(shared_has $ZDC detached all_0_0_0_try1)"

echo "== 18. (review 1) MOVE while inserts go on: no returned write is lost, none is moved twice"
mk wa "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
mk wb "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
for i in $(seq 1 20); do q1 "INSERT INTO d.wa $S VALUES ($((i * 2)))"; done
( E=0; for i in $(seq 21 80); do R=$(timeout 30 "$CH" client --port 9602 -q "INSERT INTO d.wa $S VALUES ($((i * 2)))" 2>&1 < /dev/null); [ -n "$R" ] && E=$((E+1)); done; echo $E > $T/wa.err ) &
sleep 1
check "move while writing" "" "$(q1 "ALTER TABLE d.wa MOVE PARTITION 0 TO TABLE d.wb")"
wait
check "all writes returned ok" "0" "$(cat $T/wa.err)"
check "every row once in wa + wb" "80|6480" "$(q1 "SYSTEM SYNC REPLICA d.wa" >/dev/null; q1 "SYSTEM SYNC REPLICA d.wb" >/dev/null; q1 "SELECT (SELECT count() FROM d.wa) + (SELECT count() FROM d.wb)")|$(q1 "SELECT (SELECT sum(k) FROM d.wa) + (SELECT sum(k) FROM d.wb)")"

echo "== 19. (review 1) the target block number has an old directory in the shared tree: another number is taken"
mk ca "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
mk cb "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"; ZCB=$Z
q1 "INSERT INTO d.cb $S VALUES (100)"
wait_eq 9602 "SELECT count() FROM d.cb" 1 >/dev/null
q1 "ALTER TABLE d.cb DROP PARTITION 0"
# FORGET waits until no replica keeps a local (outdated) part of it (as MergeTreeData checks); the directory of the shared
# tree goes later, with the parts killer (every 30 s by default).
check "forget partition 0 of cb" "" "$(for _ in $(seq 1 30); do R=$(q1 "ALTER TABLE d.cb FORGET PARTITION 0" 2>&1); [ -z "$R" ] && break; sleep 1; done; echo "$R")"
OLD=$(shared_has $ZCB '' 0_0_0_0)
echo "info: old directory 0_0_0_0 still in the shared tree at the MOVE: $OLD"
q1 "INSERT INTO d.ca $S VALUES (2)"
check "move into cb" "" "$(q1 "ALTER TABLE d.ca MOVE PARTITION 0 TO TABLE d.cb")"
check "rows" "2" "$(wait_eq 9602 "SELECT sum(k) FROM d.cb" 2 30)"
if [ "$OLD" = 1 ]; then
    check "the moved part did not take 0_0_0_0 (its old directory was there)" "1" "$(q1 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'cb' AND active AND name != '0_0_0_0'")"
fi

echo "== 20. (review 1) FREEZE WITH NAME on both replicas at once; UNFREEZE one leaves the data and the other"
mk fz "$FAST, $NOBG"; ZFZ=$Z
q1 "INSERT INTO d.fz $S VALUES (7)"
wait_eq 9602 "SELECT count() FROM d.fz" 1 >/dev/null
( q1 "ALTER TABLE d.fz FREEZE WITH NAME 'w1'" > $T/fz.1 2>&1 ) & ( q2 "ALTER TABLE d.fz FREEZE WITH NAME 'w2'" > $T/fz.2 2>&1 ) & wait
check "both freezes succeed" "|" "$(cat $T/fz.1)|$(cat $T/fz.2)"
check "unfreeze w1" "" "$(q1 "ALTER TABLE d.fz UNFREEZE WITH NAME 'w1'")"
PDZ=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$ZFZ' AND name = 'path_on_disk'"); PDZ=${PDZ%/}
check "w1 has no part any more, w2 keeps its part" "0|1" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/shadow/w1/$PDZ'")|$(q1 "SELECT count() FROM system.zookeeper WHERE path = '/$SMT_RUN/shadow/w2/$PDZ'")"
check "the table still reads its objects" "7|7" "$(q1 "SELECT sum(k) FROM d.fz SETTINGS enable_filesystem_cache = 0")|$(q2 "SELECT sum(k) FROM d.fz SETTINGS enable_filesystem_cache = 0")"

echo "== 21. (agy review) a drop range not reduced yet: its parts never come back through MOVE, DETACH or REPLACE"
mk ra "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"; ZRA=$Z
mk rb "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
for i in 2 4; do q1 "INSERT INTO d.ra $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM d.ra" 2 >/dev/null
q1 "SYSTEM STOP REDUCE BLOCKING PARTS d.ra"; q2 "SYSTEM STOP REDUCE BLOCKING PARTS d.ra"
q1 "ALTER TABLE d.ra DROP PARTITION 0"
check "the dropped records are still in Keeper under the range" "2" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZRA/parts/0' AND name NOT LIKE '%999999999%'")"
q1 "INSERT INTO d.ra $S VALUES (100)"
check "MOVE takes only the new part" "" "$(q1 "ALTER TABLE d.ra MOVE PARTITION 0 TO TABLE d.rb")"
check "rb has 100 only" "100|1" "$(wait_eq 9601 "SELECT sum(k) FROM d.rb" 100 30)|$(q1 "SELECT count() FROM d.rb")"
q1 "SYSTEM START REDUCE BLOCKING PARTS d.ra"; q2 "SYSTEM START REDUCE BLOCKING PARTS d.ra"

echo "== 22. (agy review) FORGET with a lock left in the range: it fails at once, it does not hang"
mk fh "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"; ZFH=$Z
q1 "INSERT INTO d.fh $S VALUES (2)"
q1 "ALTER TABLE d.fh DROP PARTITION 0"
q1 "INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 VALUES ('block-0', '$ZFH/block_numbers/0', '')"
T0=$(date +%s); R=$(q1 "ALTER TABLE d.fh FORGET PARTITION 0" 60); T1=$(date +%s)
check "refused (CANNOT_FORGET_PARTITION) within 30 s" "1|1" "$(echo "$R" | grep -c CANNOT_FORGET_PARTITION)|$([ $((T1 - T0)) -le 30 ] && echo 1 || echo $((T1 - T0)))"
kc "rm '$ZFH/block_numbers/0/block-0'" >/dev/null

echo "== 23. (agy review) PARTITION ALL: DETACH, ATTACH, ATTACH FROM, DROP"
mk pa "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 3 ORDER BY k"
mk pb "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 3 ORDER BY k"
for i in 1 2 3 4 5 6; do q1 "INSERT INTO d.pa $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM d.pa" 6 >/dev/null
check "detach partition all" "0" "$(q1 "ALTER TABLE d.pa DETACH PARTITION ALL"; wait_eq 9601 "SELECT count() FROM d.pa" 0 30)"
check "attach partition all" "21|21" "$(q1 "ALTER TABLE d.pa ATTACH PARTITION ALL"; wait_eq 9601 "SELECT sum(k) FROM d.pa" 21 30)|$(wait_eq 9602 "SELECT sum(k) FROM d.pa" 21 30)"
check "attach partition all from" "21" "$(q1 "ALTER TABLE d.pb ATTACH PARTITION ALL FROM d.pa"; wait_eq 9602 "SELECT sum(k) FROM d.pb" 21 30)"
check "drop partition all" "0|0" "$(q1 "ALTER TABLE d.pa DROP PARTITION ALL"; wait_eq 9601 "SELECT count() FROM d.pa" 0 30)|$(wait_eq 9602 "SELECT count() FROM d.pa" 0 30)"
check "REPLACE PARTITION ALL refused" "1" "$(q1 "ALTER TABLE d.pb REPLACE PARTITION ALL FROM d.pa" 2>&1 | grep -c SUPPORT_IS_DISABLED)"

echo "== 24. (agy review) ATTACH FROM an empty source does nothing; ATTACH PART of a missing directory fails; TRUNCATE of an empty table"
mk ea "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
mk eb "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
check "attach from an empty source" "" "$(q1 "ALTER TABLE d.eb ATTACH PARTITION 0 FROM d.ea")"
check "attach part missing" "1" "$(q1 "ALTER TABLE d.eb ATTACH PART '0_5_5_0'" 2>&1 | grep -c NO_SUCH_DATA_PART)"
check "truncate an empty table" "" "$(q1 "TRUNCATE TABLE d.ea")"

echo "== 25. (agy review) MOVE/REPLACE between tables of another structure are refused; the target gets its own metadata version"
mk sa "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
mk sb "$FAST, $NOBG" "(k UInt64, v String)" "PARTITION BY k % 2 ORDER BY k"
q1 "INSERT INTO d.sa $S VALUES (2)"
check "move into another structure refused" "1" "$(q1 "ALTER TABLE d.sa MOVE PARTITION 0 TO TABLE d.sb" 2>&1 | grep -cE 'INCOMPATIBLE|structure|columns')"
check "replace from another structure refused" "1" "$(q1 "ALTER TABLE d.sb REPLACE PARTITION 0 FROM d.sa" 2>&1 | grep -cE 'INCOMPATIBLE|structure|columns')"

echo "== 26. (agy review) MOVE clears the hashes: the same token inserts into the source again"
mk ha "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
mk hb "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
q1 "INSERT INTO d.ha SETTINGS async_insert = 0, insert_deduplication_token = 'mv' VALUES (2)"
q1 "ALTER TABLE d.ha MOVE PARTITION 0 TO TABLE d.hb"
check "same token after MOVE" "1" "$(q1 "INSERT INTO d.ha SETTINGS async_insert = 0, insert_deduplication_token = 'mv' VALUES (2)"; wait_eq 9601 "SELECT count() FROM d.ha" 1 20)"

echo "== 27. (agy review) a part locked by a merge: DROP PART is refused with PART_IS_TEMPORARILY_LOCKED"
mk lp "merge_selecting_sleep_ms = 300, shared_merge_tree_enable_coordinated_merges = 0, max_bytes_to_merge_at_max_space_in_pool = 1"
q1 "INSERT INTO d.lp $S VALUES (1)"; q1 "INSERT INTO d.lp $S VALUES (2)"
wait_eq 9602 "SELECT count() FROM d.lp" 2 >/dev/null
q1 "SYSTEM ENABLE FAILPOINT smt_merge_task_sleep_in_prepare"
( q1 "OPTIMIZE TABLE d.lp FINAL" > /dev/null 2>&1 ) &
sleep 1.5
check "drop part of a locked source" "1" "$(q1 "ALTER TABLE d.lp DROP PART 'all_0_0_0'" 2>&1 | grep -c PART_IS_TEMPORARILY_LOCKED)"
wait
q1 "SYSTEM DISABLE FAILPOINT smt_merge_task_sleep_in_prepare"

echo "== 28. (agy review) a readonly replica refuses partition commands"
mk ro "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"
q1 "INSERT INTO d.ro $S VALUES (2)"
KP=$(cat $T/keeper.pid); kill -STOP "$KP"
check "s1 readonly" "1" "$(wait_eq 9601 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 'ro'" 1 30)"
check "DROP PARTITION refused (readonly)" "1" "$(q1 "ALTER TABLE d.ro DROP PARTITION 0" 2>&1 | grep -c TABLE_IS_READ_ONLY)"
check "DROP PARTITION ALL refused (readonly, before allPartitions)" "1" "$(q1 "ALTER TABLE d.ro DROP PARTITION ALL" 2>&1 | grep -c TABLE_IS_READ_ONLY)"
kill -CONT "$KP"
check "back" "0" "$(wait_eq 9601 "SELECT is_readonly FROM system.replicas WHERE database = 'd' AND table = 'ro'" 0 90)"

echo "== 29. (agy/openai review 2) ATTACH PARTITION ALL ignores broken_/ignored_/deleting_/… dirs and _tryN leftovers"
mk ab "$FAST, $NOBG" "(k UInt64)" "PARTITION BY tuple() ORDER BY k"
q1 "INSERT INTO d.ab $S VALUES (7)"
wait_eq 9602 "SELECT count() FROM d.ab" 1 >/dev/null
q1 "ALTER TABLE d.ab DETACH PARTITION tuple()"
PD=$(q1 "SELECT value FROM system.zookeeper WHERE path = '$Z' AND name = 'path_on_disk'")
DET="/$SMT_RUN/$PD/detached"
q1 "INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 VALUES ('broken_all_0_0_0', '$DET', ''), ('ignored_all_0_0_0', '$DET', ''), ('deleting_all_0_0_0', '$DET', ''), ('all_0_0_0_try1', '$DET', '')"
check "attach partition all: the plain part comes back, prefixed/_try dirs are ignored" "1|0" \
  "$(q1 "ALTER TABLE d.ab ATTACH PARTITION ALL"; wait_eq 9601 "SELECT count() FROM d.ab" 1 20)|$(q1 "SELECT count() FROM system.parts WHERE database = 'd' AND table = 'ab' AND active AND partition_id != 'all'")"
check "the prefixed dirs are not consumed" "1|1|1|1" \
  "$(shared_has $Z detached broken_all_0_0_0)|$(shared_has $Z detached ignored_all_0_0_0)|$(shared_has $Z detached deleting_all_0_0_0)|$(shared_has $Z detached all_0_0_0_try1)"

echo "== 30. (agy review 4) a covered intention that appears in the range is reduced before the range goes"
mk rr "$FAST, $NOBG" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"; ZRR=$Z
for i in 2 4; do q1 "INSERT INTO d.rr $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM d.rr" 2 >/dev/null
q1 "SYSTEM STOP REDUCE BLOCKING PARTS d.rr"; q2 "SYSTEM STOP REDUCE BLOCKING PARTS d.rr"
q1 "ALTER TABLE d.rr DROP PARTITION 0"
check "the range and the covered parts are in Keeper" "3" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZRR/parts/0'")"
q1 "INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 VALUES ('intention-0_0_1_1', '$ZRR/parts/0', '')"
check "a covered intention appeared in the range" "4" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZRR/parts/0'")"
q1 "SYSTEM START REDUCE BLOCKING PARTS d.rr"; q2 "SYSTEM START REDUCE BLOCKING PARTS d.rr"
check "the intention and the parts are reduced first, then the range: nothing left" "0" "$(wait_eq 9601 "SELECT count() FROM system.zookeeper WHERE path = '$ZRR/parts/0'" 0 40)"

echo "== 31. (agy deviation L4) a coordinated merge does not claim parts covered by a drop range"
COORD="shared_merge_tree_merge_coordinator_election_check_period_ms = 1000, shared_merge_tree_merge_coordinator_fetch_fresh_metadata_period_ms = 1000, shared_merge_tree_merge_coordinator_max_period_ms = 500, shared_merge_tree_merge_worker_regular_timeout_ms = 1000, merge_selecting_sleep_ms = 300"
# Trivial selector (merges 10 parts at once): the default simple selector does not merge a few tiny parts (as step 6 notes);
# partition 1 gets 12 parts.
mk mr "$FAST, $COORD, merge_selector_algorithm = 'Trivial'" "(k UInt64)" "PARTITION BY k % 2 ORDER BY k"; ZMR=$Z
q1 "SYSTEM STOP MERGES d.mr"; q2 "SYSTEM STOP MERGES d.mr"
for i in 2 4 6 1 3 5 7 9 11 13 15 17 19 21 23; do q1 "INSERT INTO d.mr $S VALUES ($i)"; done
wait_eq 9602 "SELECT count() FROM d.mr" 15 >/dev/null
q1 "SYSTEM STOP REDUCE BLOCKING PARTS d.mr"; q2 "SYSTEM STOP REDUCE BLOCKING PARTS d.mr"
q1 "ALTER TABLE d.mr DROP PARTITION 0"
q1 "SYSTEM START MERGES d.mr"; q2 "SYSTEM START MERGES d.mr"
check "the dropped parts stay under the range" "3" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZMR/parts/0' AND name NOT LIKE '%999999999%'")"
check "partition 1 is merged by the coordinated merge (method B is active)" "1" "$(wait_eq 9601 "SELECT count() > 0 FROM system.parts WHERE database = 'd' AND table = 'mr' AND partition_id = '1' AND active AND level > 0" 1 40)"
check "no intention over the dropped parts (the coordinator and the worker refuse them)" "0" "$(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ZMR/parts/0' AND name LIKE 'intention-%'")"
q1 "SYSTEM START REDUCE BLOCKING PARTS d.mr"; q2 "SYSTEM START REDUCE BLOCKING PARTS d.mr"

echo "== 8. FREEZE: base-class, shadow/ on the shared tree; two replicas without WITH NAME collide"
mk z "$FAST, $NOBG"
q1 "INSERT INTO d.z $S VALUES (42)"
wait_eq 9602 "SELECT count() FROM d.z" 1 >/dev/null
check "freeze without name on s1" "" "$(q1 "ALTER TABLE d.z FREEZE")"
# The number comes from the local shadow/increment.txt of each server (every FREEZE counts, with a name too).
check "shadow dir exists" "1" "$(q1 "SELECT count() > 0 FROM system.zookeeper WHERE path = '/$SMT_RUN/shadow' AND match(name, '^[0-9]+$')")"
R2=$(q2 "ALTER TABLE d.z FREEZE" 2>&1)
check "second replica without WITH NAME hits the shared shadow/1" "1" "$(echo "$R2" | grep -c 'EXISTS')"
check "rows still there" "42" "$(q1 "SELECT sum(k) FROM d.z")"
check "unfreeze" "" "$(q1 "ALTER TABLE d.z UNFREEZE WITH NAME '1'")"

echo "info: LOGICAL_ERROR in logs: $(cat $T/s1/server.err.log $T/s2/server.err.log | grep -c LOGICAL_ERROR)"
echo "PASS=$PASS FAIL=$FAIL"
