#!/bin/bash
# Runs official stateless .sql tests 00001-00100: on s1 every MergeTree table is on the Keeper disk
# (<merge_tree><storage_policy>), s2 is the control with the local disk. Prints per-test status and totals.
set -u
. "$(dirname "$0")/common.sh"
QDIR=/work/ClickHouse-official/tests/queries/0_stateless
OUT=$T/stateless; rm -rf $OUT; mkdir -p $OUT
stop_all; rm -rf $T/keeper $T/s1 $T/s2
setup_env
cp $CFG/server1s.xml $CFG/server1.active.xml
start_keeper
CLICKHOUSE_WATCHDOG_ENABLE=0 "$CH" server --config-file=$CFG/server1s.xml --daemon --pid-file=$T/s1.pid >/dev/null 2>&1
for _ in $(seq 1 240); do alive 9501 && break; sleep 0.5; done
start_server 2 || exit 1

run() {  # port test db -> stdout file
    local port=$1 f=$2 db=$3
    timeout 120 "$CH" client --port $port -q "CREATE DATABASE $db" >/dev/null 2>&1
    timeout 300 "$CH" client --port $port --database $db --multiquery --log_comment "$(basename $f)" \
        --send_logs_level=none < "$f" 2>&1 | sed "s/$db/default/g"
    timeout 120 "$CH" client --port $port -q "DROP DATABASE IF EXISTS $db SYNC" >/dev/null 2>&1
}
P1=0; P2=0; N=0; BOTH=0; ONLY_CTRL=0
LIST=$(ls $QDIR/0[0-2][0-9][0-9][0-9]_*.sql | sort | xargs grep -lE "ENGINE *= *(Replacing|Summing|Aggregating|Collapsing|VersionedCollapsing)?MergeTree" | xargs grep -LE "\btest\.(hits|visits)" | head -${MAX:-200})
for f in $LIST; do
    n=$(basename $f .sql); ref=$QDIR/$n.reference
    [ -f "$ref" ] || continue
    tags=$(head -3 "$f" | grep -i "^-- Tags:" || true)
    if echo "$tags" | grep -qiE "shard|distributed|zookeeper|replica|no-parallel|long|no-object-storage|no-s3-storage|no-random"; then echo "SKIP $n ($tags)"; continue; fi
    grep -qiE "CLICKHOUSE_|ReplicatedMergeTree|remote\(|cluster\(" "$f" && { echo "SKIP $n (env)"; continue; }
    N=$((N+1))
    run 9501 $f t_$N > $OUT/$n.s1; run 9502 $f t_$N > $OUT/$n.s2
    a=0; b=0
    diff -q $OUT/$n.s1 $ref >/dev/null && a=1
    diff -q $OUT/$n.s2 $ref >/dev/null && b=1
    P1=$((P1+a)); P2=$((P2+b))
    if [ $a = 1 ]; then echo "OK   $n"; elif [ $b = 1 ]; then ONLY_CTRL=$((ONLY_CTRL+1)); echo "FAIL $n (control passes)"; diff $OUT/$n.s1 $ref | head -5 > $OUT/$n.diff; else echo "ENV  $n (control fails too)"; fi
done
echo "== tests run: $N; pass on Keeper disk: $P1; pass on control: $P2; fail only on Keeper disk: $ONLY_CTRL"
echo "== store dirs left on Keeper disk (3-char prefix dirs are expected): $(q1 "SELECT count() FROM system.zookeeper WHERE path = '$ROOT/store'")"
stop_all
