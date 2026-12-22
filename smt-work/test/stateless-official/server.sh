#!/bin/bash
# 起、停测试服务器（单机，内嵌 Keeper）。只杀自己 pid 文件里的进程。
# 用法：server.sh start <轮名> | stop | status
#   start 会清空数据目录 $S/var/lib/clickhouse（每轮从空开始），S3 用新前缀 stateless-<轮名>/。
set -u
# 实例目录和端口偏移：默认 /tmp/smt/stateless、+20000；第二个实例用 SL_DIR=/tmp/smt/stateless-b PORT_OFFSET=21000（可和第一个同时跑）
S=${SL_DIR:-/tmp/smt/stateless}
OFF=${PORT_OFFSET:-20000}
TCP=$((9000 + OFF))
E=$S/etc/clickhouse-server
PID=$S/server.pid
export PATH=$S/bin:$PATH

alive() { [ "$(timeout 10 $S/clickhouse client --port $TCP -q 'SELECT 1' 2>/dev/null </dev/null)" = 1 ]; }

stop() {
    [ -f $PID ] || return 0
    local pid; pid=$(cat $PID)
    if [ -n "$pid" ] && ps -o args= -p "$pid" 2>/dev/null | grep -q "$E/config.xml"; then
        kill "$pid"
        for _ in $(seq 1 240); do
            kill -0 "$pid" 2>/dev/null && [ "$(ps -o stat= -p "$pid" | cut -c1)" != Z ] || break
            sleep 0.5
        done
        kill -0 "$pid" 2>/dev/null && [ "$(ps -o stat= -p "$pid" | cut -c1)" != Z ] && kill -9 "$pid"
    fi
    rm -f $PID
}

case "${1:-}" in
start)
    RUN=${2:?轮名}
    stop
    rm -rf $S/var/lib/clickhouse $S/var/log/clickhouse-server $S/tmp/clickhouse
    mkdir -p $S/var/lib/clickhouse/user_files $S/var/lib/clickhouse/format_schemas $S/var/lib/clickhouse/disks $S/var/log/clickhouse-server $S/tmp/clickhouse
    set -a; . /tmp/smt/work/test-config-cloud/s3.env; set +a
    export SMT_S3_ENDPOINT="https://s3.brquant.com:9000/clickhouse-smt-test/stateless-$RUN-$(date +%m%d%H%M)/"
    cd $S/var/lib/clickhouse
    CLICKHOUSE_WATCHDOG_ENABLE=0 nohup setsid $S/clickhouse server --config-file=$E/config.xml --pid-file=$PID \
        > $S/var/log/clickhouse-server/stdout.log 2>&1 < /dev/null &
    for _ in $(seq 1 240); do alive && break; sleep 0.5; done
    alive || { echo "服务没起来，见 $S/var/log/clickhouse-server/"; tail -5 $S/var/log/clickhouse-server/clickhouse-server.err.log; exit 1; }
    echo "服务起来了：pid $(cat $PID)，S3 前缀 stateless-$RUN/"
    ;;
stop) stop ;;
status) alive && echo alive || echo dead ;;
*) echo "用法：$0 start <轮名> | stop | status"; exit 2 ;;
esac
