# Shared helpers for the step-1 disk tests. Ports: Keeper 9581, servers 9501/9502. Kills only its own PIDs.
T=/work/test-official
CFG=$T/cfg
CH=${CH:-/work/build-official/programs/clickhouse}
q1() { timeout "${2:-120}" "$CH" client --port 9501 -q "$1" 2>&1 < /dev/null; }
q2() { timeout "${2:-120}" "$CH" client --port 9502 -q "$1" 2>&1 < /dev/null; }
alive() { [ "$(timeout 10 "$CH" client --port "$1" -q "SELECT count() > 0 FROM system.zookeeper WHERE path = '/'" 2>/dev/null < /dev/null)" = 1 ]; }
start_keeper() {
    mkdir -p $T/keeper
    "$CH" keeper --config-file=$CFG/keeper.xml --daemon --pid-file=$T/keeper.pid >/dev/null 2>&1
    sleep 2
}
start_server() {  # $1 = 1|2
    mkdir -p $T/s$1
    CLICKHOUSE_WATCHDOG_ENABLE=0 "$CH" server --config-file=$CFG/server$1.xml --daemon --pid-file=$T/s$1.pid >/dev/null 2>&1
    for _ in $(seq 1 240); do alive 950$1 && return 0; sleep 0.5; done
    echo "server $1 did not start, see $T/s$1/server.err.log"; return 1
}
stop_pid() {  # $1 = pid file; waits for the process to exit
    [ -f "$1" ] || return 0
    local pid; pid=$(cat "$1")
    if [ -n "$pid" ] && [ "$(ps -o comm= -p "$pid" 2>/dev/null)" != "" ]; then
        kill "$pid" 2>/dev/null
        # A stopped server can stay a zombie (PID 1 of the builder pod does not reap): that counts as stopped.
        alive_pid() { kill -0 "$1" 2>/dev/null && [ "$(ps -o stat= -p "$1" 2>/dev/null | cut -c1)" != "Z" ]; }
        for _ in $(seq 1 120); do alive_pid "$pid" || break; sleep 0.5; done
        alive_pid "$pid" && kill -9 "$pid"
    fi
    rm -f "$1"
}
stop_all() { stop_pid $T/s1.pid; stop_pid $T/s2.pid; stop_pid $T/keeper.pid; }
setup_env() {
    set -a; . /work/test-config-cloud/s3.env; set +a
    export SMT_RUN=${SMT_RUN:-official-$(date +%Y%m%d-%H%M%S)}
    export SMT_S3_ENDPOINT="https://s3.brquant.com:9000/clickhouse-smt-test/$SMT_RUN/"
    export SMT_DELETE_DELAY=${SMT_DELETE_DELAY:-5}
    ROOT=/$SMT_RUN
}
PASS=0; FAIL=0
check() {  # name expected actual
    if [ "$2" = "$3" ]; then PASS=$((PASS+1)); echo "PASS $1"; else FAIL=$((FAIL+1)); echo "FAIL $1: expected [$2] got [$3]"; fi
}
