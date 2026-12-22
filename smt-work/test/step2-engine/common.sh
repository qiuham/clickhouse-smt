# Shared helpers for the step-2 engine tests. Ports: Keeper 9681 (raft 9684), servers 9601/9602 (interserver 9611/9612).
# Kills only its own PIDs (pid files under $T).
T=/work/test-official-step2
CFG=$T/cfg
CH=${CH:-$T/clickhouse}  # a private copy of the binary
# SMT_BLOBS=1: the same tests with every new part in the blobs.list format (design step 12, "both modes"): the server defaults
# of MergeTree settings turn it on, with an inline threshold of 256 bytes. The configurations are copied once per source.
if [ "${SMT_BLOBS:-0}" = 1 ]; then
    CFGB=$T/cfg-blobs; rm -rf $CFGB; mkdir -p $CFGB; cp $T/cfg/*.xml $CFGB/
    sed -i -e 's#<merge_tree>#<merge_tree><shared_merge_tree_use_blobs_list_for_parts>1</shared_merge_tree_use_blobs_list_for_parts><shared_merge_tree_blobs_list_inline_file_max_bytes>256</shared_merge_tree_blobs_list_inline_file_max_bytes>#' \
           -e 's#<replicated_merge_tree>#<replicated_merge_tree><shared_merge_tree_use_blobs_list_for_parts>1</shared_merge_tree_use_blobs_list_for_parts><shared_merge_tree_blobs_list_inline_file_max_bytes>256</shared_merge_tree_blobs_list_inline_file_max_bytes>#' $CFGB/server*.xml
    CFG=$CFGB
fi
q1() { timeout "${2:-120}" "$CH" client --port 9601 -q "$1" 2>&1 < /dev/null; }
q2() { timeout "${2:-120}" "$CH" client --port 9602 -q "$1" 2>&1 < /dev/null; }
alive() { [ "$(timeout 10 "$CH" client --port "$1" -q "SELECT 1" 2>/dev/null < /dev/null)" = 1 ]; }
start_keeper() {
    mkdir -p $T/keeper
    "$CH" keeper --config-file=$CFG/keeper.xml --daemon --pid-file=$T/keeper.pid >/dev/null 2>&1
    sleep 2
    # Up to 30 s more until it answers (a slow start made the servers fail once).
    for _ in $(seq 1 60); do timeout 5 "$CH" keeper-client --host 127.0.0.1 --port 9681 -q "ls /" >/dev/null 2>&1 < /dev/null && return 0; sleep 0.5; done
}
start_server() {  # $1 = 1|2
    mkdir -p $T/s$1
    CLICKHOUSE_WATCHDOG_ENABLE=0 "$CH" server --config-file=$CFG/server$1.xml --daemon --pid-file=$T/s$1.pid >/dev/null 2>&1
    for _ in $(seq 1 240); do alive 960$1 && return 0; sleep 0.5; done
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
stop_all() { stop_pid $T/s1.pid; stop_pid $T/s2.pid; stop_pid $T/s3.pid; stop_pid $T/s4.pid; stop_pid $T/s5.pid; stop_pid $T/s6.pid; stop_pid $T/keeper.pid; }
setup_env() {
    set -a; . /work/test-config-cloud/s3.env; set +a
    export SMT_RUN=${SMT_RUN:-step2-$(date +%Y%m%d-%H%M%S)}
    export SMT_S3_ENDPOINT="https://s3.brquant.com:9000/clickhouse-smt-test/$SMT_RUN/"
    export SMT_DELETE_DELAY=${SMT_DELETE_DELAY:-5}
}
PASS=0; FAIL=0
check() {  # name expected actual
    if [ "$2" = "$3" ]; then PASS=$((PASS+1)); echo "PASS $1"; else FAIL=$((FAIL+1)); echo "FAIL $1: expected [$2] got [$3]"; fi
}
# wait_eq <port> <query> <expected> [seconds]: polls until the query returns the expected value; prints the last value.
wait_eq() {
    local v
    for _ in $(seq 1 $((${4:-20} * 4))); do
        v=$(timeout 20 "$CH" client --port "$1" -q "$2" 2>&1 < /dev/null)
        [ "$v" = "$3" ] && break
        sleep 0.25
    done
    echo "$v"
}
