#!/bin/bash
# 用官方 tests/clickhouse-test 跑 stateless，对着 setup.sh 搭的单机服务器（端口 29000）。
# 用法：run.sh <模式> <轮名> [clickhouse-test 的其它参数和测试名...]
#   模式 smt   ：--replace-replicated-with-shared --replace-non-replicated-with-shared（SharedEngineReplacer 换引擎）
#   模式 plain ：不换引擎（对照组，同一二进制、同一配置，普通 MergeTree/ReplicatedMergeTree），加 --s3-storage 让跳过的测试和 smt 一致
#   模式 cloud ：smt 模式 + 云默认值（users.d/zz_cloud_defaults.xml，见同目录）
#   模式 rmt   ：同样的文字改写，目标换成 Replicated*（改写对照组）
# 结果：/tmp/smt/stateless/results/<轮名>/{run.log,junit/,server-logs/}
# 每轮先重启服务器、清空数据目录、用新的 S3 前缀；跑完停服务器。
set -u
MODE=${1:?模式 smt|plain|cloud}; RUN=${2:?轮名}; shift 2
# 实例目录和端口偏移：默认 /tmp/smt/stateless、+20000；第二个实例用 SL_DIR=/tmp/smt/stateless-b PORT_OFFSET=21000（可和第一个同时跑）
S=${SL_DIR:-/tmp/smt/stateless}
OFF=${PORT_OFFSET:-20000}
TCP=$((9000 + OFF))
SRC=/tmp/smt/work/ClickHouse-official
E=$S/etc/clickhouse-server
C=$S/etc/clickhouse-client
R=$S/results/$RUN
HERE=$(cd "$(dirname "$0")" && pwd)
JOBS=${JOBS:-32}
export PATH=$S/bin:$PATH

rm -rf "$R"; mkdir -p "$R/junit"
rm -f $E/users.d/zz_cloud_defaults.xml
case $MODE in
    smt)   MODE_ARGS="--replace-replicated-with-shared --replace-non-replicated-with-shared" ;;
    plain) MODE_ARGS="--s3-storage" ;;
    cloud) MODE_ARGS="--replace-replicated-with-shared --replace-non-replicated-with-shared"
           cp $HERE/zz_cloud_defaults.xml $E/users.d/ ;;
    rmt)   # 改写对照组：同一套 SharedEngineReplacer 文字改写，但目标引擎换成 Replicated*（官方 clickhouse-test 的副本，只改目标名）。
           # 这一组也失败的，是改写本身（或环境）造成的，不是 SMT 实现。
           MODE_ARGS="--replace-replicated-with-shared --replace-non-replicated-with-shared"
           CT=$S/clickhouse-test-rmt
           sed -e 's/("\(Replicated[A-Za-z]*MergeTree\)", "Shared[A-Za-z]*MergeTree")/("\1", "\1")/' \
               -e '/"ReplicatedVersionedCollapsingMergeTree",$/{n;s/"SharedVersionedCollapsingMergeTree"/"ReplicatedVersionedCollapsingMergeTree"/}' \
               -e 's/add_path=True, replace_with="Shared"/add_path=True, replace_with="Replicated"/' \
               $SRC/tests/clickhouse-test > $CT ;;
    *) echo "未知模式 $MODE"; exit 2 ;;
esac
CT=${CT:-$SRC/tests/clickhouse-test}

bash $HERE/server.sh start "$RUN" || exit 1

# shell_config.sh 从这些变量和配置里取端口、路径
export CLICKHOUSE_CONFIG=$E/config.xml
export CLICKHOUSE_CONFIG_DIR=$E
export CLICKHOUSE_CONFIG_CLIENT=$C/config.xml
export CLICKHOUSE_CONFIG_GREP=$E/preprocessed/config.xml
export CLICKHOUSE_USER_FILES=$S/var/lib/clickhouse/user_files
export CLICKHOUSE_SCHEMA_FILES=$S/var/lib/clickhouse/format_schemas
export CLICKHOUSE_DISKS_FILES=$S/var/lib/clickhouse/disks
export CLICKHOUSE_PORT_TCP=$TCP CLICKHOUSE_PORT_HTTP=$((8123+OFF)) CLICKHOUSE_PORT_HTTPS=$((8443+OFF)) CLICKHOUSE_PORT_TCP_SECURE=$((9440+OFF))
export CLICKHOUSE_PORT_KEEPER=$((9181+OFF)) CLICKHOUSE_PORT_MYSQL=$((9004+OFF)) CLICKHOUSE_PORT_POSTGRESQL=$((9005+OFF)) CLICKHOUSE_PORT_SSH=$((9022+OFF))
export CLICKHOUSE_PORT_TCP_WITH_PROXY=$((9010+OFF)) CLICKHOUSE_PORT_PROMTHEUS_PORT=$((9988+OFF)) CLICKHOUSE_PORT_INTERSERVER=$((9009+OFF))
export CLICKHOUSE_HOST=localhost

export XDG_CONFIG_HOME=$S/xdg

# 照官方 CI（functional_tests.py：prepare_stateful_data 里的 tpcds/tpch、insert_system_zookeeper_config）准备数据；
# 不建 test.hits/visits（--no-stateful）。tpcds 是 web 盘只读表（只建元数据，快）。
# tpch 要从公网 S3 导入 SF1（实测 lineitem 600 万行要几小时），不建：用到 tpch 的约 23 个测试两组都失败，记为环境问题。
bash $SRC/tests/docker_scripts/create_tpcds.sh > "$R/prepare.log" 2>&1 < /dev/null \
    || echo "tpcds 准备失败，见 $R/prepare.log" | tee -a "$R/prepare.log"
$S/bin/clickhouse-client -q "INSERT INTO system.zookeeper (name, path, value) VALUES ('auxiliary_zookeeper2', '/test/chroot/', '')" >> "$R/prepare.log" 2>&1 < /dev/null

cd $S/tmp
# 和官方 CI（ci/jobs/functional_tests.py run_tests）一样带 --testname --check-zookeeper-session --hung-check --zookeeper --shard --no-stateful；
# 去掉随机设置，让 smt 和对照组可比；不设连续失败上限。
python3 $CT \
    --binary $S/bin/clickhouse --configserver $E/config.xml --configclient $C/config.xml \
    --queries $SRC/tests/queries --tmp $S/tmp/ct-$RUN -o "$R/junit" \
    --testname --check-zookeeper-session --hung-check --zookeeper --shard --no-stateful \
    --no-random-settings --no-random-merge-tree-settings \
    --max-failures-chain 1000000 --jobs $JOBS \
    $MODE_ARGS "$@" > "$R/run.log" 2>&1 < /dev/null
RC=$?
echo "clickhouse-test 退出码 $RC" >> "$R/run.log"

# 没设 Keeper 组件名的请求（官方 CI 开 enforce_keeper_component_tracking 时会变成 LOGICAL_ERROR）：按父路径汇总
CL="$S/clickhouse client --port $TCP"
$CL -q "SYSTEM FLUSH LOGS" < /dev/null
$CL -q "SELECT replaceRegexpAll(parent_path, '[0-9a-f]{8}-[0-9a-f-]{27}|[0-9]{3,}|test_[a-z0-9]+', '#') p, operation, sum(count) c
        FROM system.aggregated_zookeeper_log WHERE component = '' GROUP BY p, operation ORDER BY c DESC" > "$R/empty-component.tsv" 2>&1 < /dev/null
$CL -q "SELECT component, sum(count) c FROM system.aggregated_zookeeper_log GROUP BY component ORDER BY c DESC" > "$R/components.tsv" 2>&1 < /dev/null
bash $HERE/server.sh stop
# 服务器日志整个搬到结果目录（下一轮 start 会清空日志目录）
mv $S/var/log/clickhouse-server "$R/server-logs"
grep -E "<Fatal>|Received signal" "$R/server-logs/clickhouse-server.log" > "$R/server-logs/fatal.txt" 2>/dev/null
echo "完成：$R（退出码 $RC）"
