#!/bin/bash
# 照官方 tests/config/install.sh 搭单机测试服务器配置，装到 $S/etc（没有 root，不能装 /etc）。
# 用法：setup.sh   （在 smt 工作区上跑；只写 /tmp/smt/stateless）
# 做的事：
#   1. 复制二进制到 $S/clickhouse（build 目录可能被别的代理重编），在 $S/bin 建 clickhouse-* 链接。
#   2. 跑官方 install.sh（--no-azure：没有 Azurite），符号链接换成文件。
#   3. 加官方 programs/server/config.xml、users.xml 作底。
#   4. 路径 /var/lib/clickhouse、/var/log/clickhouse-server、/etc/clickhouse-server|client 换到 $S 下。
#   5. 端口统一加 20000（9000→29000、8123→28123、9181→29181 …），避开另一个代理的 96xx 和默认端口。
#   6. 加 SMT 段（zz_smt.xml）：s3_with_keeper 盘、存储策略 s3_with_keeper、<shared_merge_tree><disk>。
set -eu
# 实例目录和端口偏移：默认 /tmp/smt/stateless、+20000；第二个实例用 SL_DIR=/tmp/smt/stateless-b PORT_OFFSET=21000（可和第一个同时跑）
S=${SL_DIR:-/tmp/smt/stateless}
OFF=${PORT_OFFSET:-20000}
TCP=$((9000 + OFF))
SRC=/tmp/smt/work/ClickHouse-official
HERE=$(cd "$(dirname "$0")" && pwd)
E=$S/etc/clickhouse-server
C=$S/etc/clickhouse-client

mkdir -p $S/bin $S/etc $S/var/lib/clickhouse $S/var/log/clickhouse-server $S/tmp
if [ "${KEEP_BINARY:-0}" != 1 ] || [ ! -x $S/clickhouse ]; then
    # 第二个实例用第一个实例的同一份二进制
    if [ "$S" = /tmp/smt/stateless ]; then B=/tmp/smt/build-official/programs/clickhouse; else B=/tmp/smt/stateless/clickhouse; fi
    B=${BIN_SRC:-$B}   # 最终复跑：BIN_SRC=/tmp/smt/final/clickhouse
    cp $B $S/clickhouse.new && mv $S/clickhouse.new $S/clickhouse
fi
cd $S/bin
ln -sf ../clickhouse clickhouse
for n in server client local keeper keeper-client extract-from-config format benchmark compressor obfuscator disks git-import static-files-disk-uploader su; do
    ln -sf ../clickhouse clickhouse-$n
done
export PATH=$S/bin:$PATH

rm -rf $E $C
bash $SRC/tests/config/install.sh $E $C --no-azure > $S/install.log 2>&1 || { tail -30 $S/install.log; exit 1; }
for d in $E $C; do
    find $d -type l | while read -r f; do
        t=$(readlink -f "$f"); rm -f "$f"; cp -r "$t" "$f"
    done
done
cp $SRC/programs/server/config.xml $SRC/programs/server/users.xml $E/

# 路径
grep -rlE "/var/lib/clickhouse|/var/log/clickhouse-server|/etc/clickhouse-server|/etc/clickhouse-client|<tmp_path>/tmp/clickhouse|/usr/share/clickhouse/protos" $E $C \
  | xargs sed -i -e "s#/var/lib/clickhouse#$S/var/lib/clickhouse#g" \
                 -e "s#/var/log/clickhouse-server#$S/var/log/clickhouse-server#g" \
                 -e "s#/etc/clickhouse-server#$E#g" -e "s#/etc/clickhouse-client#$C#g" \
                 -e "s#<tmp_path>/tmp/clickhouse#<tmp_path>$S/tmp/clickhouse#g" \
                 -e "s#/usr/share/clickhouse/protos/#$SRC/contrib/google-protobuf/src/#g"

# 端口：只改这些已知端口，按“值”改（<..port..>9000<、<port>9000<、host:9000）
PORTS="9000 8123 8443 9440 9100 9181 9234 9988 9223 9022 9010 9004 9005 9009"
for p in $PORTS; do
    q=$((p + OFF))
    grep -rlE ">$p<|:$p\b" $E $C | xargs -r sed -i -E -e "s#(<[a-z_]*port[a-z_]*>)$p<#\1$q<#g" -e "s#(localhost|127\.0\.0\.[0-9]+|\[::1\]):$p\b#\1:$q#g"
done

# 官方 zookeeper_enforce_component_name.yaml 照官方保留（install.sh 无条件链接）：没设 Keeper 组件名的调用报 LOGICAL_ERROR，
# 再由 abort_on_logical_error 让服务器退出。修复计划第 1 条补齐了 SMT 各入口的组件名，原来删掉它的配置偏离撤销。

# SMT 段
cp $HERE/zz_smt.xml $E/config.d/zz_smt.xml
sed -i "s#@CA@#/tmp/smt/work/test-config-cloud/ca-bundle.crt#" $E/config.d/zz_smt.xml
# 有些 .sh 测试直接调 $CLICKHOUSE_CLIENT_BINARY（不带 --port）：客户端默认配置里写本实例的 tcp 端口。
# run.sh 设 XDG_CONFIG_HOME=$S/xdg，客户端按 $XDG_CONFIG_HOME/clickhouse/config.xml 找到它（getClientConfigPath.cpp）。
sed -i "s#<config>#<config>\\n    <port>$TCP</port>#" $C/config.xml
mkdir -p $S/xdg/clickhouse && cp $C/config.xml $S/xdg/clickhouse/config.xml

# 测试工具要的目录
mkdir -p $S/var/lib/clickhouse/user_files $S/var/lib/clickhouse/format_schemas $S/var/lib/clickhouse/disks

echo "装好：$E（$(ls $E/config.d | wc -l) 个 config.d，$(ls $E/users.d | wc -l) 个 users.d）"
echo "随机项（来自官方 install.sh）："; grep -E "^(Async logging|Default compression codec|Keeper connection|Replacing)" $S/install.log
"$S/clickhouse" extract-from-config --config=$E/config.xml --key=tcp_port
