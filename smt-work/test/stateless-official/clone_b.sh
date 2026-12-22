#!/bin/bash
# 另一个实例（默认 /tmp/smt/stateless-b、端口偏移 21000；用法 clone_b.sh [目录] [偏移]）：先跑 setup.sh（建目录、二进制、链接），
# 再用第一个实例装好的配置整份替换，只改路径和端口，让两个实例的官方随机项（install.sh 里的 RANDOM）完全一样。
set -eu
A=/tmp/smt/stateless; B=${1:-/tmp/smt/stateless-b}; BOFF=${2:-21000}
rm -rf $B/etc $B/xdg; cp -r $A/etc $B/etc; cp -r $A/xdg $B/xdg
PORTS="9000 8123 8443 9440 9100 9181 9234 9988 9223 9022 9010 9004 9005 9009"
files=$(grep -rlE "$A/|>2[0-9]{4}<|:2[0-9]{4}\b" $B/etc $B/xdg)
sed -i "s#$A/#$B/#g; s#$A\$#$B#g" $files
for p in $PORTS; do
    a=$((p + 20000)); b=$((p + BOFF))
    sed -i -E -e "s#(<[a-z_]*port[a-z_]*>)$a<#\1$b<#g" -e "s#(localhost|127\.0\.0\.[0-9]+|\[::1\]):$a\b#\1:$b#g" $files
done
grep -rn "/tmp/smt/stateless[/<\"]" $B/etc | grep -v stateless-b | head -3 || true
echo "B 的 tcp_port：$($B/clickhouse extract-from-config --config=$B/etc/clickhouse-server/config.xml --key=tcp_port)"
