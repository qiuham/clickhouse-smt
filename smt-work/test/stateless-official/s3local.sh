#!/bin/bash
# 起官方 stateless 用的本地 S3（localhost:11111，SeaweedFS），照官方 ci/jobs/scripts/functional_tests/setup_seaweedfs.sh：
# 建 test 桶、上传 tests/queries/0_stateless/data_minio。weed 放在 /tmp/smt/stateless/bin。
# 用法：s3local.sh start | stop
S=/tmp/smt/stateless
SRC=/tmp/smt/work/ClickHouse-official
export PATH=$S/bin:$PATH
case "${1:-}" in
start)
    mkdir -p $S/seaweed
    export TEMP_DIR=$S/seaweed
    setsid nohup bash $SRC/ci/jobs/scripts/functional_tests/setup_seaweedfs.sh stateless $SRC/tests > $S/seaweed/setup.log 2>&1 < /dev/null
    tail -3 $S/seaweed/setup.log
    ps -u "$USER" -o pid=,args= | awk '$2 ~ /weed$/ && $3 == "server" {print $1}' > $S/seaweed/weed.pid
    echo "weed pid $(cat $S/seaweed/weed.pid)"
    ;;
stop)
    for p in $(cat $S/seaweed/weed.pid 2>/dev/null); do ps -o args= -p $p | grep -q "weed server" && kill $p; done
    ;;
esac
