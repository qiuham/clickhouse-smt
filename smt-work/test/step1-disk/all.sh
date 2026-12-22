#!/bin/bash
# Runs the whole step-1 suite: disk_test (keeps servers), sessmoved, review1, then stops and runs stateless2.
cd /work/test-official/cfg
export SMT_RUN=official-$(date +%Y%m%d-%H%M%S)
KEEP=1 bash disk_test.sh > /work/test-official/r_disk.out 2>&1 || true

bash sessmoved_test.sh > /work/test-official/r_sess.out 2>&1
bash review1_test.sh > /work/test-official/r_rev.out 2>&1
. ./common.sh; stop_all
bash stateless2.sh > /work/test-official/r_stateless.out 2>&1
echo ALL_DONE > /work/test-official/r_done
