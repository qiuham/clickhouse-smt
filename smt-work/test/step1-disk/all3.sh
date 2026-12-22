#!/bin/bash
# Round 3 suite with the private binary copy.
cd /work/test-official/cfg
export CH=/work/test-official/clickhouse
O=/work/test-official
bash delay0_test.sh > $O/r_d0.out 2>&1
export SMT_RUN=official-$(date +%Y%m%d-%H%M%S)
KEEP=1 bash disk_test.sh > $O/r_disk.out 2>&1
bash sessmoved_test.sh > $O/r_sess.out 2>&1
bash review1_test.sh > $O/r_rev.out 2>&1
. ./common.sh; stop_all
unset SMT_RUN
bash stateless2.sh > $O/r_stateless.out 2>&1
echo ALL_DONE > $O/r_done
