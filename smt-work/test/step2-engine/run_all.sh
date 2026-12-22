#!/bin/bash
# One runner at a time (flock): steps 2-13 tests, then steps 4, 5, 7, 8, 9, 11 in the blobs.list mode; results in $1.
# SKIP2..SKIP13, SKIPF=1 skip a step; SKIPB=1 skips the blobs.list runs.
exec 9>/work/test-official-step2/runner.lock
flock -n 9 || { echo "another runner is active" > "$1"; exit 1; }
cd /work/test-official-step2/cfg
[ -n "$SKIP2" ] || timeout 2400 bash step2_test.sh 9>&- > /work/test-official-step2/step2.out 2>&1
[ -n "$SKIP3" ] || timeout 1500 bash step3_test.sh 9>&- > /work/test-official-step2/step3.out 2>&1
[ -n "$SKIP4" ] || timeout 1800 bash step4_test.sh 9>&- > /work/test-official-step2/step4.out 2>&1
[ -n "$SKIP5" ] || timeout 1800 bash step5_test.sh 9>&- > /work/test-official-step2/step5.out 2>&1
[ -n "$SKIP6" ] || timeout 1800 bash step6_test.sh 9>&- > /work/test-official-step2/step6.out 2>&1
[ -n "$SKIP7" ] || timeout 1200 bash step7_test.sh 9>&- > /work/test-official-step2/step7.out 2>&1
[ -n "$SKIP8" ] || timeout 1500 bash step8_test.sh 9>&- > /work/test-official-step2/step8.out 2>&1
[ -n "$SKIPF" ] || timeout 1500 bash fix1_test.sh 9>&- > /work/test-official-step2/fix1.out 2>&1
[ -n "$SKIP9" ] || timeout 1800 bash step9_test.sh 9>&- > /work/test-official-step2/step9.out 2>&1
[ -n "$SKIP10" ] || timeout 1200 bash step10_test.sh 9>&- > /work/test-official-step2/step10.out 2>&1
[ -n "$SKIP11" ] || timeout 1800 bash step11_test.sh 9>&- > /work/test-official-step2/step11.out 2>&1
[ -n "$SKIP12" ] || timeout 2400 bash step12_test.sh 9>&- > /work/test-official-step2/step12.out 2>&1
[ -n "$SKIP13" ] || { timeout 1200 bash step13_gc_test.sh 9>&- > /work/test-official-step2/step13-gc.out 2>&1; timeout 1200 bash step13_backup_freeze_test.sh 9>&- > /work/test-official-step2/step13-backup-freeze.out 2>&1; timeout 1200 bash step13_cloud_engine_test.sh 9>&- > /work/test-official-step2/step13-cloud-engine.out 2>&1; timeout 1200 bash step13_variants_test.sh 9>&- > /work/test-official-step2/step13-variants.out 2>&1; timeout 1200 bash step13_parallel_replicas_test.sh 9>&- > /work/test-official-step2/step13-parallel-replicas.out 2>&1; timeout 1200 bash step13_backup_restore_test.sh 9>&- > /work/test-official-step2/step13-backup-restore.out 2>&1; }
# Step 12 "both modes": steps 4, 5, 7, 8, 9, 11 again with every new part in the blobs.list format (SKIPB=1 skips them).
if [ -z "$SKIPB" ]; then
    for s in step4 step5 step7 step8 step9 step11; do
        SMT_BLOBS=1 timeout 1800 bash ${s}_test.sh 9>&- > /work/test-official-step2/$s-blobs.out 2>&1
    done
fi
. ./common.sh; stop_all 9>&-
{ for s in step2 step3 step4 step5 step6 step7 step8 fix1 step9 step10 step11 step12 step13-gc step13-backup-freeze step13-cloud-engine step13-variants step13-parallel-replicas step13-backup-restore step4-blobs step5-blobs step7-blobs step8-blobs step9-blobs step11-blobs; do [ -f /work/test-official-step2/$s.out ] && grep -E "^run|FAIL|info|PASS=" /work/test-official-step2/$s.out; done; echo ALLDONE; } > "$1"
