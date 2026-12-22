-- 报告第六节的最小复现。在 run.sh 搭的实例上跑：clickhouse client --port <tcp> --multiquery < repro.sql
-- 每条都和同样写法的 ReplicatedMergeTree 对比过。
DROP DATABASE IF EXISTS repro SYNC; CREATE DATABASE repro;

-- 第 2 条：刚写入后 OPTIMIZE（不带 FINAL）报没有可合并的分片；RMT 会合并
CREATE TABLE repro.m (k String, x UInt64) ENGINE = SharedMergeTree('/repro/m', '1') ORDER BY k;
INSERT INTO repro.m VALUES ('', 1); INSERT INTO repro.m VALUES ('', 2);
OPTIMIZE TABLE repro.m SETTINGS optimize_throw_if_noop = 1; -- SMT：CANNOT_ASSIGN_OPTIMIZE（Collector returned empty ranges set）
SELECT '2: parts after OPTIMIZE (RMT: 1)', count() FROM system.parts WHERE database = 'repro' AND table = 'm' AND active;

-- 第 3 条：CHECK TABLE 未实现
CHECK TABLE repro.m; -- SMT：NOT_IMPLEMENTED

-- 第 5 条：MODIFY COMMENT 和 MODIFY COLUMN 写在一句，注释丢失
CREATE TABLE repro.c (x UInt8) ENGINE = SharedMergeTree('/repro/c', '1') ORDER BY () COMMENT 'Hello';
ALTER TABLE repro.c MODIFY COMMENT 'World', MODIFY COLUMN x UInt16;
SELECT '5: comment (RMT: World)', comment FROM system.tables WHERE database = 'repro' AND name = 'c';

-- 第 6 条：index_granularity 应是只读设置
CREATE TABLE repro.g (id UInt64) ENGINE = SharedMergeTree('/repro/g', '1') ORDER BY id SETTINGS index_granularity = 4096;
ALTER TABLE repro.g MODIFY SETTING index_granularity = 555; -- RMT：READONLY_SETTING；SMT：成功
SELECT '6: index_granularity accepted by SMT';

-- 第 9 条：SYSTEM RESTART REPLICA 在查询线程打 Warning（用 --send_logs_level=warning 跑能看到）
SYSTEM RESTART REPLICA repro.g;


-- 修复计划第 1 批（2026-12-19）。服务器开着官方 zookeeper_enforce_component_name.yaml、abort_on_logical_error.yaml。
-- 第 1 条：各入口都设了 Keeper 组件名；缺了会 LOGICAL_ERROR，服务器退出。
CREATE TABLE repro.k (a UInt64) ENGINE = SharedMergeTree('/repro/k', '1') ORDER BY a;
INSERT INTO repro.k VALUES (1);
SELECT * FROM system.replicas WHERE database = 'repro' AND table = 'k' FORMAT Null;
OPTIMIZE TABLE repro.k FINAL;
DROP TABLE repro.k SYNC;
SELECT '1: component names ok';

-- 第 8 条 repro B（有界等待）：数据阶段做不完（STOP MERGES），本副本停在 MODIFY 的版本；Keeper 已到 ADD COLUMN 的版本。
CREATE TABLE repro.a8 (k UInt64, v UInt32) ENGINE = SharedMergeTree('/repro/a8', '1') ORDER BY k;
INSERT INTO repro.a8 SELECT number, number FROM numbers(10);
SYSTEM STOP MERGES repro.a8;
ALTER TABLE repro.a8 MODIFY COLUMN v UInt64 SETTINGS alter_sync = 0;
SELECT sleep(2) FORMAT Null; -- 等本副本应用 MODIFY 的元数据阶段，否则下一句报 CANNOT_ASSIGN_ALTER（shell 版按版本号等）
ALTER TABLE repro.a8 ADD COLUMN w UInt8 DEFAULT 1 SETTINGS alter_sync = 0;
INSERT INTO repro.a8 (k, v) SETTINGS lock_acquire_timeout = 5 VALUES (100, 100); -- 约 5 秒报 TIMEOUT_EXCEEDED，没有提交
SELECT '8B: rows after the refused insert (10)', count() FROM repro.a8;
SYSTEM START MERGES repro.a8;
INSERT INTO repro.a8 (k, v) VALUES (101, 101);
SELECT '8B: rows after START MERGES (11)', count() FROM repro.a8;
-- 第 8 条 repro A（互卡）、repro C（DETACH 不等满）、第 7 条（删掉 Keeper 副本节点后 SYSTEM RESTART REPLICAS 1 秒内返回）
-- 要并发或要改 Keeper，用 shell 跑，见计划文件“第 1 批实现结果”。
-- 第 10 条：clickhouse local -q "CREATE TABLE t (x Int) ENGINE=SharedMergeTree('/t','1') ORDER BY x" 应报 NO_ZOOKEEPER，不是 LOGICAL_ERROR。


-- 修复计划第 2、3 批（2026-12-19）。第 9 条、第 18 条要看 stderr，第 14、19 条要并发，第 15 条坏版本文件要改盘上文件：
-- 这几段用 shell 跑，见计划文件“第 2、3 批实现结果”。
-- 第 5 条（补）：设置和结构写在一句，设置也不能丢（RMT 的 engine_full 里有 merge_with_ttl_timeout）。
CREATE TABLE repro.c5 (x UInt8) ENGINE = SharedMergeTree('/repro/c5', '1') ORDER BY ();
ALTER TABLE repro.c5 MODIFY COLUMN x UInt32, MODIFY SETTING merge_with_ttl_timeout = 1;
SELECT '5: setting kept (1)', engine_full LIKE '%merge_with_ttl_timeout = 1%' FROM system.tables WHERE database = 'repro' AND name = 'c5';

-- 第 11 条：自动统计信息下 DROP 后再 ADD 不报“已存在”。
CREATE TABLE repro.s11 (a UInt64, b UInt64) ENGINE = SharedMergeTree('/repro/s11', '1') ORDER BY a SETTINGS auto_statistics_types = 'uniq';
ALTER TABLE repro.s11 DROP STATISTICS b;
ALTER TABLE repro.s11 ADD STATISTICS b TYPE uniq;
SELECT '11: ADD STATISTICS ok';

-- 第 12 条：刚建的变更，同一请求里下一句就能在 system.mutations 看到（期望 1）。
CREATE TABLE repro.m12 (a UInt64) ENGINE = SharedMergeTree('/repro/m12', '1') ORDER BY a;
INSERT INTO repro.m12 SELECT number FROM numbers(10);
SYSTEM STOP MERGES repro.m12;
DELETE FROM repro.m12 WHERE a = 1 SETTINGS lightweight_deletes_sync = 0;
SELECT '12: unfinished mutations (1)', count() FROM system.mutations WHERE database = 'repro' AND table = 'm12' AND NOT is_done;
SYSTEM START MERGES repro.m12;

-- 第 13c 条：带投影的表 OPTIMIZE DEDUPLICATE 照 RMT 报 SUPPORT_IS_DISABLED。
CREATE TABLE repro.p13 (a UInt64, b UInt64, PROJECTION p (SELECT b ORDER BY b)) ENGINE = SharedMergeTree('/repro/p13', '1') ORDER BY a;
INSERT INTO repro.p13 VALUES (1, 1); INSERT INTO repro.p13 VALUES (1, 1);
OPTIMIZE TABLE repro.p13 DEDUPLICATE; -- { serverError SUPPORT_IS_DISABLED }
SELECT '13c: refused';

-- 第 15 条：分片 detach 期间连续改名，挂回后读出原值；detach 期间加列，挂回后新列是默认值。
CREATE TABLE repro.r15 (k UInt64, c0 String) ENGINE = SharedMergeTree('/repro/r15', '1') ORDER BY k;
INSERT INTO repro.r15 VALUES (1, 'v1');
ALTER TABLE repro.r15 DETACH PARTITION tuple();
ALTER TABLE repro.r15 RENAME COLUMN c0 TO c3;
ALTER TABLE repro.r15 RENAME COLUMN c3 TO c4;
ALTER TABLE repro.r15 ATTACH PARTITION tuple();
SELECT '15: renamed while detached (1 v1)', k, c4 FROM repro.r15;
ALTER TABLE repro.r15 DETACH PARTITION tuple();
ALTER TABLE repro.r15 ADD COLUMN b UInt8 DEFAULT 7;
ALTER TABLE repro.r15 ATTACH PARTITION tuple();
SELECT '15: column added while detached (1 v1 7)', k, c4, b FROM repro.r15;

-- 第 2 条（代码审查第 1 轮补）：alter_sync = 0 的 OPTIMIZE 也先刷新视图（照 RMT：选之前拉日志，与 alter_sync 无关），
-- 刚写入的两个分片能选中（optimize_throw_if_noop = 1 不报错），后台合并完后剩 1 个分片。
CREATE TABLE repro.m0 (k String, x UInt64) ENGINE = SharedMergeTree('/repro/m0', '1') ORDER BY k;
INSERT INTO repro.m0 VALUES ('', 1); INSERT INTO repro.m0 VALUES ('', 2);
OPTIMIZE TABLE repro.m0 SETTINGS alter_sync = 0, optimize_throw_if_noop = 1;
SELECT sleep(3) FORMAT Null;
SYSTEM SYNC REPLICA repro.m0;
SELECT '2: alter_sync=0 parts after OPTIMIZE (1)', count() FROM system.parts WHERE database = 'repro' AND table = 'm0' AND active;

-- 第 3 条（补）：CHECK TABLE 逐个分片出结果。
CHECK TABLE repro.r15 SETTINGS check_query_single_value_result = 0;

DROP DATABASE repro SYNC;
