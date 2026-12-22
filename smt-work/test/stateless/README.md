# 用官方 stateless 测试比 SharedMergeTree 和 MergeTree

把官方 `tests/queries/0_stateless/*.sql` 里用 MergeTree 家族建表的测试挑出来，表引擎改成 Shared 引擎再跑，输出和 `.reference` 比。
目的：看 SharedMergeTree 在普通 SQL 功能上和 MergeTree 是否一致。

## 文件

| 文件 | 做什么 |
|---|---|
| `select_tests.py` | 挑测试，写 `selected.txt`（清单）、`excluded.tsv`（排除的测试和原因）、`counts.txt`（按原因计数） |
| `rewrite.py` | `rewrite`：改写一个测试的 SQL；`compare`：比较输出（引擎改写规则只写在这里） |
| `server-stateless.xml` | 服务配置，由 `../server1-v1.xml` 改来 |
| `run_stateless.sh` | 起 Keeper 和一个服务，逐个跑测试，写汇总 |

## 怎么跑（构建机）

1. 先跑对照组：不改写，原样跑 MergeTree。约定结果写到 `/work/stateless-baseline.{txt,tsv}`。
   ```
   bash run_stateless.sh /work/build-v1/programs/clickhouse --baseline
   ```
2. 再跑改写后的：结果写到 `/work/stateless-result.{txt,tsv}`。
   ```
   bash run_stateless.sh /work/build-v1/programs/clickhouse
   ```
3. 只跑一部分：自己写一个清单（格式同 `selected.txt`），作为第二个参数传进去。
   ```
   python3 select_tests.py --src /work/ClickHouse-v1 --out /work/stateless-sel
   head -50 /work/stateless-sel/selected.txt > /work/sel50.txt
   bash run_stateless.sh /work/build-v1/programs/clickhouse /work/sel50.txt
   ```

注意：
- 同一时间只能跑一个。脚本用端口 9181（Keeper）、9001（服务），和 `../v1_test.sh` 相同，两个不能同时跑。
- 脚本开头会删掉 `/work/test-stateless`，并按端口杀掉占着 9181、9001 的进程（用 `lsof`，不用 `pkill`）。
- 源码目录默认 `/work/ClickHouse-v1`，用环境变量 `SRC` 可以改。
- 服务日志级别默认 `warning`，和 clickhouse-test 一样；可以用环境变量 `LOGS_LEVEL` 改。
- 每次运行用 S3 桶 `clickhouse-smt-test` 里的一个新前缀 `stateless-<模式>-<时间>/`。脚本不清理这个前缀。

## 挑哪些测试

如果改写会改动测试的 SQL，这个测试就入选。改写的对象是建表时写了下面 4 种引擎的表：
`MergeTree`、`ReplacingMergeTree`、`ReplicatedMergeTree`、`ReplicatedReplacingMergeTree`（参数怎么写都算）。
`SET default_table_engine = 'MergeTree'` 这类写法也算。

下面这些测试不选，原因按顺序查，只记第一个：

| 原因 | 意思 |
|---|---|
| `tag:no-shared-merge-tree` | 测试自己标了不支持 SharedMergeTree |
| `tag:no-object-storage`、`tag:no-s3-storage` | 测试不能用 S3 盘，我们的表都在 S3 上 |
| `tag:stateful` | 要 stateful 数据集 |
| `disabled`、`no_reference` | 测试被停用，或没有 `.reference` 文件 |
| `old_syntax` | 旧建表写法，例如 `MergeTree(date, key, 8192)`；参数套不上 SharedMergeTree，官方 clickhouse-test 也跳过 |
| `other_mergetree_engine` | 用了我们没注册的变种：Summing、Aggregating、Collapsing、VersionedCollapsing、Graphite、Coalescing |
| `alter` | `ALTER TABLE` 改结构或设置（只有 `DROP PARTITION`、`DROP PART` 的不算） |
| `mutation` | `ALTER TABLE ... UPDATE/DELETE` |
| `lightweight_delete_update` | `DELETE FROM`、`UPDATE ... SET`、轻量更新的设置 |
| `partition_command` | `ATTACH/DETACH/MOVE/REPLACE/FREEZE/FETCH/FORGET PARTITION`、`DROP DETACHED` |
| `projection` | 用了投影（PROJECTION） |
| `backup_restore` | `BACKUP`、`RESTORE` |
| `transaction` | 事务语句或 `implicit_transaction` |
| `select_sequential_consistency` | 用了这个设置 |
| `parallel_replicas` | 打开了并行副本或 `make_distributed_plan`；写成 `= 0` 关掉的不算 |
| `move_ttl` | `TTL ... TO DISK/VOLUME` |
| `custom_storage` | 自己指定 `storage_policy` 或 `disk` |

这些标签不排除：
- `no-replicated-database`：我们用 Atomic 库，和普通 clickhouse-test 一样。
- `zookeeper`、`replica`：脚本起了 Keeper。
- `no-parallel`、`long`：脚本一次只跑一个测试，每个限 120 秒。

`.sh`、`.py`、`.expect`、`.sql.j2` 测试一律不跑。没有找到“只能在没有 ZooKeeper 时跑”的标签，所以没有这条排除规则。

在本机源码（26.8 + 我们的引擎）上的结果，2026-12-16 加了 `old_syntax` 后跑 `select_tests.py` 得到：

```
.sql 测试 10809 个
  没有要改写的表：5950
  有要改写的表：4859
    排除：1655
    入选：3204（plain 3125，replicated 79）
排除（第一个原因 / 命中这个原因的总数）：
  alter 606/669，parallel_replicas 303/329，mutation 117/201，projection 107/227，old_syntax 99/110，
  tag:no-shared-merge-tree 98/104，lightweight_delete_update 92/183，other_mergetree_engine 68/81，
  tag:no-object-storage 53/53，partition_command 46/89，custom_storage 24/51，tag:no-s3-storage 12/20，
  tag:stateful 11/11，transaction 11/12，backup_restore 7/10，move_ttl 1/3，select_sequential_consistency 0/11
```

## 怎么改写

`rewrite.py` 只改 SQL 代码，不改字符串、带引号的名字和注释：

| 原来 | 改成 |
|---|---|
| `ENGINE = MergeTree[(...)]` | `ENGINE = SharedMergeTree[(...)]` |
| `ENGINE = ReplacingMergeTree(ver)` | `ENGINE = SharedReplacingMergeTree(ver)` |
| `ENGINE = ReplicatedMergeTree('路径', 'r1'[, ...])` | `ENGINE = SharedMergeTree('路径', 'r1'[, ...])` |
| `ENGINE = ReplicatedReplacingMergeTree(...)` | `ENGINE = SharedReplacingMergeTree(...)` |
| `default_table_engine = 'MergeTree'` | `default_table_engine = 'SharedMergeTree'` |

- `CREATE TEMPORARY TABLE` 不改，因为临时表不能用 Shared 引擎。
- 如果第一个参数不是字符串，服务就用 `default_replica_path`、`default_replica_name` 补上 Keeper 路径和副本名。
  这两项写在 `server-stateless.xml` 里：`/clickhouse/tables/{uuid}/{shard}` 和 `{replica}`，宏是 `shard=s1`、`replica=r1`。
  `{uuid}` 只在 Replicated 库、`ON CLUSTER` 或显式 UUID 时可用（Atomic 库里第一次运行 3100 个测试因此报错）。
  官方在云上用 Shared 库跑，所以这里两组的测试库都建成 Replicated 库；改写模式下用例自己建的库也改成 Replicated 库（各自一个路径）。
  在 Replicated 库里，表的元数据保存未展开的 `{uuid}`，`CREATE TABLE ... AS` 复制过去的表有自己的路径，不会撞。
  第二次运行曾改用 `{database}/{table}`：`CREATE TABLE ... AS` 复制已展开的路径而撞车（约 20 个），已放弃。
- 存储策略：`server-stateless.xml` 的 `<merge_tree><storage_policy>shared</storage_policy></merge_tree>` 让所有 MergeTree 家族的表默认用 `shared` 盘。
  这一节对 Shared 表也生效：服务先读 `merge_tree`，再读 `replicated_merge_tree`（26.8 源码 `Context::getReplicatedMergeTreeSettings`）。
  所以测试 SQL 里不用加 `SETTINGS storage_policy`，`SHOW CREATE TABLE` 的输出也不多出这一项。
  对照组的 MergeTree 表也在同一个 S3 盘上，两边只差引擎。`query_log`、`part_log` 放本地盘。

## 怎么跑一个测试

做法照 clickhouse-test 跑 `.sql` 的方式（`tests/clickhouse-test` 的 `run_single_test`）：

1. 建一个新库 `test_<8 位随机十六进制>`（Atomic）。
2. 执行 `clickhouse client --database <库> --send_logs_level=warning --multiquery < 测试.sql`，限时 120 秒。
   每次都带 `--param_CLICKHOUSE_DATABASE`、`_1`、`_2` 三个参数。另外按情况加两项：
   - 清单里是 `plain` 的测试，加 `--deduplicate_insert=disable`。原因：MergeTree 默认不去重，Shared 引擎默认去重（`replicated_deduplication_window` 是 10000）。如果不关掉，同样的数据插两次，Shared 只留一份，结果和 reference 不同，但这是设计上的差别。
     Shared 的写入和 Replicated 一样，按数据块带的去重信息决定去不去重（`SharedMergeTreeSink.cpp`）。推断这个设置对 Shared 也生效，还没跑过验证。
   - 清单里是 `replicated` 的测试（有 Replicated 表，或设了 `non_replicated_deduplication_window`），保留去重。
   - 改写模式加 `--default_table_engine=SharedMergeTree`，没写 ENGINE 的表也用 Shared 引擎。对照组不加。
3. 在 stdout 里做 clickhouse-test 也做的替换：库名换成 `default`，主机名换成 `localhost`，`PORT 9001` 换成 `PORT 9000`，服务目录换成 `/var/lib/clickhouse`。
4. 判定结果：
   1. 如果超时，记 `TIMEOUT`。
   2. 如果退出码不是 0，记 `ERROR`。
   3. 如果 stderr 不空，记 `FAIL`。
   4. 如果 stdout 和 reference 逐字节相同，记 `PASS`。
   5. 如果只差引擎名，记 `PASS_NORM`。比较前把两边的 `Shared`、`Replicated` 前缀和 Keeper 路径、副本名都去掉。
   6. 其他情况记 `FAIL`。
5. 如果服务停了，记 `SERVER_DIED`，并重启服务。
6. 停掉这个库的残留查询，删掉所有非系统库（`DROP DATABASE ... SYNC`），再删掉 `default` 库里的表。删不掉的记“清理失败”。

## 结果怎么看

`/work/stateless-result.txt` 开头是各状态的个数：

| 状态 | 意思 |
|---|---|
| `PASS` | 输出和 reference 逐字节相同 |
| `PASS_NORM` | 只差引擎名，例如 `SHOW CREATE TABLE`、`system.tables.engine`，或 `-- { echo }` 回显的建表语句。算通过 |
| `FAIL` | 输出不同，或 stderr 有内容（服务发来的 warning 以上的日志也算） |
| `ERROR` | client 退出码不是 0：有语句报错，而测试没有写 `-- { serverError ... }`。说明前面标 `[NOT_IMPLEMENTED]` 的，是用到了我们拒绝的功能，说明挑选规则漏了，要补规则 |
| `TIMEOUT` | 超过 120 秒 |
| `SERVER_DIED` | 跑完这个测试后服务不响应 |

如果 `/work/stateless-baseline.tsv` 存在，汇总会把没过的测试分成两组：
- **对照组通过、Shared 没过**：这是要逐个看的，可能是引擎的问题。
- **对照组也没过**：是环境原因，例如缺官方测试配置里的字典、集群、其他盘，和引擎无关。

对照组要用同一个二进制、同一份清单重新跑。汇总里会写出对照组结果的时间。

每个测试的 stdout、stderr、diff 在 `/work/test-stateless/out/`，改写后的 SQL 在 `/work/test-stateless/cases/`。
下次运行会删掉这个目录，要留就先拷走。

### 已知的、按设计就会不同的地方

- **块名**：Shared 和 Replicated 表的块号从 0 开始（`all_0_0_0`），MergeTree 从 1 开始（`all_1_1_0`）。
  diff 里新输出有 `_0_0_` 块名的，说明前面标 `[块名从 0 开始]`。这类一般不是功能问题，但要看一眼确认。
- **原来就有 Replicated 表的测试**：插入去重保持打开。如果同一个测试里还有普通 MergeTree 表，并且往这张表重复插入同样的数据，Shared 会去重，结果会不同。
- **改写模式多传了两个设置**（`default_table_engine`，plain 测试还有 `deduplicate_insert`）。如果测试查 `system.settings WHERE changed`，会多出这两行。

## 没做的

- 没有并行，一次跑一个测试。3276 个测试要跑多久没量过。推断：每个测试几秒，全量要几个小时。
- 没有随机设置。clickhouse-test 默认会随机改设置和 MergeTree 设置，这里不改。
- 没有用官方 `tests/config` 的全部配置，只取了 `.sql` 测试常用的几项：宏、3 个测试集群、默认用户的几项设置。缺的配置靠对照组排除。
