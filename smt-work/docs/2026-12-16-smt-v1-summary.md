# SharedMergeTree 第一版 总结（2026-12-16）

## 结论

第一版正式引擎已完成：分支 `smt-v1`（官方 ClickHouse `v26.8.65.19-lts` 起），目录 `~/work-clickhouse-smt/ClickHouse-v1`，**未提交、未推送**。
- 方案经 openai、agy 四轮外审；代码经三轮审查加一轮确认，两家最终结论都是“无必须改”。
- 测试：`~/work-clickhouse-smt/test/v1_test.sh`（89 项）。最终版结果见文末“最终测试”。

## 结构（`src/Storages/` 下，约 9300 行新代码）

照官方作者的 SimpleReplicatedMergeTree（PR #136245）的组织方式：一个引擎类，按主题拆文件；几个独立的小类型。
`StorageSharedMergeTree final : public MergeTreeData`（和官方 `StorageMergeTree`、`StorageReplicatedMergeTree` 是兄弟）。

| 文件 | 职责 | 行数 |
|---|---|---|
| `StorageSharedMergeTree.{h,cpp}` | 官方接口、生命周期（建表、激活、重连、删表、删副本）、拒绝清单 | 2500 |
| `SharedMergeTree/SharedMergeTreeCommit.cpp` | 唯一的提交函数 `commitTransaction`、待定记录、结果判定 | 600 |
| `SharedMergeTree/SharedMergeTreeSync.cpp` | 公共集合、监听、按清单加载、删除范围、占用 | 1720 |
| `SharedMergeTree/SharedMergeTreeMerges.cpp` | 合并选择（不读 Keeper）、分配、接管、调度 | 790 |
| `SharedMergeTree/SharedMergeTreeMergeTask.{h,cpp}` | 执行合并、发布结果 | 650 |
| `SharedMergeTree/SharedMergeTreeSink.{h,cpp}` | 写入、去重 | 1060 |
| `SharedMergeTree/SharedMergeTreePartitions.cpp` | DROP PARTITION/PART、TRUNCATE、条目退役 | 530 |
| `SharedMergeTree/SharedMergeTreeCleanup.cpp` | 本地清理、过期 → 待删 → 删除、去重窗口、删除标记 | 770 |
| `SharedPartEntry`、`SharedPartManifest`、`SharedObjectRemover`、`SharedMergeTreeHelpers` | 条目、清单、唯一物理删除入口、两个 Keeper/文件辅助函数 | 600 |

对官方文件的改动（11 个文件，+113 −10 行）：注册引擎、CMake、`AsyncBlockIDsCache` 实例化、`SYSTEM SYNC/DROP REPLICA` 分发、建表解释器两处、
本地元数据存储的盘设置 `keep_objects_on_remove`（含缓存、路径包装类转发，和持久删除日志互斥）。

## 设计要点（详见 `2026-12-16-smt-v1-design-r3.md` + `r4-delta.md`）

1. 协调协议照 SRMT：全表一个 `block_number`，提交事务里 CAS 分配，没有在途编号；`replicas/<r>/last_commit` 判定断线后的结果；
   合并先在 Keeper 分配、再执行，分配者死了可接管；删分区写删除标记；本地块只因删除标记或覆盖块移除。
2. 共享存储：每个数据块一个不复用的 `part_id` 和清单 `/manifests/<part_id>`；回收 活跃 → 过期 → 待删 → 删除；
   合并来源到结果发布时才过期；占用 `/pins/<part_id>/<服务>-<会话>`；删父节点和进待删同一个多操作。
3. 对象删除权收拢：盘打开 `keep_objects_on_remove`，官方任何删除路径都只删元数据；物理删除只有 `SharedObjectRemover` 一处，
   且只在 Keeper 授权（待删、最后一个副本删表）或能证明私有（待定记录判定未提交）时调用。
4. 身份和代：表代（`metadata` 的 czxid）、副本代、存储身份（`<zk>/storage`）；所有修改公共集合的事务检查副本代（CHECK_STAT）。

## 对标官方 SMT（详见 `2026-12-15-smt-official-parity.md`）

做了：写入提交、去重、同步、按清单加载、合并分配（意图）、合并发布、旧块分阶段删除、SYNC REPLICA、分区删除、官方指标和故障点名。
没做（第一版有意不做）：同步负责人、合并协调者、节点间 HTTP、共享文件引用计数、ALTER/数据变更、备份恢复、缓存预热、专用系统表、
`select_sequential_consistency`、并行副本。不支持的一律报 `NOT_IMPLEMENTED`。
和官方不同：官方把元数据放在盘这一层（`s3_with_keeper`），我们在表这一层写清单（等于官方 26.8 新增的 blobs list 模式）。

## 规模对比（第一版第 1 轮，2026-12-16 07:17–08:03 北京时间；清理改批量之前）

| 指标 | 第一版 | 原型 SMT | ReplicatedMergeTree | MergeTree 单机 |
|---|---|---|---|---|
| 写入中位（B 段） | 157 ms | 153 ms | 152 ms | 136 ms |
| 另一台可见（中位，B 段） | 105 ms | 107 ms | 395 ms | — |
| 3000 块降到 300 以下 | 约 21 s | 采样已被覆盖 | 约 27 s | 约 16 s |
| S3 全部对象（测试结束时） | 52.67 GiB | 19.95 GiB | 69.58 GiB | 28.33 GiB |

- 更正：以前这里写“3000 块后合并追平 原型 27 s / RMT 333 s / MT 125 s”，口径是“块少于 300 且没有合并在跑”。
  探针每几秒写一行，后一半条件靠运气，这组数不能比。按“降到 300 以下”算，几种引擎都在 16–27 秒。
- 第 1 轮报“不一致”是检查脚本的错：合并分配后源块条目已从 Keeper 删掉，本地仍在用，脚本没把未做完合并的源块算进去。已改，待第 2 轮验证。
- 清理跟不上：写入停下 25 分钟后 Keeper 还有约 3.8 万个节点、每秒只减约 40 个。原因是转待删、真删都逐块串行。
  已改：一批事务一起发、一批对象一次删（失败退回逐块）、做满上限 1 秒后续跑（只做转待删和真删，其它步骤仍按原周期）。
  审查：第 5 轮两家对异步化无必须改；采纳建议（整批失败退回逐块、连续 3 块失败且无成功即停、收齐全部结果再抛错、快追轮节流）。
  复核：openai 指出两个并行数组可能错位（已合成一个数组），agy 无必须改；两家都同意 `NoSuchBucket` 暂记为已知限制。
  第 2 轮规模测试（2026-12-16 09:47–10:27 北京时间，批量清理版）：S3 全部对象 17.69 GiB（第 1 轮 52.67 GiB，活跃 15.88 GiB）；
  Keeper 节点数在写入段稳定在约 9 万，结束后降到约 7 千；写入中位 156 ms，另一台可见中位 106 ms；回归 89/89（`/work/v1-test-8.log`）。
- 更正：第 1、2 轮的“不一致”都是检查脚本的错：`clickhouse client` 默认 TSV 输出把单引号转成 `\'`，拼出的 SQL 语法错，
  Keeper 一侧取成了报错文字。两边服务的行数、活跃块每次都相同。已改成 `FORMAT TSVRaw`。
- 第 3 轮（2026-12-16 12:05–12:33 北京时间）：**两边一致（行数和活跃数据块，并与 Keeper 一致），等了 1 秒**；写入出错 0、错误日志 0；
  写入中位 159 ms；Keeper 节点数在写入段同样稳定在约 9 万。S3 全部对象 40.80 GiB 是因为检查 1 秒就通过、紧接着统计，
  最后合并 3000 个块留下的旧块还没过 13 分钟回收等待（第 1、2 轮检查都等满 10 分钟才统计）。

## 已知限制和后续

- 三个常量已改成表设置：`shared_merge_tree_merge_takeover_seconds`（1800）、`shared_merge_tree_parts_kill_delay_seconds`（300）、
  `shared_merge_tree_max_parts_in_drop`（10000）；改后回归 89/89（`/work/v1-test-7.log`）。
- S3 把“桶不存在”当成“对象不存在”（官方 `isNotFoundError` 含 `NO_SUCH_BUCKET`）：网关临时报缺桶时，一批对象可能没删就撤了记录，
  留下孤儿对象（不丢活跃数据）。openai 第 5 轮列为必须改；我们暂不改官方对象存储接口，并入下面的按桶扫描回收。
- 孤儿对象：本地盘整个丢失、或上传后写待定记录前进程被杀，会留下没人知道的对象；以后做按桶扫描。
- 全表数据块上限 `max_parts_in_total` 只看本地（基类函数不是虚函数）。
- 回收时间判断用本机时钟和 Keeper `ctime` 比较，要求服务之间时钟同步。
- 官方 stateless 测试：工具在 `test/stateless/`（挑出 3276 个），对照组在跑，结果待补。
- 缺“Keeper 提交后暂停”类故障点，进程被杀的测试只能随机杀。

## 最终测试

（最终版测试结束后补）
