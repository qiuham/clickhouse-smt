# 第 5.7 节再审：SMT 等的是共享提交，还是副本已应用？（2026-12-16）

**不确定官方用 HTTP。能确定的是，公开设置把“谁要等”分成了不同档位。** 所有命令一律逐副本问 HTTP 多余；把所有 `=2` 都缩成一次共享提交，同样缺依据。建议保留需要副本确认的语义，把 HTTP 从设计结论降为仅在远端等待确实需要时使用的私有实现推断。尤其 DROP/TRUNCATE，公开跳过说明与泛化的“返回即全副本可读”有冲突，不能向用户承诺已经证实。

本轮核了 `ClickHouse-official` 26.8 的设置、RMT 等待调用链、测试替换与跳过规则、双副本 SQL 和参考输出、Cloud 发布说明及本地官方资料。R 指 `src/Storages/StorageReplicatedMergeTree.cpp`，测试编号指 `tests/queries/0_stateless`，`web/NN` 指 `docs/official-sources/web/NN-*.md`。只读静态查证，未访问私有仓库、未执行测试。下述“无痕迹”指查到的公开材料不足以确认私有操作。

## 一、逐类结论

| 命令 | 建议 `=2` 等到什么 | 证据强度及未证部分 |
|---|---|---|
| 纯结构 ALTER | 每个目标副本已应用并报告新结构版本或更高版本。等 `metadata_version`，不用 HTTP。 | **强，SMT 私有 CI 直接说明。** `web/64:195–201`、`04758_alter_modify_projection_settings_replicated.sql:22–29`、`00988_constraints_replication_zookeeper_long.sql:23–31`。`SYSTEM SYNC REPLICA` 不保证结构已更新。节点路径见 `web/60:166,185` 旧实例旁证。 |
| 非纯元数据 `MODIFY COLUMN` | `alter_sync=2` 先等结构应用，有实际重写时再等变更结果。 | `web/04:148` 指定 `alter_sync`；R:7210–7221 也是先结构再 `waitMutation`。不能只看结构版本；SMT 重写完成的具体确认接口无痕迹。 |
| `ALTER UPDATE/DELETE`、`MATERIALIZE …`，`mutations_sync=2` | 共享重写只执行一次；等受影响范围的变更完成，且目标副本均已应用该结果或覆盖它的后继。不要等每台再重写一遍，也不要等物理删除。 | **等所有副本有直接设置依据；“应用到可查”有双副本测试旁证，未见 SMT 具体等待点。** 只等全局 `is_done` 不足以区分 1、2、3。见下。 |
| 默认轻量 DELETE | `lightweight_deletes_sync` 对应同档，等删除标记生效，不等旧文件回收。 | `src/Core/Settings.cpp:5094–5105`，`src/Interpreters/InterpreterDeleteQuery.cpp:199–224` 复制该值到 `mutations_sync`；`web/13:298–302`。 |
| OPTIMIZE（含 FINAL、DEDUPLICATE），`alter_sync=2` | 确有指派时，等本次合并提交及各目标副本可查询集合已经用上结果或后继。不等全表所有合并停下。 | **倾向等视图，证据中等。** `Settings.cpp:1002–1017`、`web/31:48–63`、`01581` 正向旁证；`00502` 有反向线索。`ProfileEvents.cpp:1398–1399` 只证明同步/异步两类，不证明都等哪些副本。无直接 HTTP 证据。 |
| `ALTER … DROP PARTITION`（含单片 DROP 的同类处理） | 倾向保留 `alter_sync` 目标集合，等此次删除边界在目标副本生效，即旧集合不再向新查询提供被删片。不等旧查询退出、outdated 收尾、PartsKiller 或 BlobKiller。 | **按公开设置推断，置信度低于变更。** `web/31:48–61` 未把 DROP 列为例外；`00502:2,4,49–57` 明说 SMT 同步方式不同，但没指出具体是哪条操作。SMT 对 DROP 返回时点无直接正面断言。 |
| `TRUNCATE TABLE`，`alter_sync=2` | 规范取向仍按 `=2` 等目标副本应用这次清空边界；只覆盖这次划界前的数据，不以 `count()=0` 判定。**实际私有实现是否保证远端立即可读，未证实。** | `Settings.cpp:1002–1017` 明列 TRUNCATE，`web/31:48–61` 说明副本范围；但 `00623:2,14–28` 是最强反向线索：此类直接读在 SMT 上被跳过且说需要 SYNC。不要把 RMT 的行为写成已核实的 SMT 硬事实。 |
| REPLACE PARTITION、ATTACH PARTITION FROM、MOVE PARTITION TO TABLE | **任何 `alter_sync` 都不等远端**。Keeper 提交即完成共享变更；`shared_merge_tree_sync_parts_on_partition_operations=1` 时发起副本还要看到新集合。 | `web/04:150`、`web/31:61,567–568`、`Settings.cpp:8550–8552`。这是明确列举的三种跨表操作，不推广到 DROP、TRUNCATE 或所有 ATTACH。 |

模式 0 不增加副本等待，不代表可以在必要的提交/指派前报成功；1 只等本地；2 面向全部；3 只面向活跃副本。`alter_sync` 在 26.8 内置默认 1、Cloud 部署默认 0，**默认 0 不能推翻显式 2**。`mutations_sync` 内置默认 0。`web/04:146` 的 “not a per-replica rewrite” 回答谁产出数据，不是说同步返回时不必等别的副本处理元数据。

## 二、双副本测试：哪些真的在操作后没再 SYNC

### 支持等待副本应用的公开用例

- **变更结果**：`01090_zookeeper_mutations_and_insert_quorum_long.sql:8–21` 在副本 1 插入 12 行，`ALTER … DELETE … mutations_sync=2` 后直接数两个表，再查未完成变更；`.reference:1–3` 为 `9、9、0`。中间没有 SYNC。该用例还设 `insert_quorum=2`，它只影响先前插入，不是 DELETE 后的同步证明。
- **实际分片元数据**：`00975_indices_mutation_replicated_zookeeper_long.sh:50–63` 只在最开始同步；之后副本 1 CLEAR INDEX、MATERIALIZE INDEX，各自返回后直接在副本 2 查 `rows_read`。`.reference:1–6` 为 `4→6→4`。这比看 `system.mutations` 更接近查询是否真的切换了片，但两种 sync 都设 2，不能单独归因于其中一个。
- **轻量删除**：`02352_lightweight_delete_on_replicated_merge_tree.sql:6–25,33–44` 交替从两副本 DELETE，随后直接读另一边；`.reference:1–5` 为 `99、99、95、0、0`。虽显式 `mutations_sync=0`，默认轻量删除走另一设置，不能用它证明普通 `mutations_sync=0` 也等远端。
- **OPTIMIZE**：`01581_deduplicate_by_columns_replicated_long.sql:11,28–51` 用别名 `replication_alter_partitions_sync=2`。仅在 OPTIMIZE 前同步，副本 1 FINAL DEDUPLICATE 后直接查副本 2；`.reference:10,27,42` 同一键在副本 2 的计数 `3→2→1`。验证的是查询内容，不是只等任务创建。
- `01049_zookeeper_synchronous_mutations_long.sql:14–23` 虽建双副本，检查的是**副本 1** 的 `is_done`，不能拿来证明副本 2 可见。`00721_force_by_identical_result_after_merge_zookeeper_long.sql:19–23` 在 OPTIMIZE 后又做了 SYNC，也不能替代上一条证据。

### 反向与跳过证据，不能省略

- **`00623_replicated_truncate_table_zookeeper_long.sql:1–2,14–28`**：`no-shared-merge-tree: require sync replica, added new test`。初始 INSERT 和最后重插后都显式 SYNC；唯独中间 `TRUNCATE ... SETTINGS replication_alter_partitions_sync=2` 后直接查两副本。`.reference:4–5` 两个标题中间无数据。这强烈提示**至少该测试被排除时** SMT 的 TRUNCATE 不能照 RMT 假设远端立即读空。没拿到替代用例，无法确定是历史差异、需要额外同步，还是具体哪个阶段不同。不能从标签推出现在 `=2` 就只等全局提交。
- **`00502_custom_partitioning_replicated_zookeeper_long.sql:1–4,19–29,47–57,102–112`**：同样设别名 2，注释明确“After OPTIMIZE ... replicas must be in sync”，也在 DROP 后直接查另一个副本。SMT 跳过理由 `different synchronization`。一份测试混有 OPTIMIZE、DROP、DETACH，无法单独归因。`02486_truncate_and_unexpected_parts.sql:11–14` 是有额外 SYNC 的对照。`04740_alter_sync_wait_shutdown_and_cancel.sh:2,22–28` 测的是 RMT 拉复制日志被阻塞，不是 SMT 的确认协议。
- `04146_stop_pulling_replication_log_blocks_mutations.sql:2`、`04658_replicated_mutations_finish_time_zookeeper.sh:4` 排除 RMT 的每副本任务和收尾；`03047_on_fly_mutations_events_2.sh:3–4,34` 排除不同副本各有未重写数据片的假设。它们支持“共享执行一次”，没有说各副本内存集合瞬间一起切换。`02995_forget_partition.sh:32–33` 反而说明 DROP 不等并发 SELECT 持有的旧片从内存消失。
- **私有 CI 限制**：`tests/clickhouse-test:2868–2882,2996–3002,3921–3940,6204–6209,6477–6478,7158–7159,7564–7598` 区分 `--cloud`、替换 RMT 和私有跳过表。Cloud 测试显式给 `alter_sync=2`、`mutations_sync=2`，却跳过 `replica`、`zookeeper` 等标签；替换模式另看 `no-shared-merge-tree`。`queries-no-private-tests.txt` 在当前公开树中没有可核内容。上述正向用例是**可替换的公开预期**，不能声称私有 SMT 已跑过。`web/64:201` 则明确给出 04758 的私有失败记录，证据更强。

## 三、RMT 等待机制及其适用范围

- R:8616–8643 选择目标，`:743–763,800–855,889–917` 对各副本看 `is_active` 和 `mutation_pointer`，还要本地内存认为完成；失败、KILL 和失活不会默认为成功。`ReplicatedMergeTreeQueue.cpp:2545–2557,2605–2610` 在完成后推进指针。SMT 旧实例日志 `web/60:166–167,185–186` 有 `metadata_version` 和复数 `mutations_pointer`，**没有其更新时点或内容证据**。不能认定 `mutations_pointer` 必然只表示已加载，也不能直接把它当完成凭证。
- R:6720–6726 的 OPTIMIZE、`:7461,7496–7525` 的 DROP/TRUNCATE、`:7210–7221` 的结构与重写都走等待入口。`:7730–7786,7843–7877,7952–7999` 用 Keeper watch 先等拉入队列，再等对应项消失。**不是 HTTP 轮询，不是全队列清空，也不是只等全局提交。** SMT 没这条队列，不能照搬。R:9275,9830,9859 的跨表等待更被 SMT 明文例外覆盖。
- 26.8 RMT 的 R:7773–7786、8627–8643 只明确处理 1 和 2。`web/64:20–38,129–142,178` 讨论的 RMT 值 3 缺陷不能移植给 SMT。`Settings.cpp:5071–5081,5094–5104` 明写 SMT 的 3 只等活跃副本。正常 `=2` 与存在失活副本时 `=3` 的可观察差异，是反对只看一个共享完成标志的直接理由。
- `Settings.cpp:1018–1026`、`docs/reference/statements/{alter/index.mdx:76–79,optimize.mdx:34–37,truncate.mdx:23–28}`：`alter_sync=2` 失活等待默认 120 秒，0 不等，负数无限；届时仍未完成报 `UNFINISHED`。R:7811–7838 区分取消和失活。`mutations_sync=2` 失活时报 `UNFINISHED`、后台继续是 R:809–816,913–917 的同类处理，**无 SMT 私有时限痕迹**。`TRUNCATE ... SYNC` 不另作根证据，`ParserDropQuery.cpp:147–149` 对此有专门注释。

## 四、最简方案：删掉逐个反复问，不删等待条件

1. **先按命令和设置选等待对象。** 0、跨表三例外不联系远端；1 只等本机；纯结构用已有 `metadata_version`。普通写入、`SYSTEM SYNC REPLICA`、顺序读均不走远端“看到了吗”询问。`web/01:165` 说明 SYNC 只需取 Keeper 元数据；`docs/resources/changelogs/cloud/release-notes/25_12.mdx:216` 说明 SMT SYNC 不等其它查询。
2. **先在共享状态判断一次逻辑操作的完成**。变更按涉及分区和在途块判断；OPTIMIZE 按确实指派的任务是否提交；DROP/TRUNCATE 按本次边界是否已提交。再按需要等相应副本应用。若只实现第一步，停住 B 的虚拟分片更新，A 仍能共享提交；B 却可能继续读旧数据。因此第一步单独不能证明 `=2` 的强语义。
3. **只给需要远端确认的 2/3 留一个等待接口。** 目标副本复用本地更新完成通知，一次等待一组受影响分区，等本地实际切换到目标或后继后答复。无需逐片请求、串行轮询全部副本、每次写都在 Keeper 写进度，或用 HTTP 汇总所有副本历史 `latest_fail_reason`。若利用现有 interserver HTTP，只在显式等待时按目标并发请求；对端长等或按已有超时返回未完成，只重试尚未确认者。单次 HTTP 超时不等于副本失活。**这是实现建议，不是官方实证。** 若后续证实已有 Keeper 进度节点代表本地已应用，优先直接 watch，删除相应 HTTP 路径。
4. **不能把同一条旧片确认接口直接当成看见结果。** `ProfileEvents.cpp:1382–1385` 明确只说 outdated 的 HTTP 确认；`1398–1399` 只有 OPTIMIZE 同步/异步计数，`FailPoint.cpp:155,228` 只证明有变更等待。`web/04:56` 描述复制本身不要求副本通信。未找到 SMT 专用可见性 endpoint、报文、按副本分片进度节点或者通过 HTTP 收集所有失败的直接证据。旧读仍持有旧片不妨碍新查询已看到结果。失败只传递本次任务的有效错误，不能因别的副本曾失败但现已成功而报错。

**建议改核心稿 L637–658**：保留命令矩阵，但分别标“官方等待范围”“推断的副本应用点”“可替换传输”。TRUNCATE 和 DROP 明列 `00623`、`00502` 反向证据。对用户应说“我们按 2 等全部、3 等活跃实现；官方 SMT 是否用 HTTP、删除命令返回时是否已切换每个本地视图，尚未证实”。要区分两种语义，最有力的验收是阻塞 B 的本地更新，A 分别执行 `=1/2/3`，记录 A 是否返回、B 恢复前是否仍能直接读旧结果；再把 B 失活跑一组。自研实现通过只证明自己的行为，不证明官方闭源实现。
