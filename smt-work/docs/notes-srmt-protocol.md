# SimpleReplicatedMergeTree（PR #136245）的 Keeper 协议笔记

日期：2026-12-15（北京时间）。只读学习，没有编译、没有跑测试。
来源：`official-sources/srmt-pr136245/`，PR head `307f12d80a`（2026-12-15），作者 Alexey Milovidov，PR 还没合并。
PR 说明用 `gh pr view 136245` 取得；测试文件名用 `gh api …/files` 取得。

文件简称（都在 `srmt-pr136245/src/Storages/` 下）：

| 简称 | 文件 |
|---|---|
| H | `StorageSimpleReplicatedMergeTree.h` |
| C | `StorageSimpleReplicatedMergeTree.cpp` |
| E / Eh | `MergeTree/SimpleReplicated/SimpleReplicatedPartEntry.cpp` / `.h` |
| K | `MergeTree/SimpleReplicated/SimpleReplicatedMergeTreeSink.cpp` |
| P | `MergeTree/SimpleReplicated/SimpleReplicatedMergeTreePartitions.cpp` |
| M | `MergeTree/SimpleReplicated/SimpleReplicatedMergeTreeMerges.cpp` |
| U | `MergeTree/SimpleReplicated/SimpleReplicatedMergeTreeMutations.cpp` |
| T | `MergeTree/SimpleReplicated/SimpleReplicatedMergeMutateTask.cpp` |

下文“副本”指 SRMT 的一个 replica。我们方案里的“服务”对应它。

**一句话结论**：SRMT 只有一个全表共用的数据块集合 `parts/{分区}/{块名}`；每次修改是一个 Keeper 多操作；
块编号是一个节点上的比较并交换（CAS），在提交的同一个多操作里分配，所以“分配了但没提交”的块编号不存在。
这一条让它不需要块编号锁、不需要合并领取、不需要三步读。断线后结果靠 `replicas/{副本}/last_commit` 一次带版本的写判定。

---

## 1. Keeper 布局

依据：H:59-102（官方注释）、建表多操作 C:463-602、删表 C:747-835。

| 路径 | 类型 | 值 | 谁建 / 谁删 |
|---|---|---|---|
| `{t}` | 持久 | 空 | 第一个副本建表时建（C:489）；最后一个副本删表时删（C:812-815） |
| `{t}/metadata` | 持久 | `ReplicatedMergeTreeTableMetadata` 文本；节点版本 = 元数据版本 | 建表时建（C:490）；ALTER 改 |
| `{t}/columns` | 持久 | 列描述 | 同上（C:491） |
| `{t}/incompatible_alter` | 持久 | 最近一次删列、改名类 ALTER 的元数据版本，初值 `"0"` | 建表建（C:492）；INSERT 提交时检查它的版本（P:337） |
| `{t}/block_number` | 持久 | 最后分配的块编号，初值 `"-1"`；**全表共用一个** | 建表建（C:494）；每次分配做 CAS（C:2621） |
| `{t}/lost_part_count` | 持久 | 丢失块计数，初值 `"0"` | 建表建（C:495）；删丢失块的多操作加一（C:2443） |
| `{t}/parts/{分区}` | 持久 | 空 | INSERT 前 `createIfNotExists`（P:143）；“建后永不删” |
| `{t}/parts/{分区}/{块名}` | 持久 | `SimpleReplicatedPartEntry` 文本（第 1.1 节） | INSERT、合并、变更、删除标记建；合并、删除替换掉 |
| `{t}/blocks/{block_id}` | 持久 | 块名 | INSERT 多操作建（P:330）；清理和删分区删 |
| `{t}/mutations` | 持久 | 空；**数据版本**在增删变更时被 `set("", -1)` 改动（U:488、U:770） | 建表建 |
| `{t}/mutations/{%010d 版本}` | 持久 | 变更命令、ALTER 前的元数据 | `createMutation` 建（U:468-500）；`KILL` 或清理删 |
| `{t}/replicas` | 持久 | 空 | 建表建；最后一个副本删表时删（C:759） |
| `{t}/replicas/{r}` | 持久 | 空 | 建副本多操作建（C:592）；DROP TABLE、`SYSTEM DROP REPLICA` 递归删 |
| `…/{r}/host` | 持久 | 地址（拉块用） | 建副本建；启动时改（C:1436） |
| `…/{r}/is_active` | **临时** | 本实例身份串 `active_node_identity` | `activateReplica` 建（C:1427-1449）；会话结束或 `partialShutdown` 时删 |
| `…/{r}/metadata_version` | 持久 | 已应用的元数据版本 | 建副本建；应用 ALTER 后改 |
| `…/{r}/mutation_pointer` | 持久 | 本副本做完的最后一个变更版本 | 建副本建，初值空串 |
| `…/{r}/last_commit` | 持久 | 本副本上一次分配块编号的事务的首个块编号；或 `"abandoned N"` | 建副本建，初值空串（C:596）；**只有本副本写** |
| `…/{r}/delay_start_time` | 持久 | 落后开始时间，0 = 不落后 | 第一次报告落后时建 |
| `{t}/dropped` | 持久 | 空 | 最后一个副本删表的多操作建（C:760） |
| `{t}/dropped/lock` | **临时** | 空 | 同一多操作建（C:761），持有者负责删光表节点 |

没有的东西（和 RMT、和我们方案对比）：没有 `log`、`queue`、每副本的 `parts`、`block_numbers/{分区}/block-*` 临时顺序锁、
`quorum`、`leader_election`、合并领取节点。整张表没有一个顺序节点（sequential）。

### 1.1 数据块条目 `SimpleReplicatedPartEntry`（Eh:25-112，序列化 E:66-110）

类型四种（Eh:27-40）：`Insert`、`Merge`、`Mutate`、`Drop`（删除标记）。主要字段：

- `creator`：建条目的副本。`source_parts`：合并、变更的来源（这些来源的节点在同一多操作里被删）。
- `merge_type`、`deduplicate`、`cleanup`、`part_type`、`storage_type`：让各副本做出同格式的结果。
- `mutations_version`：分配变更时 `mutations` 节点的版本（Eh:69-73）。
- `detach`：删除标记要不要把块拷到 `detached`。`block_ids`：INSERT 一起登记的去重编号。
- `part_header`：列哈希 + 未压缩数据校验和。**空 = 还没人做出这个块**；第一个做完的副本写入（Eh:81-84）。
- `replicas`：有这个块的副本。对 `Drop` 是“已处理这个标记的副本”（Eh:86-88）。
- `replicas_with_sources`、`replicas_with_some_sources`：合并时谁有来源数据，给 quorum 和落后时间用。

文本格式，第一行 `format version: 1`（E:70）。每个块一个节点，和副本数无关。

---

## 2. INSERT

### 2.1 流水线（K:257-380）

1. `consume` 按分区切块，每个分区写一个临时块（K:107、K:163）。
2. `finishDelayedChunk` 把**一个块的全部分区**交给一次 `commitNewParts`（K:290-291）：多分区写入原子。
3. 返回冲突的去重编号时，过滤掉重复行，重写剩下的临时块，再提交（K:312-376）。

### 2.2 块编号：一个节点的 CAS，放在提交多操作里（C:2563-2790）

`commitWithBlockNumbers(count, make_requests, …)` 的步骤：

1. 加本副本的 `commit_mutex`（C:2574）。**同一副本同一时刻只有一个分配**（H:498-500 说并发也只是互相冲突）。
2. 当前值来自缓存 `cached_block_number`（值, 版本）。没有缓存才读节点（C:2602-2606）。
3. 多操作前两条是自己的，然后才是调用者的请求：
   ```cpp
   ops.emplace_back(zkutil::makeSetRequest(block_number_path, toString(last_block_number + static_cast<Int64>(count)), version));   // C:2621
   ops.emplace_back(zkutil::makeSetRequest(last_commit_path, toString(first_block_number), last_commit_version));                  // C:2624
   ```
4. 成功：用返回的新版本更新两个缓存，不再读（C:2754-2761）。下一次 INSERT 不读 Keeper，**一次往返**。
5. 第 0 条失败（`ZBADVERSION`）= 别的副本分配了编号：清缓存，重来（C:2764-2772）。
6. 第 1 条失败 = `last_commit` 版本变了（上一次“结果不明”的事务后来提交了）：重读版本，重来（C:2774-2783）。
7. 其它条失败：返回错误码和调用者请求的下标（C:2785-2786）。

冲突处理：没有退避，也没有次数上限（第 5、6 步直接 `continue`）。只有一个保护：
如果本地已经有用这个编号的块，`make_requests` 返回 false；同一编号第二次还这样，就抛 `DUPLICATE_DATA_PART`（C:2627-2638）。
**推断**：多台服务高频并发写入时，`block_number` 会成为热点；SRMT 靠“缓存 + 每副本串行”减轻，没做更多。

### 2.3 `commitNewParts` 的多操作内容（P:82-553）

在 `make_requests` 回调里（P:275-343）：

1. `set_new_names`：块名用分到的编号，`min_block = max_block = first + i`（P:191-213）。
2. `rename_parts_to_their_places`：**在多操作发出之前**把临时目录改成正式名字，放进本地事务，但不可见（P:243-263）。
   本地已有同编号的块就返回 false（P:254，见 2.2 的保护）。
3. 每个块：建 `parts/{分区}/{名}`，条目 `type=Insert`、`replicas=[自己]`、带 `part_header`（P:295-307）。
   所以“谁有这个块”的登记和块的创建是同一个事务（P:172-178 注释）。
4. 每个去重编号：建 `blocks/{id}`，值是块名（P:330）。如果这个编号指向已删除的块，先删再建（P:316-328，见 2.5）。
5. 有元数据版本要求时，检查 `incompatible_alter` 的版本（P:335-339）。

提交成功后，在 `state_mutex` 下让块可见（P:480-525）。注意：
```cpp
/// Note: the part is not added to `common_parts` here. It will get there when the partition is listed from Keeper,   // P:517
```
自己写的块**不直接进内存里的公共集合**，等列分区时才进。这是第 3 节安全论证的前提。

### 2.4 断线后的判定：`last_commit`（C:2661-2749，H:759-775）

多操作抛连接类错误（`isHardwareError`）时：

1. 清掉两个缓存（C:2663-2665）。
2. 定两个值：`committed_record = toString(first_block_number)`，`abandoned_record = "abandoned " + committed_record`（C:2680-2681）。
3. 退避重试，最多 10 次，间隔 `100 × 2^min(n,6)` 毫秒（C:2585、C:2690）。
   会话没恢复就触发 `restarting_task` 等新会话（C:2701-2705）。
4. 用新会话写 `last_commit = abandoned_record`，**检查的版本就是事务检查的那个 `last_commit_version`**（C:2710）。
   - 写成功：事务没提交，而且再也不能提交（它检查的版本已经被这次写改掉）。回到循环开头重做（C:2711-2715、C:2748）。
   - `ZBADVERSION`：读节点值（C:2721）。
     - 值 = `committed_record`：事务已提交，返回成功（C:2722-2727）。
     - 值 = `abandoned_record`：是自己上一次“放弃写”成功了但回复丢了，按没提交处理（C:2729-2733）。
     - 其它值：抛 `UNKNOWN_STATUS_OF_INSERT`，提示可能有另一台服务冒充同一副本（C:2735-2739）。
5. 10 次都判不出：抛 `UNKNOWN_STATUS_OF_INSERT`（C:2687-2688）。

为什么两次写只有一次能成功：事务和“放弃写”都对 `last_commit` 做“带同一版本 v 的写”。
Keeper 按顺序执行，先到的那个把版本变成 v+1，后到的必然 `ZBADVERSION`。官方注释（C:2667-2676）：
```text
So the result is decided by a write to the record of the last transaction of this replica with a check of the version
that the transaction has checked: only one of the two writes can succeed.
- If this write succeeds, the transaction was not committed, and it will never be: it can be done again.
- Otherwise the version was changed by the transaction, so it was committed, and the record has its block number.
```
为什么不看事务建的节点：它们可能已被别的副本删掉（块被 `DROP PARTITION` 删了，标记被全部副本处理后删了），见 C:2669-2671。
所以即使“块已被别的副本删掉”，判定照样正确：看的是本副本自己的记录，别人不会改它。

本地块怎么处理（每种结果）：

| 结果 | 本地块 |
|---|---|
| 成功 | 提交本地事务，可见（P:519）；块落在已删范围就回滚（P:494-501） |
| 去重冲突 | 改回临时状态（P:349-351），过滤后重写 |
| 确认没提交（放弃写成功） | `undo_requests` 在释放 `commit_mutex` 前把块改回临时状态（C:2577-2582），换编号重做 |
| 10 次判不出 | 同上改回临时状态，随查询删掉。若其实已提交，Keeper 里留下“只有本副本登记、本副本没有”的块，之后按丢失块处理（第 6.4 节） |

故障点 `simple_replicated_merge_tree_insert_lose_parts_after_commit` 模拟“提交后本地丢块”（P:268-270、P:291-292）。

### 2.5 去重（P:347-457、P:555-822、P:1105-1194）

- 冲突时（`ZNODEEXISTS` 落在去重请求上，P:356），列出全部已存在的编号，交给 `ensureDuplicatesAreNotLost`。
- 只有“去重编号指向的块的数据确实还在”才算重复（P:563-569）：
  - 块还在公共集合，本副本有它或有覆盖它的块 → 重复（P:637-639）。
  - 块不在，但被合并、变更的结果覆盖（`isPartRemovedFromCommonSet` 返回 false）→ 重复（P:624-627）。
  - 块被删（只剩删除标记或什么都没有）→ **不算重复**，记进 `blocks_of_removed_parts`，新事务里删旧编号再建（P:629-635、P:318-328）。
  - 块是本副本写的、只有本副本登记、本副本却没有 → 当丢失块删掉，重新写入（P:662-670）。
  - 别的副本写的、本副本没有：数据完全相同就“按那个块的名字存下”（P:672-785）；否则等本副本拉到它（P:792-821），超时报错。
- `removeBlocksOfRemovedParts`（P:1105-1194）只删“值（块名）落在被删范围里”的编号；
  多操作带 `check block_number 版本`（P:1149）：期间有任何新分配就重读，因为新编号只能由分配块编号的事务建。
- 清理旧编号 `clearOldBlocksInKeeper`（C:4651-4803）：按 `replicated_deduplication_window`（条数）和 `…_window_seconds`（时间）；
  删前重读创建时间（`ctime`），同样带 `check block_number 版本`，防止删掉“删后又被重建”的新编号（C:4718-4727）。

---

## 3. 合并和变更

### 3.1 怎么选（M:223-397）

- 只在“没有要获取的块”时才分配新合并（C:2845-2850、C:2863-2889）。
- 在 `state_mutex` 下，用**内存里的状态**选，不读 Keeper（M:236-307）。候选必须在内存公共集合里（M:114）。
- 判定 `SimpleReplicatedMergePredicate::canMergeParts`（M:134-205）：同分区；当前变更版本相同（M:160-165）；
  **两块之间在公共集合里没有别的块，也没有删除标记**（`areAdjacentInCommonSet`，M:169-172）；空隙里没有更高层级的旧块（M:176-200）。
- 分区内全合并（`OPTIMIZE FINAL`）要求本副本有该分区全部块（M:91-104）。
- 记下 `mutations_version = mutations_node_version`（M:307）。

### 3.2 安全论证（H:104-119，原文全文）

```text
A replica assigns merges by its state in memory, which can be obsolete. Why it cannot break the common set of parts:
- a part gets into the set of common parts in memory only when its partition is listed from Keeper (the listing is a consistent
  snapshot), or as a result of a merge or a mutation that is assigned by this replica from the parts of that set.
  In particular, a part that is inserted by this replica is not added to the set directly;
- new parts always get block numbers that are greater than all existing block numbers, and there are no block numbers
  that are allocated but not committed. So every part that the replica does not know about has greater block numbers
  than all parts of its set, and it cannot be between two parts that are adjacent in the set;
- the transaction that assigns a merge removes the nodes of the source parts, so it fails if one of them is already replaced or removed;
- the transaction checks the version of the `mutations` node, so the replica knows all mutations
  that have to be applied to the source parts, and it does not merge the parts with different sets of applied mutations.

A mutation of a part is assigned in the same way, and its transaction checks the version of the `mutations` node as well:
the result part gets the version of the last mutation that the replica knows, so the replica must know all mutations before it.
That version of the node is written to the entry of the part, and another replica produces the part only when it has loaded
the mutations of that version or of a newer one. Then it applies the same mutations, except for the ones that were killed
in the meantime (if the results differ because of it, the replica fetches the part from the replica that was the first).
```

### 3.3 合并事务（M:331-357、C:2361-2402）

`prepareReplacementOfSourceParts` 先读每个来源条目，然后：
```cpp
ops.emplace_back(zkutil::makeRemoveRequest(paths[i], responses[i].stat.version));   // C:2383 来源按读到的版本删
```
再加：
```cpp
ops.emplace_back(zkutil::makeCreateRequest(getPartPath(new_partition_id, new_part_name), entry.toString(), zkutil::CreateMode::Persistent)); // M:353
ops.emplace_back(zkutil::makeCheckRequest(zkutil::joinZooKeeperPath(zookeeper_path, "mutations"), mutations_version));                    // M:356
```
- 合并**不分配块编号**，不写 `last_commit`。结果名由来源决定。
- 结果条目：`type=Merge`、`source_parts`、合并参数、`part_type`，`part_header` 为空，`replicas` 为空；
  `replicas_with_sources` 由来源条目算出（C:2387），删掉已不存在的副本（C:2391-2398）。
- **分配在先，执行在后**。条目只是“怎么做出这个块”的说明。

冲突处理：多操作失败（来源被别人替换、删除，或 `mutations` 版本变了）→ 标记要重列该分区和变更、触发同步，本轮放弃（M:361-376）。
没有退避、没有领取节点。断线时多操作抛异常，由外层 `scheduleDataProcessingJob` 吞掉（C:2894-2901）；
结果（成功或失败）下一次列分区自然知道。**推断**：合并不需要 `last_commit`，因为合并结果节点没有“回复丢失后重复提交”的风险，
同一组来源只能被替换一次。

### 3.4 执行和结果节点（C:3740-3806、C:2143-2172、T:343-421）

1. 有全部来源的副本自己做合并（C:3162-3169）；没有来源或 `always_fetch_merged_part` 时去拉（C:3170-3190）。
2. 做完先比对：条目已有 `part_header` 就必须相同，否则抛错，删掉临时块，改为拉别人的（C:3750-3758、C:2160-2161）。
3. 先改名到正式位置，再 `registerReplicaForPart`：带版本地把自己加进 `replicas`；没人做过就写入自己的 `part_header`（C:2174-2229）。
4. 登记成功才可见；块落在已删范围就回滚并撤销登记（C:3792-3803）。

结果节点内容 = 3.3 的条目 + 第一个完成者写的 `part_header` + 逐步加入的 `replicas`。

### 3.5 变更

- 建变更：`commitWithBlockNumbers(1, …)`，变更版本 = 分到的块编号；同一多操作 `set mutations ""` 改版本、建 `mutations/{%010d}`（U:468-500）。
- 分配某块的变更：同 3.3，条目 `type=Mutate`，写入 `mutations_version`（M:497-518）。
- 别的副本只有在 `mutations_node_version >= entry.mutations_version` 时才自己做（C:3143-3160）。
- 清理：所有副本 `mutation_pointer` 都过了的变更才删（U:826-863）。

---

## 4. DROP/DETACH PARTITION、DROP PART、TRUNCATE

### 4.1 删除标记

- 名字：`MergeTreePartInfo(分区, min, max, MAX_LEVEL, MAX_BLOCK_NUMBER)` 的块名，即 `isFakeDropRangePart`（C:418-435）。
- 值：`type=Drop` 的条目，带 `detach`、`creator`；`replicas` = 已处理的副本。
- 标记只按块编号范围覆盖，不比较变更版本（C:437-447）。

### 4.2 DROP/DETACH PARTITION、TRUNCATE（P:1196-1318、P:1552-1575）

在 `commitWithBlockNumbers(1, make_requests, …)` 里（P:1277）：

1. 列每个分区的子节点（在回调里列，P:1225-1240）。
2. 删每个普通块节点（版本 `-1`，P:1254）；旧标记留着（P:1238-1252）。
3. 建标记，范围 `[0, N]`，N 是这次分到的块编号（P:1262-1264）。

注释说明为什么列表是完整的（P:1220-1222）：分配成功说明从读到块编号起没有任何新分配，所以列表之后没有新块插入。
失败：块被合并替换（`ZNONODE`）→ 重来，最多 100 次（P:1282-1284）。

- `TRUNCATE` 和 `DROP PARTITION ALL` = 对全部分区调一次，**一个事务**（P:1559-1575）。
- 请求大小：一个分区（或全表）的全部块节点在**一个多操作**里。PR 说明原话：“`DROP PARTITION` and `TRUNCATE` remove the nodes of all parts
  of a partition by one transaction, so they are limited by the maximum size of a request to Keeper”。
  26.8 的 Keeper `max_request_size` 默认 0（不限，`ClickHouse-v1/src/Coordination/CoordinationSettings.cpp:57`）；别的上限（客户端、Raft 日志）没核实。
- 之后：删去重编号（P:1294-1295）；同步本副本（P:1313）；`alter_sync >= 2` 等其它副本处理完（P:1316-1317、P:1320-1386）。

### 4.3 DROP PART（P:1388-1438）

一个多操作：`remove 块节点(-1)` + `create 标记[min,max]`（P:1406-1408）。**不分配块编号**。块不在就报 `NO_SUCH_DATA_PART`。

### 4.4 副本怎么处理标记（P:1440-1528）

1. 按 `max_block` 排序，按创建顺序处理（P:1446-1456）。理由：先删块后 DETACH 分区，不能拷那个块；先 DETACH 后 DROP，必须拷。
2. 在 `state_mutex` 下 `addRemovedRange`（P:1481）：之后任何落在范围里的块都不能加进本地可见集合（加块都要先查范围，C:3543、P:494）。
3. `detach` 且本副本还没登记 → 拷进 `detached`（P:1486-1495）。只读盘不拷。
4. 从本地可见集合移除范围内的块（P:1500-1513）。
5. 在标记条目里登记自己（P:1520）。

### 4.5 什么时候删标记（C:4582-4649）

全部满足才删：
- `replicas/` 下**每个**副本（包括不在线的）都已登记在标记里（C:4620）；
- 范围内块的去重编号都删掉了（C:4640）。原因（C:4627-4635）：标记删了以后两边的块可以合并，合并结果覆盖被删块的编号，
  留下的去重编号会被误当成“数据还在”。
- 删标记带版本（C:4645）。

和后续操作的关系：
- 合并：标记在内存公共集合里，`areAdjacentInCommonSet` 不让跨标记合并（M:169）。标记删了才能合。
- INSERT：新块编号一定 > N，不受影响。去重编号指向被删块时，按“不重复”重写（第 2.5 节）。
- 内存里的范围在标记删后还保留，直到范围内没有正在获取的块（C:1764-1803）。

---

## 5. 副本怎么跟上变化

- 监听：`parts` 子节点列表一个监听（C:1627）；**每个分区一个监听**（C:1658-1669）；`mutations`、`metadata` 各一个。
  回调只设“哪里变了”的标记并唤醒 `sync_task`（C:1452-1472）。兜底每 30 秒一轮（C:152）。
- 列分区：`getChildren` 一次返回分区的全部块名，是一致快照。每批 100 个分区异步发（C:1655-1702），直接整体替换内存
  `common_parts[分区]`（C:1700）。**只列名字，不读条目值**；条目只对“缺的块”才读（`loadEntriesOfNewMissingParts`，H:665-667）。
- `reconcileParts`（C:1705-1808）：
  - 公共集合里的块，本地有 → 好；本地有覆盖它的块 → 跳过（内存落后，C:1731-1738）；否则记进 `missing_parts`。
  - 不在公共集合的缺块 → 忘掉（被替换时把“落后起始时间”转给新块）。
  - 没处理过的删除标记 → `processDropMarkers`。
- **本地块只有两种被移除的方式**：被删除标记移除（4.4），或被新加入的覆盖块替换（`renameTempPartAndReplaceUnlocked`，C:3565、C:3818）。
  “Keeper 列表里没有”本身**不会**让本地块消失。原话（C:2411-2413）：“nothing but a marker makes a replica remove a part that is in its working set”。
- 缺块的获取（`selectPartTask`，C:2904-3233）：每块独立退避，100 毫秒到 60 秒（C:155-157、C:2935-2947），和 Keeper 有没有变化无关。
- 自己写的块：可见在提交后立即发生（本地集合）；进内存公共集合要等下一次列分区（P:517，见 3.2 第一条）。

---

## 6. 副本生命周期

### 6.1 建表、建副本（C:463-629）

1. 一个多操作建表的全部节点（C:486-500）。已存在且有 `dropped` → 先删残留或等 `dropped/lock` 消失（C:519-532）。
2. 已存在 → 比对结构（C:542-582），然后 `removeReplicaFromPartEntries`：把同名旧副本从所有条目里删掉（C:631-745），
   每批多操作带 `addCheckNotExistsRequest(replica_path)`（C:681），防止和同时建同名副本的服务打架。
3. 建副本多操作：`replicas/{r}`、`host`、`metadata_version`、`mutation_pointer`、`last_commit` + `check metadata 版本`（C:591-597）。
4. 本地已有数据块但 Keeper 没有表 → 报错（C:475-480）。

### 6.2 启动、重启（C:901-952、C:1255-1375）

- `restartingTask`：会话过期或处于只读 → `partialShutdown` 后 `tryInitializeReplica`；只读时每 10 秒重试（C:1272-1296）。
- `tryInitializeReplica`：副本节点不在 → 永久只读，提示删表重建（C:1321-1327）；比对结构；
  `activateReplica`：删掉本实例旧会话留下的 `is_active`（按内容比对，C:1432），多操作建 `is_active` + 改 `host`（C:1434-1436）。
  已存在报 `REPLICA_IS_ALREADY_ACTIVE`。
- 首次全量同步，`checkPartsOnStart`（C:1810-1895）：本地块在公共集合 → 补登记，校验和不同就移到 `detached/unexpected_*`；
  不在也不被覆盖 → 移到 `detached`（只读盘只从内存去掉）。
- **不重置块编号缓存**，也不加 `commit_mutex`：正在判定断线结果的查询可能在等这次初始化（C:1352-1354）。

### 6.3 会话丢失

- `partialShutdown`（C:1011-1022）：`is_readonly=true`，停同步和清理任务，删 `is_active`。
- 只读时：写入、分区操作被 `assertCanWrite` 拒绝；**读查询不拦**（`read` 只拒绝 `select_sequential_consistency`，C:4343-4349）。
- `getAbsoluteDelay` 在没会话时按“上次成功同步到现在”计（H:260-264），`Distributed` 表据此不把它当新副本（测试 06035、05994）。

### 6.4 丢失块（C:2404-2487、C:3005-3015、C:3098-3105）

- 条件 A：块类型 `Insert`、`creator` 是自己、`replicas` 只有自己、本地没有 → 本副本写完没落盘就挂了。
- 条件 B：`Insert` 块，现存副本里没有任何人有它。
- 处理 `removeLostInsertedPart`：一个多操作 = `set lost_part_count+1（带版本）` + `remove 块节点（带版本）` + `create 标记（detach=true）`（C:2443-2445）。
  计数冲突重试 10 次（C:2451-2452）。之后删它的去重编号，让数据能重新写入（C:2482）。
  用标记而不是直接删：已经拉到这个块但还没登记的副本，靠标记才会移除它，并留一份在 `detached`（C:2408-2416）。

### 6.5 DROP TABLE、SYSTEM DROP REPLICA、最后一个副本（C:747-876、C:1024-1052）

- DROP TABLE：先 `shutdown`，递归删自己的副本节点，再 `removeTableFromKeeperIfNoReplicas`，最后删本地数据（C:1024-1052）。
- `SYSTEM DROP REPLICA`：对方 `is_active` 存在就拒绝；递归删；同样检查是否最后一个（C:861-876）。
- 最后一个副本：一个多操作（C:758-761）：
  ```cpp
  ops.emplace_back(zkutil::makeRemoveRequest(replicas_path, -1));                                   // 还有子节点就 ZNOTEMPTY
  ops.emplace_back(zkutil::makeCreateRequest(dropped_path, "", zkutil::CreateMode::Persistent));
  ops.emplace_back(zkutil::makeCreateRequest(drop_lock_path, "", zkutil::CreateMode::Ephemeral));
  ```
  成功的那个查询独占删除权，删光其它子节点，最后一个多操作删 `dropped/lock`、`dropped`、表根（C:790-835）。
  中途中断：`dropped` 留着，下一个在这个路径建表的查询抢 `dropped/lock` 接着删（C:837-859）。
- 删副本后它的名字还留在条目里；新建同名副本前统一清掉（6.1 第 2 步）。条目里的已删副本在拉块、比对时被过滤（C:3088-3096、C:2147-2155）。

---

## 7. SYSTEM SYNC REPLICA 和 `select_sequential_consistency`

`waitForReplicaToSync`（C:3879-4024，H:226-236）：

1. 设 `everything=true`，做一次完整同步（C:3898-3902）。
2. `PULL`：到此返回（C:3905）。
3. 取**这一刻**的缺块列表作为要等的集合（C:3912-3922）。等的是“和这些块相交的缺块都没了”，所以块在等待期间被别人再合并也能结束（C:3998-4020）。
4. `LIGHTWEIGHT`：本副本已有全部来源的缺块不等（C:4002）。`STRICT` = 默认。
5. `FROM r1,r2`：只等“这些副本有数据”的块；块被替换就顺着结果条目的 `replicas_with_some_sources` 追（C:3924-3985）。
6. 超时返回 false。等之前 `retryPostponedPartsNow`，不等退避。

`select_sequential_consistency`：`read`、`totalRows`、`totalRowsByPartitionPredicate` 一律抛 `NOT_IMPLEMENTED`（C:4347、C:4385、C:4401）。理由（C:4343-4346）：
Keeper 里没记录哪些块是带 quorum 写入的，副本分不清自己哪些块已达到 quorum、缺哪些；忽略设置会返回本应隐藏的数据，所以直接拒绝。

---

## 8. “共享存储”的初级支持（H:121-129、C:3577-3705）

做了什么：
- 需要某个公共块时，先在本表各盘上找同名目录（`existsDirectory`，C:3592-3603）；只读盘先刷新文件列表，最多每秒一次（C:164、C:3597）。
- 找到就加载，和条目的 `part_header` 比对校验和；不同就不用（C:3647-3672）。
- 条目还没人做出来（`!entry.isProduced()`）就先不用，之后再看（C:3676-3681）。
- 加进本地可见集合后再登记自己（C:3684-3701）。
- 只读盘副本：不写、不删、不分配合并（C:2856）、不拷 `detached`；旧块只从内存去掉（C:4567-4574）。

局限（H:125-129 原文要点）：
- 副本在存储上的操作**没有协调**，只能有一个副本写；系统不检查这一点。
- 多个写副本会互相破坏：同名临时目录、删旧块、删已删除表的数据。
- 写副本删旧块、删表数据时，只读副本可能还在用。
- 要防护需要“存储有一个所有者、所有副本都知道它”，不在这次范围内。
- 认块只靠名字 + 校验和比对，没有块身份。
- 测试只有一个：05989（两个副本共用 `s3_plain_rewritable` 盘）。

---

## 9. 故障点和测试

故障点（PR 加在 `src/Common/FailPoint.cpp`，共 23 个，名字前缀都是 `simple_replicated_merge_tree_`）：

| 名字（去前缀） | 类型 | 位置 | 测什么 |
|---|---|---|---|
| `connection_loss_before_commit` | ONCE | C:2646 | 提交请求没发出（断线） |
| `connection_loss_after_commit` | ONCE | C:2654 | 提交成功但回复丢了 |
| `pause_before_checking_commit` | PAUSEABLE_ONCE | C:2707 | 判定结果前暂停，期间别人删掉块 |
| `insert_lose_parts_after_commit` | REGULAR | P:270 | 提交后本副本丢了块 |
| `insert_fail_between_parts` | ONCE | P:507 | 多分区写入，第一个块已可见时失败 |
| `insert_fail_after_commit` | ONCE | P:526 | 提交后（如等 quorum 时）失败 |
| `fail_after_registering_duplicate` | ONCE | P:766 | 按已有块名存重复数据，登记后失败 |
| `pause_after_registering_duplicate` | PAUSEABLE_ONCE | P:764 | 同上，登记后暂停，期间被合并 |
| `keeper_error_while_waiting_for_quorum` | ONCE | P:878 | 等 quorum 时 Keeper 出错 |
| `pause_before_quorum_of_duplicates` | PAUSEABLE_ONCE | P:450 | 重复写入等原写入 quorum 前暂停 |
| `pause_before_removing_blocks` | PAUSEABLE_ONCE | P:1294、P:1426 | 删块之后、删去重编号之前暂停 |
| `pause_before_processing_removed_ranges` | PAUSEABLE_ONCE | P:1443 | 处理删除标记前暂停 |
| `pause_before_adding_fetched_part` | PAUSEABLE_ONCE | C:3478 | 拉块后加入前暂停（期间删分区） |
| `keeper_error_after_adding_fetched_part` | ONCE | C:3506 | 拉块加入后登记前断线 |
| `pause_before_registering_fetched_part` | PAUSEABLE_ONCE | C:3514 | 拉块加入后登记前暂停（期间被当丢失块删） |
| `keeper_error_on_registering_replica` | ONCE | C:2209 | 登记自己时断线 |
| `pause_before_removing_lost_part` | PAUSEABLE_ONCE | C:2427 | 判定丢失后、删之前暂停 |
| `pause_before_removing_old_blocks` | PAUSEABLE_ONCE | C:4774 | 清旧去重编号时暂停，期间编号删后重建 |
| `session_expired` | REGULAR | C:1270、C:1307 | 会话丢失且拿不到新会话 |
| `pause_after_dropping_replica` | PAUSEABLE_ONCE | C:873 | 删副本后、判断最后一个前暂停 |
| `pause_before_removing_table_nodes` | PAUSEABLE_ONCE | C:785 | 抢到删除权后、删表节点前暂停 |
| `postpone_applying_metadata` | REGULAR | U:1361 | 推迟应用新元数据 |
| `pause_before_mutations_snapshot` | PAUSEABLE_ONCE | U:943 | 查询取变更快照时暂停 |

新增无状态测试（文件名，`.sql`/`.sh`）：05979 basic、05980 merges、05981 mutations、05982 alter、05983 partitions、05984 replicas、
05985 quorum、05986 concurrent、05987 duplicates、05988 lost_insert、05989 shared_storage、05990 quorum_after_merge、
05991 replica_status、05992 quorum_some_sources、05993 drop_partition_during_fetch、05994 distributed_stale_replica、
05995 backup、05996 block_of_removed_part、05997 drop_alter_sync_active、05998 engine_replacement、
05999 sequential_consistency、06000 quorum_keeper_error、06001 attach_block_of_removed_part、06002 insert_during_removal_of_blocks、
06003 time_series、06004 mutation_wait、06005 attach_identical_parts、06006 lightweight_update_modes、
06007 fetched_part_registration_retry、06008 quorum_after_part_is_visible、06009 ttl_merge_times、06010 unsupported_settings、
06011 quorum_after_replica_recreated、06012 interrupted_insert_keeps_part、06013 reinserted_block_is_not_expired、
06014 mutation_finished_during_snapshot、06015 concurrent_duplicate_inserts、06016 database_backup、06017 restore_is_experimental、
06018 restore_keeps_engine、06019 commit_status_after_connection_loss、06020 commit_record、06021 cleanup_of_recreated_block、
06022 refreshable_view_target、06023 insert_interrupted_between_parts、06024 lost_part_count、06025 repeated_drop_partition_sync、
06026 removals_on_stale_replica、06027 conversions_of_later_mutations、06028 repeated_drop_partition_removes_local_parts、
06029 merge_of_parts_with_queued_alters、06030 optimize_waits_for_another_replica、06031 blocks_of_removed_part_and_merge、
06032 stop_replication_queues_mutation、06033 lost_part_fetched_by_another_replica、06034 restore_with_shared_merge_tree_setting、
06035 delay_without_session、06036 attach_full_definition、06037 lost_part_and_new_block、06038 optimize_waits_for_replaced_part、
06039 replacement_setting_and_explicit_engine、06040 relative_delay、06041 delay_of_replaced_missing_part、
06042 insert_retry_in_several_partitions、06043 mutation_removed_during_snapshot、06044 dependent_view_reads_source、
06045 delay_of_parts_merged_while_detached、06046 attach_partition_after_lost_attached_part、
06047 synchronous_mutation_removed_by_cleanup、06048 concurrent_drop_of_last_replicas、06049 insert_during_shutdown、
06050 duplicate_with_other_compression。（全名前缀 `simple_replicated_merge_tree_`；同号段的 05995/05998 另有 3 个无关测试。）

对我们最有用的：06019、06020（断线判定）、05996、06001、06002、06031、06037（去重和删除标记）、06025、06028（重复删分区）、06048（删表竞争）、05989（共享盘）。

---

## 10. 对我们的启示

前提差别：SRMT 每个副本有自己的数据，块靠拉取或自己合并得到；我们所有服务共用 S3 上的一份数据。
所以凡是“副本自己有一份”的机制（拉块、quorum、校验和比对、丢失块）多数不适用；凡是“Keeper 里公共集合怎么改”的机制大多能直接用。
下表“直接用 / 改造 / 不适用”是我的判断；标“推断”的是没有在代码里验证过的设想。

| SRMT 机制 | 结论 | 对我们方案的改动 | 解决的外审意见 |
|---|---|---|---|
| 全表一个 `block_number`，CAS 写在提交多操作里（2.2） | **直接用** | 删掉 `/block_numbers/<分区>/block-*` 临时锁、`getCommittingBlocks`、`clearLockedBlockNumbersInPartition`、DROP 第 2 步“取消在途写入” | A-4、O-8（父节点删除问题不存在）；O2-9 场景一（没有锁可互删）；O-22、O2-19、O2-24（不需要三步读，见下行） |
| “没有分配未提交的编号”+ 只从一致列表进内存的安全论证（3.2） | **直接用** | 合并判定只用内存集合 + 相邻检查；去掉三步读和 `sync` | O-22、O2-19、O2-24、A-8（跨会话三步读）、A-二-3 |
| `last_commit` 带版本写判定断线结果（2.4） | **改造后用** | 每个服务每表一个 `replicas/<服务>/last_commit`；提交多操作加一条 `set last_commit=首编号（带版本）`；认领改成“写 `abandoned N`（同版本）”。不看 `/manifests` 是否存在，不读 `ephemeralOwner`，不删别人的锁。**改造点**：SRMT 只在内存里记版本；我们要跨进程重启，待定记录里必须存 `首编号 + last_commit 版本 + 对象列表` | O2-1、O2-2、O2-3、O2-6、A-3（旧请求迟到被版本挡住，不用 `check_session_valid`，**推断**两者可并存）；O2-4 部分（对象列表仍要写进待定记录） |
| 提交前先把块改名到正式位置，失败在 `commit_mutex` 内改回临时（2.3） | **改造后用** | 我们“改回临时”不能删对象；只在“放弃写成功”后删私有对象 | O2-5 部分、O-18 |
| 每服务 `commit_mutex` 串行提交 | 直接用，写明代价 | 一台服务一张表同一时刻只有一个提交在路上 | O-27 部分；**推断**：多台高频写入时 `block_number` 冲突会多，需要测 |
| 合并：分配即“用结果条目替换来源”（3.3） | **改造后用（推断，需要设计）** | 可以去掉 `/claims`：分配多操作 = 按版本删来源 + 建结果条目（`part_header` 空）。做完的服务写清单和校验和；别的服务等它出现后直接加载（同 `tryUseExistingLocalPart`）。来源对象要保留到结果做出来。分配者挂了要有人接手：对象键唯一，所以两台同时做不会互相覆盖，先登记者胜，后者删私有对象 | O-3、A-8、O2-2（领取归属问题消失）；A-二-1（多操作只有来源数 + 2 条） |
| 合并检查 `mutations` 版本 | 第一版不适用 | 第一版不做变更；做变更时照搬 | — |
| 删除标记 + 在一个多操作里分配编号并列表（4.2） | **直接用** | DROP PARTITION：在分配编号的同一多操作里删全部块、建标记 `[0,N]`。不需要边界锁，不需要分批 | O2-9（中断可恢复：标记是持久的）、O2-29、O-5、O-6、A-5 |
| TRUNCATE 一个事务删全部分区（4.2） | 直接用，写明上限 | 一个多操作，受 Keeper 请求大小限制；超限报错比“半删”好 | O-6、O2-29；A-二-1（体量风险仍在，需实测上限） |
| 标记按创建顺序处理、全部服务处理完才删（4.4、4.5） | **改造后用** | 我们的“处理”= 把范围内块移出本地集合 + 交给对象生命周期（`/outdated`）。注意不在线的服务会一直挡住标记删除，需要 `SYSTEM DROP REPLICA` | O-7、O2-8、O2-10（见下行） |
| 去重编号只在“块被删”时才算不重复；“被合并”仍算重复（2.5） | **直接用** | 改第 8 节：冲突块不在但被覆盖 → 重复；只剩标记 → 不重复并在同一提交里替换编号 | O2-7 |
| 删去重编号只删值落在删除范围内的，带 `check block_number`（2.5） | **直接用** | 改第 11 节第 4 步 | O2-8、O-7、A-5 |
| 旧去重编号清理按条数 + 时间窗，删前核 `ctime` + `check block_number` | 直接用 | 第 8 节窗口两个都要 | O-21、O2-22 |
| 本地块只因标记或覆盖块而移除，不因“列表里没有”移除（5） | **直接用** | 第 12 节同步不再做“被删”差异；自己的新写入不会被误删 | O2-10、O-10、O-11、A-7 |
| 按分区监听、只列名字、条目按需读（5） | 直接用 | `/parts/<分区>/<名>` 分层；值里的 `part_id` 只对缺的块读 | O2-20、O-23、A-二-2 |
| 缺块独立退避，不靠 `cversion` 判断“有没有事” | 直接用 | 去掉“`cversion` 没变就跳过” | O2-11 |
| SYNC 等“调用时刻的缺块集合”，被替换的追到结果（7） | 直接用 | `SYSTEM SYNC REPLICA` 照搬；不再要求加载期间 `/parts` 不变 | O2-25、O-16、A-7 |
| `select_sequential_consistency` 直接拒绝 | **直接用（建议）** | 第一版从“做”改为“拒绝”，覆盖 `read`、`totalRows`、`totalRowsByPartitionPredicate` | O2-16（不做就没有快照时机问题） |
| 删表：`remove replicas` + `create dropped` + 临时 `dropped/lock` 一个多操作；建表遇残留先删完（6.5） | **直接用** | 替换我们的 `/state = dropping`。建表时遇 `dropped` 不报错，而是接着删 | O-13、A-2、O2-14 场景三；场景一部分（提交带 `last_commit` 版本检查，副本节点被删后提交必失败） |
| 建同名副本前清掉旧名字（6.1） | 改造后用 | 我们对应：清掉旧服务名留下的占用、标记登记 | O2-12 部分（**推断**） |
| 会话丢失 → 只读：拒写，读不拦（6.3） | **不适用** | 我们的读依赖共享对象不被删，仍需第 10 节的占用和延迟删除 | O-1、O2-13 不解决 |
| 丢失块（只有本副本登记且本地没有）+ `lost_part_count`（6.4） | 大部分不适用 | 对象在 S3 上提交前已持久；可保留“清单或对象缺失 → 标记替换 + 计数”的处理思路 | M16 相关；不解决现有意见 |
| 拉块、quorum、`replicas_with_sources`、`part_header` 比对 | 不适用 | 共享存储只有一份数据 | — |
| “共享存储”初级支持（8） | **不适用，作反例** | 它承认只能单写、删旧块不保护读者。我们的 `part_id`、清单、占用、待删延迟正是补它说的缺口 | 印证 O-4、O-12、A-1、A-6 的必要性 |
| 清理不设负责人，每个副本都跑，靠版本检查保证安全 | 改造后用 | 去重编号、标记的清理可以不要负责人；**对象删除**仍建议单一执行者或幂等设计 | O2-27 部分 |

不被 SRMT 解决的意见（仍要我们自己处理）：O2-12（解除占用重试）、O2-13（会话过期保证范围）、O2-15、O2-21（`keep_objects_on_remove` 和孤儿对象）、
O2-17（并行副本；SRMT 读路径照常允许并行副本，C:4351-4352）、O2-18（`op_id` 时机：改用 `last_commit` 后 `op_id` 可只用于日志，**推断**）、
O2-23（限流）、O2-26（`InterpreterCreateQuery`，SRMT 怎么改的没核实）、O2-28（结构）。

说明：`review-agy-v2.md` 和 `review-agy-v1.md` 逐字节相同（`cmp` 无差异），内容评的是第一稿。所以上表的 A-n 对应它的第一节第 n 条，A-二-n 对应第二节第 n 条。
O-n 是 openai 第一轮，O2-n 是 `review-openai-v2.md` 第 n 条。

建议的下一步（等用户定）：先只讨论第一条——是否把块编号改成全表一个 CAS 节点。它是 SRMT 整个协议的地基：
合并不用领取、DROP 不用锁、断线判定用 `last_commit`，都依赖“没有分配未提交的编号”。

## 2026-12-16 核对 PR 最新状态

- PR #136245 仍是 OPEN、未合并；最新 head `c88c9d9`（之前抓的是 `307f12d`）。
- 之间 1133 个提交几乎全是作者合并主线；SRMT 本身只多 3 个审查修改（2026-12-16 03:20 UTC）：
  1. `loadCreatedMutation`：建变更的事务已提交、之后 Keeper 出错时，报错写明“变更已建好，不要重试”（防止非幂等变更被应用两次）。第 3 批照做。
  2. 只读存储上的副本 `DROP TABLE` 只删自己的副本节点，即使是最后一个也不删 Keeper 里的表。我们暂无只读存储副本。
  3. `RESTORE` 先和 Keeper 同步、只读时拒绝，再按当前公共块集合判断表是否为空。第 4 批照做。
- 最新源码在 `official-sources/srmt-pr136245-c88c9d9/`；后续几批以它为参照。
