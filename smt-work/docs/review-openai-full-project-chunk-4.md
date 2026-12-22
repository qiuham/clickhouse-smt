# 全项目逐行审查第 4 块（2026-12-20）

## 已通读范围

**已通读：**

- `SharedMergeTreePartsUpdater.cpp:1-1163`、`SharedMergeTreePartsUpdater.h:1-232`；
- `SharedMergeTreePartsUpdateLeader.cpp:1-643`、`SharedMergeTreePartsUpdateLeader.h:1-159`；
- `VirtualParts.cpp:1-192`、`VirtualParts.h:1-91`；
- `SharedMergeTreeReplicaSet.cpp:1-332`、`SharedMergeTreeReplicaSet.h:1-126`；
- `SharedMergeTreeInterserverEndpoints.cpp:1-789`、`SharedMergeTreeInterserverEndpoints.h:1-309`。

本块全部 10 个文件、共 3,927 行逐行通读，没有按关键词挑读。未修改代码、未编译。

## 结论

**必须改：1 条。**

## 1. 按需 distributed read 加载失败后遗留 Fetch 状态

**文件：`SharedMergeTreePartsUpdater.cpp:906-973`；方面 1；严重度：必须改。**

`loadPartForDistributedRead` 的 `Owner` 分支：

```cpp
auto loaded = loadPart(...);
acquired.guard->finish(loaded);
if (!loaded)
    return nullptr;
return switch_in(loaded);
```

`Loaded` 分支也有：

```cpp
if (!acquired.part)
    return nullptr;
return switch_in(acquired.part);
```

`FetchGuard::finish(nullptr)` 会把 `fetches[name]` 留在 map 中、设置 `loading=false`、`part=nullptr`，而不会删除它；随后 `loadPartForDistributedRead` 直接返回，也没有调用 `forgetLoaded`。之后同一 part 再次按需加载会从 `acquire()` 得到 `Loaded`，但 `part` 仍为空，再次返回 nullptr；该坏状态会一直留在 `fetches`，直到整个后续 plan 清理，可能让一个可恢复的临时加载失败永久表现成 `NO_SUCH_DATA_PART`。

失败序列：

1. coordinator 选择 part P；
2. distributed read 的 Owner 取得 FetchGuard；
3. `loadPart()` 返回空（计划/接口合同明确允许加载失败返回 nullptr）；
4. `finish(nullptr)` 保留 `fetches[P]` 为非 loading、无 part；
5. 下一次查询/重试对 P 调 `acquire()`，得到 `Loaded`+空指针，立即失败，不再尝试 S3/peer 加载。

要求：加载返回空时必须清理这条 fetch registration（或让 `FetchGuard::finish` 对空结果删除 entry）；`Loaded` 分支拿到空状态也要清除坏 entry 后允许下一轮重新 acquire。异常路径由 guard 析构清理，不能只修异常而漏掉显式空返回。

这不是副本间拉数据问题；代码仍只从共享 S3/metadata 或 peer metadata/index 取内容，问题是失败状态机没有闭合。

## 2. PartsUpdater：虚拟视图与本地切换

**方面 1：放行。**

`readPartition`（`:85-116`）先 child stat、批量读 records、末尾复核五元组；期间 ZNONODE 返回不完整，非 ZNONODE 抛错。`updateVirtualParts`（`:265-559`）先 watch、读取 `virtual_parts` mzxid/alter version，再分区一致读取；complete 才 stamp alter version/view zxid。leader snapshot 经过 generation、active generation、view zxid、partition instance 和 absent proof 核验。

`makePlan/switchPartition/finishCatchUp`（`:618-813`）以 snapshot instance 为基础，旧计划不回灌新分区；新增 part load 与旧 active switch 分离，switch 在 `switch_mutex` 下验证 `virtual_parts.isSame`；本地 commit protection 防止插入刚发布的 part 被旧 snapshot 删除。

## 3. PartsUpdater：FetchGuard 与同步/后台并发

**方面 1：除上述空结果状态外放行。**

`acquire`（`:852-880`）按 part name + record czxid 去重；新旧 partition instance 不互相覆盖；plan_id 防止旧计划删除新计划想要的 loaded part。后台 executor 和同步 catch-up 复用同一 registration；`stop/clearLoaded` 清理已加载、未切换对象。

`loadPartForDistributedRead` 的 Busy 等待有 60 秒上限、shutdown/fetch blocker 检查、切换后 `forgetLoaded`；成功路径合理。只需补空返回清理，不能改变共享 S3/peer metadata 的数据路径。

## 4. PartsUpdateLeader

**方面 1/2/3：放行。**

- `Generation` 使用 `(czxid, version)`，没有压成单整数；
- leader node value 包含 replica、active generation、protocol；
- candidates 先核 active generation，再做 quota/zone 选择；
- 旧 leader/会话 generation 变化时清 snapshot/serving；
- 新 leader 先 direct virtual-parts round，完整后才 serving；不完整 round 保留最后完整 snapshot；
- endpoint reply 在前后核 leader election generation 和 active generation，迟到旧回复丢弃。

这些是 SMT 虚拟视图领导者的推断实现，依据 settings/events/leader 痕迹；没有照搬 RMT replica queue。leader snapshot 只传 Keeper virtual-part metadata，不传 S3 数据。

## 5. VirtualParts

**方面 1/2/3：放行。**

`isNewer/apply/applyListing`（`:11-75`）以 partition czxid 和 version/cversion/mzxid/pzxid 单调应用；listing 缺席先标 incomplete，只有后续 ZNONODE proof 才删除。`applyLeaderSnapshot`（`:77-145`）拒绝旧 view zxid、旧 alter version、旧 partition instance，缺席分区必须有 same-round exists proof；完整快照才清 incomplete/stamp listing。

这符合共享 Keeper 状态的线性/单调视图，避免 late leader answer resurrect old partition。没有引入复制日志或副本数据搬运。

## 6. ReplicaSet

**方面 1/2/3：放行。**

`SharedMergeTreeReplicaSet`（`.cpp:126-332`）使用 watch-before-read、批量 host/active 检查、200ms throttle、generation/invalidate、防止旧 session read 回填 cache；active generation 保存 `is_active` czxid。聚合 metrics 通过 registry 计算全表 min/max，不让单表直接覆盖全局指标。

这接续官方 replica set settings/events；本地 cache 细节是【推断】，但当前 shutdown/unregister race 有处理。

## 7. Interserver endpoints

**方面 1/2/3：放行。**

OutdatedParts、MergeCoordinator、WaitForParts、Leader snapshot、MetadataCacheHint、DataPartsFetch 都有：

- protocol version；
- endpoint blocker/shutdown；
- 请求/响应数量上限；
- source/leader active generation 和 part record czxid/metadata version 核验；
- HTTP timeout/credentials。

`DataPartsFetchEndpoint.cpp:640-787` 传的是小型 metadata/index 文件，并排除 `.bin/.mrk*` 数据文件；内容先核缓存真实大小，接收端使用 thread-local transient override，不写对端 metadata cache。它不是 S3 data copy，也没有违反“副本间不互拉 S3 数据”。Leader/metadata hint endpoint 只传 Keeper/metadata cache 描述。

WaitForParts endpoint 只返回 READY/WAITING，不传 part 数据；Outdated endpoint 只传使用证明。

## 读过且没问题的函数/组件清单

- PartsUpdater：`readPartition`、`start/stop/run`、`updateVirtualParts`、`pullVirtualParts`、`updateFromKeeper`、`makePlan/switchPartition/finishCatchUp`、`FetchGuard/acquire/loadPart`、`scheduleCatchUp/catchUpLocally`（空结果清理除外）；
- PartsUpdateLeader：generation/node parsing、start/stop/reset、snapshot serving、candidate selection、find/verify、election update；
- VirtualParts：monotonic stat apply/listing、leader snapshot、incomplete/absent proof、same-state check；
- ReplicaSet：cache/generation/watch refresh、active generation、metrics registry；
- Endpoints：HTTP common post、outdated/merge assignment/wait/leader/hint/metadata file fetch serialization and validation。

## 反驳复核：撤回第 1 条

结论：**撤回第 1 条必须改。** 用户指出的控制流成立；我不能给出 `finish(nullptr)` 的实际发生路径。

- `SharedMergeTreePartsUpdater.cpp:890-904` 的 `loadPart()` 在失败时只抛异常，不返回空指针；成功路径返回 `loadSharedPartObject(...)` 的结果。
- `StorageSharedMergeTree.cpp:1823-1859` 的 `loadSharedPartObject()` 只有末尾一个 `return part`，而 `part` 由 `build()` 构造，不为空。
- 因而 `loadPartForDistributedRead()` 只有在成功取得非空 part 后才会调用 `FetchGuard::finish(loaded)`。失败抛异常时不会调用 `finish()`；`FetchGuard::~FetchGuard()`（`SharedMergeTreePartsUpdater.cpp:839-846`）看到 `loading==true`，会 erase 该 entry 并 notify。
- 后续 `acquire()` 因而重新取得 `Owner`，不会得到 `loading=false, part=nullptr` 的永久 `Loaded` 状态。

原第 1 条的失败序列第 3 步“`loadPart()` 返回空”不成立，第 4 步也就不会发生。除上述撤回外，本块其余审查结论不变。

## 最终回报（更正后）

必须改：**0 条**。

一句话清单：无。原先关于 `loadPartForDistributedRead` 遗留空 `Fetch` 状态的发现撤回。