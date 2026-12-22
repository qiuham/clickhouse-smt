# 第 1 步 Keeper 盘代码审查（2026-12-16，第一轮）

**暂不能验收。** 最严重的是 Keeper 已经发布文件后，普通提交仍有路径让公开事务删除刚上传的对象。另有同根盘误清证明、旧批次长期占锁、缓存倒退等独立问题。保留用户已定的 `_transactions`，不改公共事务层。

范围：`smt-official` 未提交的 11 个文件。以下 M、B、C 分别为 `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/` 下 `MetadataStorageFromKeeper.cpp`、`KeeperBlobManager.cpp`、`MetadataStorageFromKeeperCache.cpp`，加 h 指对应头文件；D 为 `src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp`。设计行号指 `docs/2026-12-16-smt-core-official-design.md` 第八稿。以下反例是静态推演，不是已跑出的故障；未编译、未执行自测。`git diff --check` 无输出，只覆盖已跟踪差异。实现报告中的构建和测试结果未独立复验。

## 必须改

### 1. 不能把 `commitImpl` 的所有异常当作没发包（可能删活对象）

M:930–975、980–1028。`tryMultiNoThrow` 成功后仍会遍历 `cache.invalidate`；C:83–89 构造父路径可能分配失败。甚至 `src/Common/ZooKeeper/ZooKeeper.cpp:982–985` 收到应答后还要复制 responses，:1878–1889 只捕获 `Coordination::Exception`，函数名不保证任何 C++ 异常都不外抛。此时 M:1006–1011 注销未决并重抛，D:665–678、765–781 无条件 undo，`DiskObjectStorage.cpp:336–350` 跨盘复制还会再 undo。结果是文件和证明都已存在，对象却被删了。M:176–218 的查证路径构造、清证明失败时在 catch 里做 `fmt::format` 也在需要保护的区间内。

按发送边界区分：请求、证明路径等尽量在发送前备齐；可能已发但结果未明的异常不能注销保护，普通带对象提交仍须在会话栅栏后查证；已知成功后清证明、日志、缓存收尾不得再抛给 D，失效失败不能继续信任旧缓存。M:980–983 的 `tryCommit` 同样裸调；抛出会绕过 D:726–754 重建事务和 `canRollbackBlobs` 判断。按既有 outcome 交还已知结果或未明结果，不能把未知伪装成明确失败；调用方仍须对未明结果禁用对象回滚。用户错误保留 responses 和首条附加请求下标。不要在 D 加补丁。

### 2. 证明保护域和证明父节点都不满足设计 4.3

- M:103、170–193、221–253，Mh:144–147。路径按根和 ServerUUID 共享，未决集合却按对象独立。盘 A 的 multi 成功丢回包，核实被阻塞超过清理年龄；同进程同根盘 B 看不到 A 的未决，删掉证明；A 恢复后判失败并 undo。`src/Disks/DiskSelector.cpp:51–86` 的前缀冲突检查针对 plain-rewritable，不能证明这里单实例。按设计:302–314 在进程内共享未决登记，覆盖重载、同根别名；年龄只筛候选，不证明进程已重启。唯一随机事务 ID 在发送前登记，不必在未决集合锁内做每条 Keeper 删除往返。
- M:196–211 先查证明不存在，再查同名父存在，不证明是原父。若父连同证明被删后重建，这里必误判。提交绑定原父实例（如已有 `CheckStat` 核 `czxid`），栅栏后只有同一 Keeper 域、同一父实例且保护连续才可按缺失判未交。无法证明时继续未决，不超时 undo。M:954–957 接受调用方传入句柄，后续表层也须满足设计:294 的同域主会话前提。`tryMultiNoThrow(..., true)` 本身用对了；`ZooKeeper.cpp:956–1007,1511–1565` 的会话检查防迟到，不保证记录一直存在。

### 3. 文件移动会静默覆盖，文件树也允许在普通文件下建子项

- M:816–832 `moveFile` 直接调 `replaceFile`，目标存在就释放旧目标；源目标归一化后相同还会清掉自己。`src/Disks/IDisk.h:201–208`、`DiskLocal.cpp:384–395` 明确区分 `renameNoReplace` 和覆盖式 rename。移动目标存在应失败且不入死队列；替换自身不得释放对象。两个名字指向同一硬链接记录也应单测。
- M:655–673、788–856、891–917：写新文件、建硬链接、移动文件未统一核目标父是目录。Keeper 允许有值节点带孩子，在文件 `f` 下创建 `f/x` 不一定报错。即使事先验过目录，未改变又未标依赖的父不会进 CheckStat，发布前被替换也能成功。统一在暂存视图验证目标父，已存在的父按实例和版本加入同笔依赖，本笔新建的用既有创建顺序即可。
- M:129–139、260–270、542–611：根列表隐藏服务节点不等于隔离。直接寻址 `_transactions`、`_blob_manager` 仍能碰到证明和回收记录；空前缀映射 `/` 还会把其他 Keeper 顶层节点列作文件。保留工厂所示前缀布局，文件 API 与内部路径分开，明确空根及与其他盘共用根的隔离前提；不能把整棵公共 Keeper 树当可递归删除的盘目录。

### 4. 旧批抢锁和收尾失败能让死队列长期卡住

B:123–204、206–258。A 读到无锁批 v0 后暂停；B 抢锁、部分删除、回写剩余为 v1 并释放；A 再单独 Create 锁成功，仍按 v0 发放。确认时 CheckStat(v0) 失败，同笔删锁也没生效，却执行 `leased.clear()`。会话仍活着，后续轮次见有子节点一直跳过。即便没有竞争，Create 成功到 `leased.emplace` 之间的异常、回写失败但会话未死也会丢失锁跟踪。`recordAsRemoved` 在确认前计数，失败还会虚报已记录数（`Replication/BlobKillerThread.cpp:184–195`）。

按设计:194、355–363 抢锁时同笔核父实例和版本，或锁后重读核对再发放；覆盖抢锁结果未知的窗口。收尾失败保留跟踪并核实，父条件已失效时只凭本人锁实例和 owner 安全释放，不碰另一会话的新锁。只统计已确认的回写。现有成功路径检查父、锁再先删子后删父，顺序正确。

### 5. 删除配额、时间和等待设置与公开契约不符

- B:137–157 用本机墙钟减 Keeper `ctime`，快钟能跳过延迟，慢钟积压；设计:995 明确禁止混用。与 M:221–234 统一 Keeper 时间来源，避免每个对象额外取时。
- B:182–191 先塞完整批再判断上限；`max_count=1` 可返回整批。对照 `InMemoryRemovalQueue.h:17` 和 `BlobKillerThread.cpp:278–304,319–327`，正数按对象限额，可租整批但只发配额内部分，其余留在批里；0 不限是对的。
- Mh:84–86 `hasPendingRemovalBlobs` 恒假使 D:57–70 从不等待。`src/Core/ServerSettings.cpp:1162–1165` 的 `disk_transaction_wait_for_blob_removal` 默认真，不能为省轮询吞掉设置。按实际待删键答复，注意 B 持久化时没有保留所有 `StoredObject` 字段；测试不想等可在配置显式关。
- M:418、B:182 只发本地位置。`MetadataStorageFactory.cpp:131,151–175` Keeper 注册不像本地盘那样检查单位置；D:350–351、387–395 全部位置写成功时无需走缺失位置登记，不能靠默认 `recordBlobsReplication` 抛错保证仅单位置。若允许该配置，就会只删本地即确认，其他位置泄漏。按 `IMetadataStorage.h:123–128,327–331` 给出实际应删位置，让 `BlobKillerThread.cpp:212–233` 在全部成功后确认；若另有单位置前置约束，需给出调用链和测试，不能仅据默认方法断言。

### 6. 缓存会在本机提交后倒退，强制刷新不完整

M:272–301、310–322、445–486、961–963，C:42–105。A 未命中读到旧值后暂停，B 本机提交并失效，A 再 put 旧值。负缓存和完整目录列表同样会复活；晚到的序列化提示也能覆盖新值。此问题不需要跨机时钟差。让回填与失效有顺序，例如读前取缓存代次、失效后拒绝旧代回填；旧提示没有新鲜度依据就不覆盖。仅比文件 version 不能处理缺失或同名重建。

`updateCache(enforce_fresh=true)` 刷新 `link:L` 路径却没刷新保存实际内容的 L；另一别名改写后仍读旧对象。递归更新也没淘汰已不在完整列表中的旧后代。按 `IMetadataStorage.h:345–354` 刷新完整依赖，失败不能把半棵树当新快照。C:42–80 过期只返回 miss，不释放不再访问的键；高周转目录、负缓存会常驻，需真正回收或有界化。

### 7. 后台清理缺组件标记，且共享底盘会重复启动

M:142–154 回调无 `Coordination::setCurrentComponent`。`src/Common/ZooKeeper/ZooKeeperImpl.cpp:1740–1748` 在强制跟踪时检查当前组件，`tests/config/config.d/zookeeper_enforce_component_name.yaml:1` 和 `tests/integration/helpers/0_common_enforce_zookeeper_component_name.xml:2` 开启它。获取连接期间的临时标记不覆盖之后的 `set`。在回调入口按 D:645、`BlobKillerThread.cpp:280,321` 的现有方式标记，不能靠关闭设置。

`RegisterDiskObjectStorage.cpp:103` 启动原盘；`DiskObjectStorageCache.cpp:21–28` 包装同一 metadata，`RegisterDiskCache.cpp:150` → `DiskObjectStorage.cpp:565` → `MetadataStorages/Cache/MetadataStorageFromCacheObjectStorage.cpp:152–159` 再次转发启动。M:142 无条件替换 holder，旧回调还通过 `this->cleanup_task` 调度。保证共享实例不会重复创建或并发替换任务，停机先停回调再销毁依赖（Mh:147–152 逆序析构时 log 先于 holder）。重复 startup 也不能当新进程。

### 8. `blobs.list` 接入前必须修正缺失计数与同笔抵消

M:863–927、`IMetadataStorage.h:144–156`。当前是后续步骤的接口缺陷，不说成普通硬链接已触发。计数不存在代表一个所有者。A 读缺失决定入队，B 先建 2 并发布借用，A 的 counter 原来和最终都缺失，buildRequests 不产生条件，仍能把活对象入队。反向也要防 A 先完成后 B 借用已消失的来源。最后释放同笔用 `zkutil::addCheckNotExistsRequest`（`ZooKeeper.cpp:2216–2233`），增加共享同笔验证来源实例仍持有该键。初始一个所有者，同笔先减后加本应不变，现会既入队又建 2；按键折叠净变化再决定计数和入队。不要与 M:613–653、788–814 的硬链接 n−1 混为一套；后者共享中心记录、别名改写和最后释放的基本方向符合 `src/Disks/tests/gtest_metadata_local_disk.cpp:610–629`。

## 建议

### 官方文件与结构

- `src/CMakeLists.txt:143–145` 的云构建目录有 `MetadataStorageFactory.cpp:6,151–177` 实际构造入口；`src/Storages/System/StorageSystemReplicas.cpp:16–19` 的完整类型有同名头:14–27 和 `StatusRequestsPool.h:66,88,230–239` 支撑。两处改动足够小。`config.h` 可放到首次判断宏的头之前，避免依赖传递包含。`src/Storages/StorageSharedMergeTree.h:22–40` 只供类型和 `AsyncBlockIDsCache.cpp:63,86–91,162` 调用点编译，未注册引擎；两个空头有 `FunctionsMergeTreePartInfo.cpp:4–5`、`BackupCoordinationReplicatedTables.cpp:4–5` 的包含依据。本步无需扩大桩或改公共 D。未见需要引入 SRMT 的理由。
- M:77–84 和 B:31–38 的 CheckStat 构造合一处，忽略字段统一填 -1。删 Mh:237 未用 `moveNode`、C:36 未用 `isEnabled`；M:965–975 避免成功路径也长期留请求响应和用户错误重复复制。M:51、B:143 两处 100 统一来源，区分节点数与字节预算，核 `ServerSettings.cpp:1380–1381` 现有 multiread 设置。
- B:134–149、194–195、260–265 和 Bh:73：全列排序并读取尚未到期或已有锁的大批，估算初值每批 1，只有拿到成熟批才校准。按设计:355–363 用大批、长延迟测背压误差与每轮 Keeper 流量。C:133–150、B:94–99 的 count 在 reserve 前按有效载荷和格式边界校验；跨机缓存提示还需限定路径范围，坏提示按 miss 处理。

### 实现报告第 5 节逐项判断（:111–122）

| 项 | 判断 |
|---|---|
| 1 根 | 工厂:165–174 支持沿对象前缀布局；空根和重叠范围不是已证明的官方隔离策略，见必改 3。 |
| 2 mtime | M:700–708 仅 touch，`DataPartStorageOnDiskBase.cpp:764` 传当前时间场景可用，不等同 `IDisk.h:395` 指定时间；明确旧时间恢复和别名共享 mtime 的限制。 |
| 3 move | 不同意，本地实现并非覆盖，见必改 3。 |
| 4 inline | D:370–401、556–565 支持两种内容互斥；释放被替换内容合理，别名仍须通过同一中心记录。 |
| 5 append/truncate | `IMetadataStorage.h:133–139,362–363`、D:297 支持本步不实现；是当前能力限制，不是官方 SMT 对所有 Log 表的定论。 |
| 6 chmod/stat | 能力为假与 `IMetadataStorage.h:61–65,230–235` 一致。 |
| 7 缓存 | 默认关未证实；不能承诺间隔内一定可见，见必改 6。 |
| 8 时间默认 | `tests/casa_del_dolor/properties.py:672–683` 证明配置名和取值样例，不证明默认；60/30/60 保留推断标签。 |
| 9 multi | 不自动拆原子发布合理。`DiskObjectStorage.cpp:696–751` 的文件数分批不保证任意递归和改名都不超字节上限，补超限无部分发布测试。 |
| 10 位置 | 不同意默认抛错就能覆盖全部配置，见必改 5。 |
| 11 证明 | D:395、490、629 现有非空对象入口支持该判据；普通 commit 建证明、tryCommit 由表层判定合理，保护机制仍缺必改 1、2。 |
| 12 外层 undo | 成功正常返回的分析正确，但没有覆盖成功后异常，见必改 1。 |

### 优先补的验证

先做已提交丢回包、成功后缓存失效抛错、同根双实例跨清理窗口、证明父重建；分别断言元数据和真实对象仍可读、失败时 D 能重建事务。再做旧批抢锁与回写失败但会话存活、正数配额和 0、两位置部分失败、等待设置两档。另测缓存迟到回填/负缓存/链接强刷、移动自身和已存在目标、普通文件作为父、开启组件跟踪并叠加 cache 盘。计数接口接入前补最后释放与借用两种提交顺序、同笔增减抵消。实现报告中断在读阶段的冻结测试和证明缺失的 `ZSESSIONMOVED` 分支均不能替代成功丢回包。
