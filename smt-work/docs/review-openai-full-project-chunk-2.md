# 全项目逐行审查第 2 块（2026-12-20）

## 已通读范围

**已通读：**

- `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.h:1-172`；
- `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobManager.cpp:1-642`；
- `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobsList.h:1-75`；
- `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/KeeperBlobsList.cpp:1-222`；
- `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeperCache.h:1-110`；
- `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeperCache.cpp:1-451`；
- `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.h:1-492`；
- `src/Disks/DiskObjectStorage/MetadataStorages/Keeper/MetadataStorageFromKeeper.cpp:1-2756`。

本块全部 8 个文件、共 4,920 行逐行通读，没有按关键词挑读。未修改代码、未编译。

## 结论

**必须改：0 条。**

未发现新的确定性提交结果未知漏洞、孤儿对象误删、refcount 竞态、blobs.list 解析/inline 逻辑错误或缓存并发阻塞项。

## 1. KeeperBlobManager：dead queue / pending copy

### `KeeperBlobManager.h:18-58, 70-117`

**方面 1：放行。**

Pending copy 状态机文档与实现一致：prepared→committed/aborted、aborted/prepared→dead，均基于 version/czxid；dead batch 有 ephemeral lock；BlobKiller 只在 lease 成功后删对象。

**方面 2：官方依据。**

`_blob_manager/dead`、refcount、BlobKiller、Keeper multi 和 CurrentMetrics/ProfileEvents 有官方名称/旁证；pending_copies 具体格式是【推断】，但不伪称官方公开协议。

**方面 3：放行。**

没有把 S3 orphan 扫描器放进 KeeperBlobManager；清理路径是 pending→dead→BlobKiller，符合共享盘现有删除链。

### `KeeperBlobManager.cpp:41-110`

Pending record 序列化/解析逐项校验版本、type、state、record ID、数量、对象 key 和 EOF；大 count 先拦截，避免恶意节点触发大分配。**放行。**

### `KeeperBlobManager.cpp:142-220`

`createNodes` 创建 links/refcount/pending/dead；multiReadBatch 受 server setting 和 Keeper request size 限制，独立 cleaner 无 global Context 时也有默认路径。**放行。**

### `KeeperBlobManager.cpp:237-436`

Dead batch lease 过程有：

- 先记录 lease 再建 lock；
- 核 batch version/czxid 和 lock czxid/ephemeral owner；
- 完整删除后删 batch，部分删除则重写剩余 batch；
- hardware/unknown 保留 lease；
- lock 冲突只释放自己的 lock，不删别人的 batch。

**方面 1：放行。** 没有看到已删除对象在 Keeper 记录未更新前被误认为已完成的路径。

### `KeeperBlobManager.cpp:550-640`

Pending reclaimer 先读取/解析记录、核 record ID、核 in-flight，再由 `CheckStat + Remove(record) + Create(dead)` 作为一个 multi 抢占。prepared 只在 Keeper age 超时后尝试；最终安全性依靠 CAS，而非年龄。**放行。**

## 2. KeeperBlobsList：编码、inline、对象唯一性

### `KeeperBlobsList.cpp:46-123`

编码/解码检查版本、count/总字节上限、entry kind、路径合法性、重复路径、父目录存在性和 EOF。异常使用 `CORRUPTED_DATA`；非法写入使用 `NOT_IMPLEMENTED`。**放行。**

### `KeeperBlobsList.cpp:125-156`

`collectObjects` 保留对象真实 size；`checkObjectsUnique` 禁止同一 blobs.list part 内两个文件共享同一对象，避免 MetadataStorageFromMemory 的一对象一记录不变式被打破。**放行。**

### `KeeperBlobsList.cpp:159-220`

View 构造使用 MetadataStorageFromMemory 作为只读逻辑树；inline 文件写入 inline data，普通对象写 metadata，目录拓扑由 decode 先验保证。**放行。**

**方面 3：放行。** 这不是照搬 RMT，而是 blobs.list 盘层逻辑；refcount 按 part owner 计数而非文件数，符合 SharedMergeTree 设计。

## 3. MetadataStorageFromKeeperCache

### `MetadataStorageFromKeeperCache.cpp:27-84`

configure/clear/block/unblock/invalidation 都持 mutex；generation 防止慢 Keeper read 在本地 commit/invalidation 后回填旧值；祖先路径 invalidation 用路径分量而非字符串前缀，避免 sibling shadowing。**放行。**

### `:87-166`

普通 node cache 有 freshness；hint 只接受 data node，拒绝 negative hint；同一 czxid 下 version/mzxid/cversion/pzxid 单调核对，旧 hint 不能覆盖新 cache。**放行。**

### `:169-257`

children cache、invalidate/drop/refresh 生命周期一致；drop 后 block hints，避免旧 session hint 复活文件；generation 在 invalidation 时推进。**放行。**

### `:269-450`

subtree export 只导出真实 Keeper cache，不合成 records；binary description 有版本和数量上限；deserializeDescription 对 children list 进行边界检查。**放行。**

**方面 2：** metadata hint/cache 的设置、Cloud 事件和第 11 步 hint 入口有依据；缓存细节是【推断】，但没有发现与调用者合同不符。

## 4. MetadataStorageFromKeeper：初始化、缓存、读取

### `MetadataStorageFromKeeper.cpp:197-381`

初始化拒绝空 root；startup 创建 service nodes、transaction namespace/pending namespace；cleanup task 生命周期由 startup/shutdown 管理；表 blobs.list 注册按路径和 shadow 规则匹配。**放行。**

### `:391-516`

blobs.list parsed cache 以 list czxid/version 复用；resolvePath 先 cached view，随后 Keeper read，兼容 part/projection 两层路径；listChildren 对 ZNONODE 返回空。**放行。**

### `:518-672`

普通 `_transactions` 结果未知合同是：session fence 后 record exists=committed，父节点仍为同一 czxid 且 record absent=确定未提交，否则继续等待；cleanupOldTransactions 只清非 pending 且超 Keeper age 的记录；pending cleanup 与普通 transaction namespace 分离。**放行。**

### `:674-857`

commit cache invalidation 区分 created/changed/removed；created 不阻塞 hint，changed/subtree removal 阻塞 stale hint；inline/blob-list size/read/hardlink count 逻辑按记录解析。**放行。**

### `:861-1176`

readNode/readChildren 使用 cache generation；updateCache 在 recursive load 失败时清除半树快照；link record 额外失效；`readRecord`、inline、storage objects、dead queue 入口均不在 Unknown outcome 时擅自返回成功。**放行。**

### `:1178-1277`

serialized cache hint 只接受 root 内、单调、未被 invalidation block 的记录；blobs.list cache invalidation 同时清 parsed view 和上方 1–3 层 lists。**放行。**

## 5. MetadataStorageFromKeeperTransaction：事务和对象生命周期

### `:1280-1360`

析构依据 `keep_copied_objects` 决定是否进入 drop；copyObjects 先生成并持久登记 pending record，再做 S3 copy；登记失败不继续 copy。**放行。**

### `:1360-1559`

abort 三分类明确：Won 读取记录完整对象清单后转 aborted 再删除；Terminal 不碰对象；Unknown 不删除也不删除记录，交 reclaimer。S3 删除全部成功才 CAS 移除 aborted 记录，失败保留记录。**放行。**

### `:1561-1829`

staging、parent/children、link record、read record 和 releaseFile 按 Keeper node version/czxid 建立依赖；删除/重写硬链接的 refcount 与对象所有权分离。**放行。**

### `:1831-2187`

metadata file/inline file/read-only、unlink、directory recursive、hardlink、move/replace/moveDirectory 均记录 operation 并在 staged tree 中折叠；cross-format move 只允许本事务新写对象，避免借用旧 object 破坏 owner invariant。**放行。**

### `:2194-2400`

refcount resolve 批量读取 counter，count≤0 删除 counter并按 kept_objects/real size 决定 dead；blobs.list finalize 按 part owner before/after 计算变化，拒绝同 part 共享对象，inline files 不进入对象列表，Keeper request size 超限在发送前拒绝。**放行。**

### `:2408-2502`

buildRequests 对 changed/created/removed/parent/link/blob list 节点加入充分 CheckStat；pending copy record 与发布 multi 同时 Check/Remove；replayOperations 清 staged/refcount/object state 后从 operation log 重放。**放行。**

### `:2504-2620`

这是本块重点：

- `commitImpl` 在 multi 发送后将异常分类为 unknown；
- success 或 hardware/unknown 保留新对象；
- user error 由 commit path 进入确定未提交清理；
- proof_id 的 `_transactions` create 和 parent czxid check 进入同一 multi；
- successful commit 才 remember dead batch。

**放行。** 结果未知没有被伪装为确定失败。

### `:2622-2754`

`tryCommit` 不抛异常，硬错误返回 hardware outcome；plain `commit()` 对新增对象建立 proof record，unknown 后读取 proof；确定 committed 保留对象，确定未提交/用户错误才 drop；replay 只用于 plain internal CAS conflict，不重试业务 additional requests。**放行。**

## 6. 未发现的问题 / 仅建议

以下没有达到必须改：

1. `deserializeBatch` 相比 pending record parser 没有额外 count 上限，但 dead batch 是内部 Keeper multi 生成并受 `MAX_OBJECTS_IN_BATCH=1000` 限制；当前不构成外部输入风险。
2. inline checksum fallback 位于官方 Backup checksum layer，未在 metadata storage 里重复实现，符合层次。
3. blobs.list outer encoding 是【推断】，但 decode fail-closed，不会把坏节点当空目录。
4. `getHardlinkCount` 对 blobs.list refcount 的含义是【推断】，当前按 owner-count-1 使用，和计数协议一致。

## 读过且没问题的函数/组件清单

- `KeeperBlobManager`: serialize/parse、createNodes、dead queue list/read/lease/release、pending copy reclaim、remember/hasPendingRemoval；
- `KeeperBlobsList`: encode/decode、collectObjects、checkObjectsUnique、View constructor/read/list/files；
- `MetadataStorageFromKeeperCache`: configure/clear/block/invalidate/get/put hints、children cache、export/serialize/deserialize；
- `MetadataStorageFromKeeper`: constructor/startup/shutdown/backgroundCleanup、blobs-list registration/resolve/read/list、transaction proof/wait/cleanup、cache update/invalidation、record/inline/object APIs；
- `MetadataStorageFromKeeperTransaction`: staging/children/subtree、recordHolder/releaseFile、create/rewrite/unlink/directory/link/move、refcount resolve/finalize blobs lists、build/replay/commit/tryCommit。

## 最终回报

必须改：**0 条**。

一句话清单：逐行通读 Keeper metadata storage 全部 8 个文件、共 4,920 行，未发现新的 commit Unknown 误删对象、refcount/blobs.list/inline/cache 并发阻塞或结果未知漏洞。