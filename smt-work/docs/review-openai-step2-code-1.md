# 第 2 步引擎骨架代码审查（一，2026-12-16）

**不通过。优先修已提交对象被回滚、并发 DROP 删新表、ATTACH 用错共享目录。** 这是对未提交工作区的静态审查，反例未经运行；没有重跑实现报告第 4 节的构建机测试。审查范围为指定 8 个引擎文件和 3 处官方文件差异，盘与公开代码只作调用链参照。下文 S=`src/Storages/StorageSharedMergeTree.cpp`，W、R、U 分别为 `src/Storages/SharedMergeTree/SharedMergeTree{Sink,RestartingThread,PartsUpdater}.cpp`；MT=`src/Storages/MergeTree/`；D=`src/Disks/DiskObjectStorage/DiskObjectStorageTransaction.cpp`；设计行号指第八稿。`web/NN` 指 `docs/official-sources/web/` 的编号文件。明确区分公开源码、旁证和推荐，未采用 SRMT。

## 必须改

### M1. 查到 M 之后仍能删掉已发布的对象，甚至再次发布

W:605–633、703–745。以关去重、`smt_insert_fake_hardware_error` 为例：Keeper 成功，D:729–752 把结果改成超时，重建 metadata transaction 但保留 `written_blobs`。`may_retry=true` 使 Full/Packed 保留盘事务（`MT/DataPartStorageOnDiskFullCloud.cpp:28–45`、`DataPartStorageOnDiskPacked.cpp:584–612`）。下一轮读到 M，W:714–720 只是移除本地 PreActive、改两个布尔值和 `is_temp`，**没有丢掉还握有对象的盘事务**。这时：

- S:611–618、578–607 重新读记录、刷新缓存、读对象或加载校验和失败，非重试异常进入 W:730–745；`outcome_unknown=false`，不看 `committed`，直接 undo → D:765–781 删除已发布对象。
- 若是可重试 Keeper 异常，`ZooKeeperRetries.h:67–96` 再进 W:705，此时也不看 `committed`，径直 `attempt()`，会重新拿号、排改名、再发同一个 M。原 M 仍在可导致冲突后误回滚，不能靠去重窗口或 M 冲突兜底。
- W:611 在调用前没有进入“可能已发”状态。D:739 分配新事务、缓存包装 `MetadataStorageFromCacheObjectStorage.cpp:300–310` 的成功后入队等都可能在发包后抛；W:629–633 也先记日志再改状态。没有拿到 outcome 不等于未发送。

**改法**：把未发/确认未交、可能已发、已交做成互斥状态，发包前设可能已发，拿到 ZOK 或 M 即不可逆地进入已交并放弃锁的析构删除权。把已交后的本地装载从发布循环拆开，只能重试装载/刷新，绝不能再发或 undo；确认未交才允许 undo。保留同机读己写（web/04:132–136）。已不在活跃集时 S:618 只记日志不等于设计:447 的刷新，合并/分区删除接入前补齐。`web/34:275–284` 也直接提到 SMT 的 Temporary、回滚和 memo 命中恢复，不能把旧 Temporary 片当已在工作集的片。

另一个可见性窗口：U:92–111 看见新记录，S:603–604 因本机 PreActive 跳过，之后 W:730–740 在取消或核实失败时撤掉 PreActive；这一轮已消耗 watch，没有新写可能等默认 3600 秒（`MergeTreeSettings.cpp:1617–1620`）。未明退出后应唤醒一次正常更新，不在取消路径猜结果。

### M2. 最后一副本 DROP 与并发 CREATE 没有互斥，错误和重试也会丢失清理权

S:199–233、295–349、470–484。A 删自己并读到 `replicas` 空；B 登记成功甚至激活；A 递归删表，随后 `dropAllData()` 直接删 B 正在使用的共享目录（`MT/MergeTreeData.cpp:4990–5012`）。两个 DROP 都读空也可各执行一次，迟到者可能删同路径重建的新表。`tryRemoveRecursive` 返回码被忽略；`Common/ZooKeeper/ZooKeeper.cpp:1211–1220,1254–1262` 可返回非 ZOK，也可能退成多步。反过来，Keeper 根删掉后盘删除失败，下一次 S:343–344 见父不存在返回 false，无法再从原根找回随机目录。

需要先**原子取得旧表最后清理权**，再做可恢复的分步删除。公开 RMT `StorageReplicatedMergeTree.cpp:1642–1676,1754–1763,1071–1086` 有 Remove 空 replicas 与 dropped/lock 同笔、冲突放弃、未完清理恢复的依据。SMT 是否同名无证据；至少保留这些语义，清理完成前保留旧实例和 `path_on_disk`，核实返回值，迟到清理不能碰新实例。S:228–232 读旧路径和结构到 S:299 登记间也须绑定同一实例，否则旧表删后新建，B 能登记到新表却沿旧路径工作。S:330–338 删除副本也要防同名实例重建，不能只查当前不活跃。不是要求整棵树塞入一个 multi。

### M3. ATTACH 回退路径会被当真，结构不符也能开放写

S:113–155、237–247、280–289，R:139–160。`loadReplicaFromKeeper()` 在检查目录之前已经置 `has_metadata_in_zookeeper=true`。首次恢复时路径不同抛 `LOGICAL_ERROR`，**第二轮就跳过检查**；若空表加载成功即在本机 `store/...` 路径接受写入，而其它副本读 `shared_merge_tree/...`。不仅不是报告:96 的“保持只读”，DROP 还有误删风险。真正断连时构造末尾仍调用 `initializeDirectoriesAndFormatVersion`，`MT/MergeTreeData.cpp:542–553,570–591` 要建目录、读写文件，同样要 Keeper，不能保证以只读状态成功 ATTACH。

同样，S:284–287 结构不符照样返回远端版本，S:245 把它贴到旧本地结构，W:585 的版本检查因此失效。R:144 只在标志为假时核身份，有过一次成功的实例重连也不会核对表是否已换代。S:473 又把“从未成功联系 Keeper”当成“确认没有副本”，DROP 可直接跳过注销。

先取并验证真实路径、表/副本身份、与结构匹配的版本，完成目录初始化再发布就绪状态；无法确认就保持未初始化，不在占位目录读写，也不把连接失败当不存在。当前未实现 ALTER 时不接受不匹配结构冒充新版本。测试至少跑两个恢复周期、空表和有片表，并核真实写入路径。

### M4. 块号锁的实例检查不是原子操作，异常分支还有确定的逻辑错误

W:99–104、398–425、530–540、589–590、672–678。拿锁只记 czxid，没核 `ephemeralOwner`；放弃时先 `exists` 再 `tryRemove(version)`，两者之间原会话失效、空分区重建、同名新锁版本仍可为 0。新会话能删掉别人锁。发布用 `getUnlockOp` 实际只发 Remove(-1)（`MT/EphemeralLockInZooKeeper.cpp:126–139`）；会话检查并不替代跨实例收尾。若核锁时已经不存在，W:535 先 `assumeUnlocked` 再 `getPath`，后者必经 `checkCreated()` 抛 `LOGICAL_ERROR`（同头:57–60、83–86，cpp:120–124）。读取 stat 抛异常时局部锁析构又默认按路径删。

按设计:410–411、428–437 保存路径、czxid 和原会话 owner，核本人所有；跨会话释放用同笔 `CheckStat + Remove`，已知成功直接 `assumeUnlocked`，异常清理不落回无条件析构删除。需要核实例的发布也用同笔条件并区分具体失败下标，仅真实取消才报 `QUERY_WAS_CANCELLED`。先保存路径再清锁。W:414–417 的释放异常不能直接当锁已消失，活会话上的残锁会卡现代锁等待。

### M5. 缓存命中被当作真实重复；旧散列按版本删仍有 ABA

W:322–368、497–507、517–527、658–669。缓存预查和 Keeper 明确 `ZNODEEXISTS` 共用同一缺失分支。旧缓存含 A，但 A 已因清窗或 TRUNCATE 消失；两次 Keeper 均无 A，W:350 仍把 A 放进冲突集，W:281 删除本应写入的行。`AsyncBlockIDsCache.cpp:59–75,107–122,126–157` 是手工触发的快照，不是证明。只有本次 Keeper 真冲突后节点又消失才能按设计:400 和 `04327_replicated_dedup_conflict_part_name_missing.sql:5–11` 保留“已去重、片名未知”。缓存找不到有效冲突就直接进入真实拿锁，不能反复 `continue` 命中同一缓存。

W:357–362 分辨旧分区使用了 czxid，删除却只用 version；并发删旧建新后另一写者会删新散列。按设计:404 同笔核 version + czxid 再删。分区父不存在时也不能仅凭缓存判重复；旧实例清理后不要重新陷入同一旧缓存。同步/异步统一散列和按令牌过滤本身正确（`InsertDeduplication.cpp:75–89,429–449,503–519`，`ReplicatedMergeTreeSink.cpp:350–357,505–519`）。

### M6. 换号重试不能覆盖旧片，也不能复放旧路径操作

W:485、542–572、637–650、681–686。`transaction.renameParts()` 实际 `renameTo(name, true)`（`MT/MergeTreeData.cpp:10719–10726` → `IMergeTreeDataPart.cpp:2713–2728` → `DataPartStorageOnDiskBase.cpp:734–765`），目录已存在时排入 `removeSharedRecursive(to,true,...)`，不是 W:566 期待的 `DIRECTORY_ALREADY_EXISTS`。若在排操作后才出现，D:136–142、690–713 执行 move 时也可在发包前抛，根本不经过 W:637 的 outcome 分类。旧片路径被替换会使旧读者看到错误内容。

更关键的是 `rollbackPartsToTemporaryState()` 仅清本地工作集（`MergeTreeData.cpp:10594–10610`），不回退 D 的 `operations_to_execute` 或 `DataPartStorageOnDiskBase.cpp:786–787` 已换过的路径。首次 A→B 撞目录，重试追加 B→C 仍会重放 A→B。应只保留上传和制片操作，最终目标改名不覆盖，并确保换号后不再依赖失败目标。桶检查明确失败时设计:438 是保留原锁、原号和对象换桶，现 `continue` 到 W:485 却释放换号，又多排一次改名。测试需让旧目录真实存在且文件内容可核，不只测首次提交前故障。

### M7. 盘和表没有核对同一个 Keeper；多盘写读选择不一致

S:103–111 只查表使用默认 Keeper 和盘类型。辅助 Keeper 盘照样通过。盘在自己的域暂存，W:605–611 却将表句柄传给盘发整笔请求（`MetadataStorageFromKeeper.cpp:1168–1191`）；路径碰巧同名时可在错误域发布，之后从本盘读不到。已有 `IMetadataStorage.h:186`、`MetadataStorageFromKeeper.h:52`、`MetadataStorageFromCacheObjectStorage.cpp:32–34` 的 `getZooKeeperName()`，建表前应核对。`02442_auxiliary_zookeeper_endpoint_id.sql:2`、`02735_system_zookeeper_auxiliary.sql:2` 明说 SMT 不支持辅助 Keeper。

S:584、W:642 读和冲突核实用 `getAnyDisk()`，实际返回第一块健康盘（`Disks/StoragePolicy.cpp:239–255`），写入却可按预留选另一块（`MT/MergeTreeDataWriter.cpp:905–918`）。记录不带盘定位。应按实际共享命名空间定位并使用写片所在盘；当前若只实现单共享盘，不能默默接受互不相同的多盘策略。另设计:384 和 `01320_create_sync_race_condition_zookeeper.sh:3` 明说不支持 Ordinary；当前构造只查 Keeper 和盘，未见对显式路径 Ordinary 表的拦截，需补该限制或指出生效的上游拦截并测。

### M8. 空错误响应会制造 LOGICAL_ERROR；取消清理分支不可达

- W:637 对所有非硬件失败调用 `getFailedOpIndex`。`DiskCommitTransactionOptions.h:41–49` 只保证用户错误才填 responses；`ZBADARGUMENTS` 不属硬件或用户错误（`Common/ZooKeeper/IKeeper.cpp:115–135`）。空响应必抛 `LOGICAL_ERROR`（`ZooKeeper.cpp:2009–2013`），违反设计:280。只对有子响应的用户错误定位，其余保留原始错误，明确未交才清理。
- W:140–150 `cancel()` 后判断 `part` 必为空（`MT/MergeTreeDataWriter.cpp:429–439` 末尾 `part.reset()`）。多分区前一片失败，后一片已上传未发送，析构不会调用预期的 undo。`IDiskTransaction.h:43–45` 也不保证析构执行 undo。按片区分未发送、未明和已交，取消流时保留必要引用，只对确定未交者清理；不能把两行简单对调后统一 undo，`parts_to_commit` 在 W:319 才整批清空，可能还含已交或未明片。

### M9. CREATE 登记丢回包后不能识别自己的半成品

S:228–234、295–321。登记 multi 已成功但回包丢失，或登记后 S:155 初始化目录失败，重试 CREATE 只要碰到同名节点就 `REPLICA_ALREADY_EXISTS`，已写的 `creator_info` 从不核实。按公开 `StorageReplicatedMergeTree.cpp:1239–1258,1329–1339` 的依据，仅对创建者、表实例、结构、登记状态均吻合且未激活的本次空副本恢复，不能接管别人的副本。与 M2 的建删互斥一起做，不另造第二套证明。

## 建议

- **官方文件边界基本合理。** `src/CMakeLists.txt:385–387` 实际是 `add_object_library`，不是实现报告:83 的 `add_headers_and_sources`。`StorageSystemReplicas.cpp:16–19,201–205` 有同名头:24 和 `StatusRequestsPool.h:230–239` 的分派依据。`registerStorageMergeTree.cpp:218–245,460,699–707,1204–1217,4763–4770` 复用 Replicated 参数和设置，不复制整套解析；web/04:22 支持各变体。注册文档把八种语法都写成无特有参数，和同文件:4758–4761 等冲突，至少写准 sign/version、Graphite 配置等必选参数。未见需要扩大公共文件改动的依据。
- **激活三操作符合直接痕迹。** R:201–213 和 web/60:506–514、`src/Coordination/tests/gtest_coordination.cpp:1465–1483` 的 Create ephemeral is_active、Set host、Set replicas 顺序一致；R:127–133、154–160 先更新再转可写也合设计。不要照 RMT 删除第三个操作。S:456–467 对已知只读提前拒写可保留：设计:707–710 要拒写，web/60:459、506–514 证实恢复链，不证明拒绝准确位置；RMT 在 `StorageReplicatedMergeTree.cpp:6477–6486` 对缺元数据早拒，在 `ReplicatedMergeTreeSink.cpp:900–915` 对临时只读重试。SMT 制片先访问 Keeper，早拒有实际依据，但标推断。`test/step2-engine/step2_test.sh:94–97` 还接受 KEEPER_EXCEPTION 等，不能证明早拒；固定检查错误码且无上传。报告第七节的普通盘准备读阻塞与已发送后查证明是两个阶段，不应拿后者解释前者。
- **做减法。** W:92–107 和 `commitPart` 多个 lambda 目前把发布、恢复、本地加载揉在一起，M1 用一个提交阶段取代两个可矛盾的 bool。W:123 和同名头:78 的 `storage_snapshot` 未再使用。W:82–89 的 CheckStat 构造与 `KeeperBlobManager.cpp:31–38` 重复，若提取用私有通用小函数，别让引擎反向依赖 BlobManager。W:177–184 无剩余片也取 Keeper，已逐块提交就跳过空收尾。不要把 `getAnyDisk()` 当本机写片身份。
- **定向验证。** 优先 `smt_insert_fake_hardware_error` + M 命中后装载异常（一次可重试、一次不可重试，关去重），验证对象、记录和两端恰一行；随后并发最后 DROP/CREATE、ATTACH 恢复两轮、同名锁/散列换代、旧目录撞号、取消时另一分区未发。`step2_test.sh:63–66` 两客户端并发不能证明 A/B 在同一批，需核实真实合批。M 不在且 B 同一开放实例才重发的判定 W:439–459、466–477、592–594 本身正确；另测 `insert_keeper_max_retries=0` 和最后一次尝试丢回包。`ZooKeeperRetries.h:191–197,220–240,299–301` 有 SMT 专用 `unconditional_retry` 痕迹，推荐只让第一次判定有机会执行，不给实际重发无限预算；具体官方用处未证实。

## 第六节 10 条待定点意见

| # | 官方痕迹及结论 |
|---|---|
| 1 `path_on_disk` | **保留独立随机目录，值标推断。** web/60:199–200 是 Get/ZOK，不含路径值。查本地官方资料、26.8 源码、测试和 casa_del_dolor 未找到 SMT 目录前缀、UUID 生成规则；`PartLog.cpp:139` 同名列不是 Keeper 节点值。`DatabaseCatalog.cpp:1734–1757` 是对符合条件且目录存在的盘清本地 UUID 路径，不是所有可写盘无条件删；表实际使用的可写 Keeper 盘在内。`MergeTreeData.cpp:4990–5012` 也表明最终清理直接递归删共享目录。`shared_merge_tree/<随机 UUID>/` 能隔离本机 DROP 和同名重建，不用各副本本地 UUID 推导；真实值只认 Keeper，不能用本机路径兜底。 |
| 2 最简加载 | **本步可接受只加活跃片。** `02482_load_parts_refcounts.sh:3`、`05227_load_outdated_parts_retryable_error.sql:2` 明说启动不加载 inactive；`MergeTreeSettings.cpp:1564–1573,1587–1593,1617–1620` 证实批量、leader、退避和 watch。U:67–111 先挂 watch 合理；全量扫和不移除不是官方最终形态。M1 的漏刷新不能等第 3 步。 |
| 3 DROP | **不接受现状，允许分步。** `04036_replicated_table_race_creation_removal.sh:2–6`、`04341_timeseries_drop_in_replicated_database.sh:4`、`04651_timeseries_recover_lost_replica.sh:10` 明说 SMT 路径不同，不能把 RMT `/dropped` 当 SMT 确证；RMT:1642–1676 是防并发的强旁证，详 M2。 |
| 4 metadata 冲突 | **本步明确失败可接受，最终应重做。** `MergeTreeDataWriter.cpp:961` 用制片快照版本，`StorageReplicatedMergeTree.cpp:7046,7085` 带版本更新；设计:439、607–609 要求按新结构重做。未找到官方 SMT 精确报错码；不要让 ATTACH 的旧结构拿新版本绕过检查。 |
| 5 ATTACH 缺副本 | **同意只读，不自动登记。** `ReplicatedMergeTreeAttachThread.cpp:157–186` 对表元数据、副本或 host 缺失都只读，SMT 专有自动重建无痕迹。与暂时无法读取区分。 |
| 6 ATTACH 断连 | **不同意用本机路径。** `StorageReplicatedMergeTree.cpp:612–633` 有未知与延迟初始化先例，web/60:459、506–514 只支持重连再激活。无 SMT 占位路径痕迹；见 M3。 |
| 7 分片格式 | **属性有据，文本编码无痕迹。** `MergedBlockOutputStream.cpp:473–479`、web/62:800 明示 SMT 不写 metadata_version.txt；`MergeTreeSettings.cpp:2142–2144` 有可选属性开关。S:560–575 可作最小版本格式，按设计:225、609 保留必需 metadata_version；不要把该文本或开关关闭后的具体字节说成官方格式。 |
| 8 memo 桶 | **60 秒是设计推断，不是官方值。** `MergeTreeSettings.cpp:1613–1616` 只证明 1800 秒保留及用途，不证明桶名或时钟。W:464–477 同一次读内容和 stat 正确；时钟慢也会落旧桶，不只回拨。第 5 步关闭清理前须防已删旧桶被慢钟 `createIfNotExists` 复开，按设计:452–457 用一致的时间依据；明确关桶冲突保留锁见 M6。 |
| 9 故障点 | `FailPoint.cpp:42,55–56,64,67–70,244` 证实名字及 ONCE/REGULAR；D:729–734 直接证明 fake hardware 在提交之后；`ZooKeeperWithFaultInjection.cpp:393–417` 证实包装位置。未找到两个 5 秒或 retry_timeout 仅令一次查询失败的官方证据，作为测试推断可用。W:341–352 的模拟若真实节点还在会被第二次读补回，不能证明最终无片名分支。报告:44 的“7 个”与列举数量不符。 |
| 10 跨块流水 | **骨架可先同步，不称行为完全相同。** `ReplicatedMergeTreeSink.cpp:322,414,437,457–460` 证明 RMT 有 delayed_parts，未见 SMT 必须同样流水的证据。后块制片失败或查询取消时，前块是否已经发布可不同；`web/04:126–136` 支持共享存储提交和同机读己写，不保证整条多块 INSERT 原子。先测多块中断，再按真实吞吐决定是否并行。 |
