# design-r1 第 5 轮代码独立审查

仅审 `f9e797c70..58cb593dd -- src`，4 个文件，+62/-19。U、V、P 分别指 `src/Storages/SharedMergeTree/` 下的 `SharedMergeTreePartsUpdater.cpp`、`VirtualParts.cpp`、`SharedMergeTreeSinkPatch.cpp`；S 指 `src/Storages/StorageSharedMergeTree.cpp`。静态推演，未编译、未跑用例、未连 pod。

## 必须改

### M1 补丁重读窗口只挡住了计划，直接安装仍能拼出“旧补丁、新边界”

U:569–595,613–619,1048–1071；V:168–179,182–203；P:336–364；S:2152–2157,2166–2181,2878–2894。

1. B 的 UPDATE 发布补丁 X 到 q，原分区是 p。P:340–349 已解锁并登记本地提交，:361 进入 S:2171 读到记录，S:2157 已构造好对象，停在进入 installPart 前。B 从没把 X 装成 Active，也没有同名 Outdated。让其他后台安装先不跑。
2. A 对 p 做 DROP PARTITION，先保留删除范围。B 同步一轮，虚拟 q 里有 X，但 p 的范围遮住 X，所以不加载它。此时 B 已经应用了 DROP。随后 A 完成缩减：先删 q 中的 X，再删 p 的范围（`ReduceBlockingPartsTask.cpp:303–315,556–572`）。暂缓物理清理。
3. B 再刷新。按本轮新代码，q 已标 incomplete，p 先读完，U:614 发布不含范围的新 p。停在下一批 q 读取之前。更新虚拟视图只拿 update_mutex，不持 switch_mutex。
4. 旧 UPDATE 继续。U:1049 的 findRecord 不查 incomplete，仍返回 q 里 X 的原 czxid。q 已知，故不走 Keeper 复核。U:1067 另读 p，已没有范围。U:1070 把 X 装成 Active，S:2179 也通过。如果 q 的读取失败或延迟，旧补丁就留在本机活跃集合。`SharedMergeTreeMutations.cpp:649–656` 会把它再带入补丁快照和结构版本下界。这里不声称单个补丁能恢复已删的普通行。

改法：在 VirtualParts 同一把锁内同时判断目标记录、原分区删除范围及两者的 incomplete。任一不完整就不直接安装，返回 false，沿用 P:363–364 的强制追赶。只在 findRecord 加一次 incomplete 判断仍不够：读完旧 q 后、读 p 前第一阶段仍可推进。无需复制整表或增加 Keeper 节点。

### M2 原分区被 FORGET 时，会先撤掉删除范围、后标记补丁，后台计划能在中间装回旧补丁

U:475–500,569–586,704–716,728–765,873–875,890,907–911,1152–1216；V:55–74,146–150,182–194；S:2068–2077,2307–2321。这里不用直接安装，走的就是本轮想保护的 makePlan。

1. B 原有活跃补丁 X，分区 q，原分区 p。A DROP PARTITION p，B 先同步到保留范围的状态：X 已转 Outdated，虚拟 q 仍含 X，p 的删除范围将它遮住。保留较长 old_parts_lifetime，暂缓物理删除。
2. A 完成范围缩减，清空 q，再 FORGET p。`SharedMergeTreePartitionCommands.cpp:1171–1188` 只要求 q 空，删除的是 p，不会一起删除 q。可关闭自动空分区清理，保留 q 的目录。
3. B 直接读 Keeper，列表有 q 没有 p。V:67–68 只给 p 标 incomplete，q 是已经认识且仍在列表中的目录。U:492 确认 p 不存在，V:149–150 将 p 和它的 incomplete 一起去掉。暂停在 U:500，尚未检查 q 的 stat。此时 q 仍有旧 X 且没有 incomplete，p 已无范围。p 不在 `changed`，新加的 :575–576 也覆盖不到它。
4. 后台 `scheduleCatchUp` 不拿 update_mutex。让它在这个暂停点派发加载，完成回调再跑一次取 Loaded。计划看到 q 有 X，边界 p 是空；V:185–189 对已确认缺失的 p 返回 true，q 的旧 stat 也匹配。U:890 传入非空替换指针，S:2071–2077 把同名 Outdated 换回 Active。U:907 的轮号校验阻止推进水位，但在切换之后，不能撤回旧补丁。即使第一阶段随后失败，已有活跃集合也被改了。

改法：原分区确认缺失也属于边界变化。在移除 p、解除它的 incomplete 之前，把该 p 的已知补丁分区一起标为未确认，直到 q 自己的后续读取完成；或把原分区移除推迟到相关 q 已复核后。不要只看 changed 中仍存在的原分区。

## 其他复核

- 上轮 M1 的普通件时序已挡住：U:704、863、1048 共用 switch_mutex。安装已检查但还没写工作集时，删除计划不能抢先枚举本机集合。反过来，计划先看到了删除，后续安装也会检查该记录。未发现本次加锁新增的反向取锁链。
- 上轮 M2 原时序（p、q 目录都在，正常计划）已挡住。U:582–595 在普通分区和补丁分区之间切开批次；原分区变更时，命中缓存的 q 也强制重读。上面两条分别是直接安装不认标记、移除 p 早于标记，不能靠增加批量大小解决。
- 上轮 M3 的同会话时序已挡住：U:1051–1056 对缺失分区重查记录 czxid，已删除和同名重建均拒绝。V:168–179 不再复制整表；U:765 留下的 stat 已包含 V:194 所比较的字段。S:2884 仍按分区取范围，不是整表复制。
- 没有另列与本轮无关的既有问题。未见需另建 Keeper 协议或照搬 RMT 复制队列的地方。`git diff --check f9e797c70 58cb593dd -- src` 通过，仅为格式检查。

不放行
