同意：纯结构 ALTER 等 `metadata_version`；变更与 OPTIMIZE、DROP、TRUNCATE 共用远端等待接口（实现推断），先确认全局完成，再按目标副本的本地更新通知等待应用；不另用 `mutations_pointer`，避免额外 Keeper 写入和无关分区互相阻塞，执行失败须在等待全局完成时就能返回。
