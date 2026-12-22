# Public sources on ClickHouse Cloud SharedMergeTree (SMT) and related Cloud internals

Collected 2026-12-15. Every file below holds verbatim text (blog/docs/paper/code), with a header giving title, URL, date, author. Paraphrase appears only in this index.

Credibility levels used below:
- **Official**: ClickHouse Inc. blog, docs, paper, release slides, or the open-source ClickHouse/ClickHouse repository (code comments and setting descriptions written by ClickHouse developers).
- **Staff**: public comment by a ClickHouse employee.
- **Third party**: everyone else. Treat as hints only.

Important: SharedMergeTree, Shared Catalog, and the Cloud system tables are closed source. The richest design detail is not in the blog posts but in the open-source tree, which declares the Cloud-only settings, profile events, SYSTEM commands, and transaction hooks for `StorageSharedMergeTree` (files 30-34). Their descriptions and version history ("Cloud sync" entries) are verbatim developer text.

## Source table

| File | Title | URL | Date | What design detail it reveals |
|---|---|---|---|---|
| 01-blog-sharedmergetree-lightweight-updates.md | ClickHouse Cloud boosts performance with SharedMergeTree and Lightweight Updates | https://clickhouse.com/blog/clickhouse-cloud-boosts-performance-with-sharedmergetree-and-lightweight-updates | 2023-08-17 | Official launch post. Why RMT and zero-copy failed (per-server metadata, exclusive Keeper locks, replication-log contention); SMT insert path (part to S3, metadata to Keeper, ack, others notified by subscription); new server joins by subscribing to Keeper; graceful removal = deregister; SYNC REPLICA = fetch metadata from Keeper. |
| 02-blog-no-more-disks-stateless-compute.md | No more disks: the architecture behind stateless compute in ClickHouse Cloud | https://clickhouse.com/blog/clickhouse-cloud-stateless-compute | 2025-07-09 | Official. Shared Catalog Keeper layout (`/uuids`, `/names`, `/replicas`), global version = znode version of `/uuids`, DDL as Keeper multi with per-object version checks, object lifecycle INTENTION → CREATED → DROP_SCHEDULED → DROP_IN_PROGRESS (+ DETACHED), drop handled by background thread independent of nodes; old SMT rule "last node to replicate DROP deletes data"; userspace page cache. |
| 03-paper-vldb2024-clickhouse.md | ClickHouse - Lightning Fast Analytics for Everyone (VLDB 2024) | https://www.vldb.org/pvldb/vol17/p3731-schulze.pdf | 2024-08 | Official paper. Says Cloud architecture is deferred to a "follow-up publication" (not found). Gives the base model SMT builds on: immutable parts, refcounted inactive parts, block-hash dedup (last N=100 hashes in Keeper), replication log in Keeper, snapshot isolation by part refcount. |
| 04-docs-sharedmergetree.md | SharedMergeTree table engine (docs) | https://clickhouse.com/docs/cloud/reference/shared-merge-tree | living (2026-12-15) | Official. Leaderless async replication via Keeper; hundreds of replicas; `system.virtual_parts`, `system.shared_merge_tree_fetches`; engine args `('/clickhouse/tables/{uuid}/{shard}', '{replica}')`; insert = quorum in Keeper; consistency options; ALTER/mutation visibility; partition ops return after commit in Keeper. |
| 05-docs-shared-catalog.md | Shared catalog and shared database engine (docs) | https://clickhouse.com/docs/cloud/reference/shared-catalog | living | Official. Catalog state in (Zoo)Keeper, nothing on local disk; replica fetches latest state and applies diff; queries may wait for a metadata version; UNDROP default 8 hours. |
| 06-docs-shared-database-engine.md | Shared database engine (docs) | https://clickhouse.com/docs/reference/engines/database-engines/shared | living | Official. Short reference page. |
| 07-blog-warehouses-compute-compute-separation.md | Introducing Warehouses: Compute-compute separation in ClickHouse Cloud | https://clickhouse.com/blog/introducing-warehouses-compute-compute-separation-in-clickhouse-cloud | 2025-01-27 | Official. Several services share one storage + one Keeper; read-only vs read-write services. |
| 08-docs-warehouses.md | Warehouses (docs) | https://clickhouse.com/docs/cloud/reference/warehouses | living | Official. All services share object storage and Keeper; read-only services do no merges; every RW service merges; one service can merge for another; DB DDL can hang on idle services; backups only from primary service. |
| 09-docs-replica-aware-routing-on-demand-compute.md | Replica-aware routing; On-demand compute (docs) | https://clickhouse.com/docs/manage/replica-aware-routing , https://clickhouse.com/docs/cloud/features/on-demand-compute | living | Official. `X-ClickHouse-Replica-Tag` header, consistent hashing in the proxy (sticky routing for cache reuse and read-after-write); On-Demand Compute workers leased per query (`distributed_plan_workers_num`). |
| 10-blog-updates-part1-purpose-built-engines.md | UPDATEs Part 1: Purpose-built engines | https://clickhouse.com/blog/updates-in-clickhouse-1-purpose-built-engines | 2025-07-22 | Official. Background for patch parts (insert + merge model). |
| 11-blog-updates-part2-sql-style-updates-patch-parts.md | UPDATEs Part 2: SQL-style UPDATEs (patch parts) | https://clickhouse.com/blog/updates-in-clickhouse-2-sql-style-updates | 2025-07-24 | Official. Mutations get a block number; on-the-fly mutations; patch parts with `_part`, `_part_offset`, `_block_number`, `_block_offset`, `_data_version`; forward/reverse patch index; fallback hash join on (`_block_number`,`_block_offset`) after source parts merged; lightweight delete as patch with `_row_exists=0`. |
| 12-blog-updates-part3-benchmarks.md | UPDATEs Part 3: Benchmarks | https://clickhouse.com/blog/updates-in-clickhouse-3-benchmarks | 2025-08-07 | Official. Cost of patch parts vs mutations. |
| 13-docs-statements-system-update-delete.md | SYSTEM / UPDATE / DELETE statement docs | https://clickhouse.com/docs/reference/statements/system (and /update, /delete) | living | Official. `SYSTEM STOP/START VIRTUAL PARTS UPDATE`, `STOP/START REDUCE BLOCKING PARTS` (SMT-only), `SYSTEM UNLOCK SNAPSHOT`, `SYNC REPLICA ... LIGHTWEIGHT`; UPDATE with patch parts supported on Shared engines. |
| 14-docs-parallel-replicas-cloud.md | Parallel replicas + automatic parallel replicas (docs) | https://clickhouse.com/docs/deployment-guides/parallel-replicas | living | Official. Replicas send "announcements" of the parts they have; the coordinator builds the common part set, then hands out granule-range tasks; automatic mode decides per query from runtime statistics. |
| 14b-blog-parallel-replicas-group-by.md | How we scaled raw GROUP BY to 100 B+ rows in under a second | https://clickhouse.com/blog/clickhouse-parallel-replicas | 2025-09-29 | Official. Coordinator = node that got the query; granule-range tasks; task stealing; consistent hashing for cache locality; scaling to 100 nodes. |
| 15-docs-other-mentions.md | Other docs pages mentioning SMT (excerpts) | various clickhouse.com/docs pages | living | Official. Read-consistency KB (sticky session / SYNC REPLICA LIGHTWEIGHT / select_sequential_consistency add Keeper load); CTAS in Replicated DB; ALTER setting rules; glossary; backup notes. |
| 16-blog-multi-stage-distributed-query-execution.md | Introducing multi-stage distributed query execution in ClickHouse Cloud | https://clickhouse.com/blog/multi-stage-distributed-query-execution-clickhouse-cloud | 2026-05-27 | Official. Shuffle stages exchange intermediate data via object storage; stateless workers. |
| 17-blog-index-sharding.md | Index sharding in ClickHouse Cloud | https://clickhouse.com/blog/index-sharding-clickhouse-cloud-petabyte-scale-indexing | 2026-04-21 | Official. Every replica normally loads the whole primary index of all active parts; index sharding assigns parts to replicas by consistent hashing for index analysis (SMT only). |
| 18-blog-distributed-cache-for-s3.md | Building a Distributed Cache for S3 | https://clickhouse.com/blog/building-a-distributed-cache-for-s3 | 2025-05-28 | Official. Per-AZ cache nodes own data by consistent hashing; userspace page cache; 100-250 µs intra-AZ vs ~500 ms S3 tail. |
| 19-docs-snapshot-backup-smt.md | Snapshot backup and restore (docs) | https://clickhouse.com/docs/operations/backup/snapshot | living | Official. Lightweight snapshot = per-part lock znodes in Keeper: `/clickhouse/snapshot/committed/{snapshot_id}`, `/clickhouse/snapshot/{table_uuid}/{part_name}`; server checks locks before deleting a part; snapshot cleaner. |
| 20-blog-building-clickhouse-cloud-from-scratch.md | Building ClickHouse Cloud From Scratch in a Year | https://clickhouse.com/blog/building-clickhouse-cloud-from-scratch-in-a-year | 2023-03-16 | Official. Pre-SMT architecture (zero-copy RMT, S3 + local cache, Keeper per service). |
| 21-blog-clickhouse-keeper.md | ClickHouse Keeper: A ZooKeeper alternative written in C++ | https://clickhouse.com/blog/clickhouse-keeper-a-zookeeper-alternative-written-in-cpp | 2023-09-27 | Official. Measured SMT Keeper traffic in Cloud: each new or merged part = one Keeper multi-write (part name, files, blob locations); 240 initial parts + merges on 3 nodes = ~17.7k requests, ~70% multi-writes, ~800 watch notifications; 1M-row parts → ~147k requests; 6 months data → ~680k requests. keeper-bench-suite. |
| 22-slides-release-webinars.md | Release webinar slides (23.8 SMT, 25.7 lightweight updates, 23.3 parallel replicas, 2026 council) | https://presentations.clickhouse.com/ | 2023-2026 | Official. Only bullet points; no deck on SMT internals exists. |
| 23-blog-why-clickhouse-cloud-wins-excerpt.md | Why ClickHouse Cloud wins at real-time analytics (excerpt) | https://clickhouse.com/blog/why-clickhouse-cloud-wins-at-real-time-analytics | 2026-10-28 | Official. Summary of the stack (SMT + Shared Catalog + distributed cache). |
| 24-blog-datalakecatalog-stateless-excerpt.md | DataLakeCatalog engine in ClickHouse Cloud (excerpt) | https://clickhouse.com/blog/query-your-catalog-clickhouse-cloud | 2025-10-15 | Official. Shared Catalog also replicates DataLakeCatalog DBs. |
| 25-blog-evolution-of-clickhouse-cloud-excerpt.md | The evolution of ClickHouse Cloud (excerpt) | https://clickhouse.com/blog/evolution-of-clickhouse-cloud-new-features-superior-performance-tailored-offerings | 2025-01-27 | Official. Compute-compute separation, make-before-break. |
| 26-blog-13-mistakes-mutations-in-cloud-excerpt.md | 13 mistakes (excerpt) | https://clickhouse.com/blog/common-getting-started-issues-with-clickhouse | page date 2026-02-20 | Official. Too-many-parts, mutations on SMT in Cloud, Keeper-based insert dedup hashes. |
| 27-blog-2025-roundup-excerpt.md | 2025 roundup (excerpt) | https://clickhouse.com/blog/clickhouse-2025-roundup | 2026-01-20 | Official. Feature timeline. |
| 28-blog-release-25-7-lightweight-updates-excerpt.md | Release 25.7: Lightweight updates (excerpt) | https://clickhouse.com/blog/clickhouse-release-25-07 | 2025-08-08 | Official. Patch parts summary. |
| 29-blog-year-of-benchmarks-excerpt.md | Lessons from a year of benchmarks (excerpt) | https://clickhouse.com/blog/what-really-matters-for-performance-lessons-from-a-year-of-benchmarks | 2025-12-22 | Official. Distributed cache and UPDATE benchmark summary. |
| 30-oss-mergetree-settings-shared-merge-tree.md | MergeTreeSettings.cpp: all `shared_merge_tree_*` and Cloud-only table settings + rendered docs | https://github.com/ClickHouse/ClickHouse/blob/master/src/Storages/MergeTree/MergeTreeSettings.cpp | master 2026-12-15 | **Official, most detailed.** Parts-update leaders, virtual parts from leader/peer, merge coordinator + workers, outdated-parts quorum thread, killer, blob-list parts, memo ids, empty partitions in Keeper, per-replica nodes. |
| 31-oss-session-settings-smt.md | Settings.cpp: session settings for SMT / Cloud | https://github.com/ClickHouse/ClickHouse/blob/master/src/Core/Settings.cpp | master | Official. `select_sequential_consistency` retries/backoff for SMT; `shared_merge_tree_sync_parts_on_partition_operations`; distributed cache settings; `cloud_mode`. |
| 32-oss-server-settings-parts-killer.md | ServerSettings.cpp: parts killer, snapshot cleaner, cache hints pool, keeper multiread | https://github.com/ClickHouse/ClickHouse/blob/master/src/Core/ServerSettings.cpp | master | Official. `parts_kill_delay_period` 30 s (+0-10 s jitter), killer pool 128 threads, max 100000 condemned parts per batch; snapshot cleaner; `keeper_multiread_batch_size` 10000. |
| 33-oss-profile-events-metrics-smt.md | ProfileEvents / CurrentMetrics for SMT, Shared Catalog, coordinated merges | https://github.com/ClickHouse/ClickHouse/blob/master/src/Common/ProfileEvents.cpp | master | Official. Names the internal mechanisms: virtual parts updates (by leader, from ZooKeeper, from peer, partition discovery cache), merge/mutation assignment conflicts in Keeper, parts moved to "outdated" and "condemned" directories, outdated-parts confirmation by Keeper and HTTP, condemned parts kill requests. |
| 34-oss-code-hooks-smt.md | Open-source code that references StorageSharedMergeTree | https://github.com/ClickHouse/ClickHouse | master | Official code comments. Multi-replica transactions for SMT (`/replicas/<uuid>_tail_ptr`, `_session`, `_active`, CSN log), `virtual_parts` znode bump after commit, per-replica-group settings in Shared Catalog, lightweight backup = object keys only, RMT origin of "virtual parts". |
| 36-changelogs-smt-mentions.md | Changelog lines mentioning SMT / Shared Catalog | https://clickhouse.com/docs/resources/changelogs/ | to 2026-12-15 | Official. Bug-fix lines expose behaviour (e.g. "snapshot of previous virtual parts", SYNC REPLICA without waiting, Shared Catalog DROP on secondary replicas). |
| 37-blog-make-before-break-excerpt.md | Make Before Break - Faster Scaling Mechanics (excerpt) | https://clickhouse.com/blog/make-before-break-faster-scaling-mechanics-for-clickhouse-cloud | 2025-04-02 | Official. New replicas added before old removed; system tables are not SMT (kept debuggable) and moved to `s3_plain_rewritable`. |
| 38-blog-on-demand-compute-excerpt.md | Announcing On-Demand Compute (excerpt) | https://clickhouse.com/blog/on-demand-compute | 2026-09-10 | Official. Per-query leased workers over SMT. |
| 39-blog-horizontal-autoscaling-excerpt.md | Horizontal autoscaling in ClickHouse Cloud (excerpt) | https://clickhouse.com/blog/horizontal-autoscaling-in-clickhouse-cloud | 2026-12-15 | Official. Added replicas take inserts and SMT merges; median 2.2 min to add capacity. |
| 40-thirdparty-jack-vanlightly-serverless-clickhouse.md | Serverless ClickHouse Cloud - ASDS Chapter 5 (part 2) | https://jack-vanlightly.com/analyses/2024/1/23/serverless-clickhouse-cloud-asds-chapter-5-part-2 | 2024-01-23 | Third party (respected analyst). Merges "coordinated through compare-and-swap on the version of data parts metadata in the Keepers" (his reading); Keeper fan-out is the scaling limit. |
| 41-thirdparty-alibaba-apsaradb-sharedmergetree.md | SharedMergeTree table engine family (Alibaba ApsaraDB ClickHouse Enterprise) | https://www.alibabacloud.com/help/en/clickhouse/product-overview/sharedmergetree-table-engine | living | Partner (runs the same engine). Mirrors official docs; describes `shared_merge_tree_fetches` as "primary keys and checksums being loaded into memory". |
| 42-thirdparty-queryplane-smt-in-practice-LOWCRED.md | ClickHouse SharedMergeTree in Practice (QueryPlane) | https://queryplane.com/blog/clickhouse-sharedmergetree-in-practice/ | 2026-06-28 | Third party, LOW credibility (contradicts official docs). Kept for completeness only. |
| 43-thirdparty-altinity-closed-source-features.md | Is ClickHouse Moving Away from Open Source? (Altinity) | https://altinity.com/blog/is-clickhouse-moving-away-from-open-source | 2023-09 | Third party. Confirms SMT and "shared metadata" were done in the private fork; no design detail. |
| 44-hn-comments-smt.md | Hacker News comments (incl. Alexey Milovidov) | https://news.ycombinator.com/item?id=41935282 and others | 2022-2026 | Staff: practical SMT replica limit ~300; block numbers allocated via Keeper consensus; write confirmed after S3 + Keeper accept; stale reads possible due to sequentially consistent metadata replication; writes may take up to ~1 s. |
| 45-talk-infoq-open-source-to-saas-excerpt.md | From Open Source to SaaS: the Journey of ClickHouse (QCon) | https://www.infoq.com/presentations/open-source-saas/ | 2024-01-16 | Staff talk, pre-SMT era: why horizontal scaling was risky with RMT (unregistered replicas block DDL, non-quorum inserts lost on scale-in). |
| 46-thirdparty-kasimeka-compute-storage-separation-review.md | state of compute-storage separation in clickhouse | https://github.com/kasimeka/clickhouse-compute-storage-separation-literature-review | 2026-01-07 | Third party. Survey of OSS alternatives (s3_plain_rewritable, zero-copy, Antalya); hearsay on "ClickHouse Private". |
| 47-thirdparty-jordivillar-serverless-clickhouse.md | Building a Serverless ClickHouse | https://jordivillar.com/blog/building-a-serverless-clickhouse | 2026 | Third party. OSS approach with `plain_rewritable`; notes zero-copy never became production ready. |
| 60-68-github-*.md | GitHub issues / PRs, 9 topic files, 78 items | https://github.com/ClickHouse/ClickHouse | 2020-2026 | See the GitHub section at the end. |

### Checked but not saved (no SMT content, or nothing new)

| URL | Reason |
|---|---|
| https://clickhouse.com/blog/clickhouse-release-23-08 | Release blog; SMT not described (only S3Queue Keeper state). |
| https://clickhouse.com/blog/horizontal-scaling-in-clickHouse-cloud | Product announcement; no SMT/Keeper detail. |
| https://clickhouse.com/videos/vldb-2024-clickhouse | Video only, no transcript; the paper (file 03) covers it. |
| https://clickhouse.com/docs/operations/system-tables/virtual_parts , .../shared_merge_tree_fetches | HTTP 404. No public column schema exists for these two Cloud system tables; only the one-paragraph descriptions in file 04 and file 41. |
| https://presentations.clickhouse.com/2025-release-25.9/ , /2026-release-26.2/ , /2025-meetupsf-3/top_features/ | Only `ENGINE = SharedMergeTree` in a text-index example. |
| https://graph8.com/build/magazine/issue-02/clickhouse-on-r2/ | Third-party self-hosted RMT on R2; only restates the "No more disks" post and quotes RFC #54644. |
| https://productionnotes.dev/..., https://oneuptime.com/... (two posts), https://anhtu.dev/..., https://www.diacto.com/..., https://coursedrill.com/..., hivebook.wiki | Generic or AI-style summaries with no primary information. Not fetched. |
| https://github.com/caiweili-gif/ClickHouse/pull/3 and /pull/4 | A third-party fork that reimplements a "SharedMergeTree" (shared part catalog, one writer, stateless readers; cross-node dedup). Not ClickHouse's design. Useful only as another reimplementation attempt. Not fetched. |
| Conference talk transcripts dedicated to SMT | None found. Searched clickhouse-presentations repo (code search), YouTube/meetup listings via web search. |
| AWS blog "ClickHouse Cloud & Amazon S3 Express One Zone" | Referenced by Alexey Milovidov (file 44); not fetched (about storage class, not SMT metadata). |

## Design facts learned

Each fact cites the file. "Inferred" marks my reading of a setting or event name, not an explicit statement.

### A. Architecture and roles

1. Replicas never talk to each other for replication. All coordination goes through shared object storage and Keeper. Replication is "asynchronous leaderless". (04, 01)
2. Every server keeps a local in-memory cache of a subset of the table metadata and learns about changes through Keeper watches ("subscription"). (01, 04)
3. A new replica joins by subscribing to Keeper and fetching only needed metadata. No locks. Graceful removal = the replica deregisters itself from Keeper. (01)
4. Engine DDL still shows RMT-style arguments: `SharedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}')`. So the Keeper root per table is `/clickhouse/tables/{uuid}/{shard}`. (04, 41)
5. Practical limit: "up to 300" replicas per table; docs say "hundreds". Keeper capacity is the limit for merge throughput. (44, 04, 01, 40)
6. The open-source tree has a per-table "cross replica id" and `getZooKeeperPath()` on `StorageSharedMergeTree`. (34)
7. In warehouses, several services (compute groups) share one object storage and one Keeper. Read-only services do not merge. Every read-write service merges; one service can run merges for another. (08, 07)
8. System log tables were not SMT (so SMT failures stay debuggable); an experimental option now writes them through an SMT pipeline with a Shared `system` database. (37, 32)

### B. What is stored in Keeper per table and per part

9. Keeper holds per part: the part name, which files belong to the part, and where the blobs of those files live in object storage. Each new part (insert or merge) is committed with one Keeper multi-write transaction. (01, 21)
9a. Measured load (3 nodes, 240 initial parts plus merges): ~17.7k Keeper requests, ~70% multi-writes, ~800 watch notifications. With ~4,000 small initial parts the same load needed ~147k requests; 24,000 parts needed ~680k. Keeper request count scales with parts created and merged, not with data bytes. (21)
10. Default layout is one Keeper node per file of a part. Since 26.9 an optional "blob-list" layout stores one consolidated `blobs.list` node per part ("O(files) to a small constant"); small files (e.g. `count.txt`, `metadata_version.txt`, minmax indexes) can be inlined in it. (30: `shared_merge_tree_use_blobs_list_for_parts`, `shared_merge_tree_blobs_list_inline_file_max_bytes`)
11. Per-replica `/metadata` and `/columns` nodes existed and were disabled by default in 25.11 "to reduce the amount of metadata in Keeper". So table metadata and columns live once per table. (30: `shared_merge_tree_create_per_replica_metadata_nodes`; 36: PR #89036)
12. Keeper keeps per-partition nodes. Empty partitions are removed after `shared_merge_tree_empty_partition_lifetime` = 86400 s. Virtual-parts discovery is per partition, uses a stat-based discovery cache, and is batched (16 partitions per batch). (30, 33)
13. "Keeper parts extra data": attributes are written into virtual parts, and blocks are committed in Keeper (default on since 26.6). (30: `shared_merge_tree_enable_keeper_parts_extra_data`)
14. There is a znode named `virtual_parts` per table that transactions "bump" after commit or rollback to trigger watchers. (34: MergeTreeTransaction.cpp)
15. Insert memoization ids are kept 1800 s "to avoid wrong actions during insert retries". (30: `shared_merge_tree_memo_ids_remove_timeout_seconds`)
16. Block numbers for part names are allocated through Keeper consensus (same as RMT); "blocking parts" exist in Keeper and a background task removes stale ones. (44, 30: `allow_reduce_blocking_parts_task`, 13)
17. Insert dedup hashes live in Keeper (RMT model: last N=100 block hashes). At SMT launch, async-insert dedup was not supported yet. (03, 01)
18. Lightweight snapshots: `/clickhouse/snapshot/committed/{snapshot_id}` and `/clickhouse/snapshot/{table_uuid}/{part_name}` (holds part compressed/uncompressed size). The server checks for a lock before deleting a part. (19)

### C. Virtual parts and the parts-update process

19. `system.virtual_parts` replaces `system.replication_queue`. It holds "the most recent set of current parts, as well as future parts in progress such as merges, mutations, and dropped partitions". (04)
20. The name comes from RMT, where `virtual_parts = current_parts + queue` (parts that will exist after the queue runs). (34: ReplicatedMergeTreeQueue.h)
21. Each table runs a "parts update" loop triggered by Keeper watches, with a fallback poll every 3600 s, retry backoff 50 ms to 5000 ms. (30: `shared_merge_tree_idle_parts_update_seconds`, `..._initial/max_parts_update_backoff_ms`)
22. A few replicas are elected "parts-update leaders" per table: at most 6 per service and 2 per AZ, re-checked every 30 s (+0-10 s jitter); budget per replica = `2.0 × tables × 2 / active replicas in AZ`. Followers read virtual parts from a leader (or a peer) over interserver HTTP instead of from Keeper. After 16 no-op updates a follower goes back to Keeper. (30, 33: `SharedMergeTreeVirtualPartsUpdatesFromPeer`, `...ByLeader`, `...LeaderSuccessfulElection`)
23. A background check detects parts that are no longer current and feeds them to the parts-update process. (30: `shared_merge_tree_enable_outdated_parts_check`)
24. `SYSTEM STOP/START VIRTUAL PARTS UPDATE` pauses this loop per table. (13)
25. `too many parts` can be counted from shared virtual parts in Keeper instead of local state (off by default). (30)
26. Replica set is refreshed in background every ≤ 1800 s (jittered); replica flags reloaded every 30 s. Flags include `snapshot_cleaner_enabled`. (30, 32)

### D. Fetches of part metadata (no data copy)

27. `system.shared_merge_tree_fetches` replaces `replicated_fetches`: in-progress fetches "of primary keys and checksums into memory". So a replica downloads part metadata (primary index, checksums, partition info), not data. (04, 41)
28. Fetch jobs are scheduled 32 at a time; a shared pool of 128 threads fills disk metadata cache at startup. (30: `shared_merge_tree_parts_load_batch_size`; 32: `max_shared_merge_tree_cache_hints_thread_pool_size`)
29. A replica can ask other replicas for a part's in-memory data (primary key, partition info) instead of reading S3, also at startup (off by default). It can ask peers for "metadata cache hints"; timeout 1000 ms per peer, then next peer, then Keeper. (30, 33: `SharedMergeTreeMetadataCacheHintLoadedFromCache`)

### E. Merges and mutations assignment

30. Original scheme: each replica selects merges itself and commits the assignment to Keeper; conflicts are detected by Keeper ("failed because of conflict in Keeper"). (33: `SharedMergeTreeMergeMutationAssignmentFailedWithConflict`) Jack Vanlightly reads this as CAS on the parts-metadata version. (40)
31. To reduce conflicts, merge selection is spread by block-number windows of 10: parts in the same window go to the same replicas; at most 5 replicas try to assign possibly conflicting merges per range. (30: `shared_merge_tree_range_for_merge_window_size`, `..._max_replicas_to_merge_parts_for_each_parts_range`)
32. After a replica merges a part of ≥ 1,000,000 rows locally, it may postpone the next merge containing it so other replicas can fetch it. (30)
33. Since 26.6 the default is **coordinated merges**: an elected merge coordinator (election check every 30 s) refreshes metadata from Keeper every 10 s, runs merge selectors, prepares `auto` = (max merge tasks per replica × active replicas) entries, and distributes them to merge workers over RPC; distribution algorithm Sainte-Laguë (default since 26.8) or water-filling. Workers poll every 10 s, or 100 ms after an action. (30, 33: `CoordinatedMerges*`)
34. Mutations are "explicitly triggered and asynchronously executed merges"; mutation metadata is shared through Keeper; merge predicate is reloaded when many candidate partitions are mutation-only. (01, 30)
35. Only read-write services merge; support can disable merges on a service (`shared_merge_tree_disable_merges_and_mutations_assignment`). (08, 30)

### F. Parts lifecycle: outdated, condemned, killer

36. Replaced parts become "outdated". Before physical deletion, a leader confirms outdated parts with other replicas over HTTP and via Keeper ("OutdatedPartsQuorumThread"), up to 1000 parts per HTTP request. Replicas are grouped by rendezvous hashing (group size 2) for this cleanup. (30, 33)
37. An inactive replica holds back removal of outdated parts and truncation of finished mutations for two Keeper session timeouts by default. (30: `shared_merge_tree_inactive_replica_cutoff_seconds`)
38. Confirmed parts move to a "condemned" area in Keeper. The "parts killer" removes condemned parts every 30 s (+0-10 s jitter), at most 100,000 per batch, with a 128-thread pool; at most 10 replicas take part per table. (32, 30, 33: `SharedMergeTreeMergePartsMovedToOudated`, `...MovedToCondemned`, `SharedMergeTreeCondemnedPartsKillRequest`)
39. Outdated parts use a "compact format" (v3, default since 25.9) to reduce Keeper load. (30)
40. Snapshot locks block deletion; snapshot cleaner runs per table on up to 3 replicas chosen by rendezvous hash. (19, 32)
41. Broken parts: automatic detach is denied above configured counts or bytes. (30)
42. Old table-drop rule (before Shared Catalog): the last node to replicate the DROP deleted the data. Now a background thread deletes data after DROP_SCHEDULED (default 8 h), independent of any compute node. (02, 05)

### G. Consistency and visibility

43. Insert returns after: part written to S3, metadata committed to a Keeper quorum. `insert_quorum` and `insert_quorum_parallel` are not needed. (01, 04, 44)
44. Other replicas see new parts asynchronously ("very low latency"). Same node or same session always sees its own writes. (04, 15)
45. `SYSTEM SYNC REPLICA t LIGHTWEIGHT` makes the replica fetch current metadata from Keeper; it no longer waits for other queries. (04, 01, 36)
46. `select_sequential_consistency=1` on SMT does not need quorum inserts; it adds Keeper requests per SELECT. It retries parts update up to 10 times with 50-1000 ms backoff (added 26.5 to reduce `UNFINISHED` errors). (04, 31)
47. Partition ops (REPLACE/ATTACH FROM/MOVE PARTITION) return once the new part set is committed in Keeper; the issuing replica reloads parts at once (`shared_merge_tree_sync_parts_on_partition_operations=1`); others catch up async. `alter_sync` defaults to 0 in Cloud. (04, 31)
48. Staff statement: "it is still possible to have a stale read on a replica due to sequentially consistent replication of the metadata". (44)
49. Queries run on a snapshot of parts with part reference counts (base MergeTree model). (03)
50. Experimental multi-replica transactions for SMT: per-replica `/replicas/<uuid>_tail_ptr`, `_session`, `_active`; CSN log; dead replicas fenced by bumping `_session`; single cleanup lease. (34)

### H. Lightweight updates / patch parts on SMT

51. UPDATE writes a patch part containing only changed columns plus `_part`, `_part_offset`, `_block_number`, `_block_offset`, `_data_version`. Patches are applied on read and during merges; after the source part was merged away, matching falls back to a hash join on (`_block_number`, `_block_offset`). Patch parts are removed once all active parts have them materialized. Supported on Shared engines. (11, 13, 28)
52. SMT launch post: higher merge throughput across replicas makes on-the-fly mutations and lightweight updates cheaper. (01)

### I. Shared Catalog (Shared database engine)

53. Keeper layout: `/uuids` (UUID → object metadata, create query, version, stage), `/names` (name → UUID), `/replicas` (each node's last applied version). Global version = znode version of `/uuids`. (02)
54. DDL = one Keeper multi-request: check versions of dependent objects, bump them (fine-grained lock), write the object, bump the global version. Conflicts fail and the node refetches. (02)
55. Each node runs a watcher thread: fetch new state, merge into memory, update its `/replicas` version. `distributed_ddl_output_mode` can wait for all nodes. Incremental fetch falls back to a full fetch after repeated failures. (02, 33)
56. Object stages: INTENTION → CREATED ↔ DETACHED; CREATED → DROP_SCHEDULED (UNDROP back) → DROP_IN_PROGRESS (data from object storage, then metadata from Keeper). Stuck INTENTION objects are garbage-collected. Atomic CTAS uses INTENTION. (02)
57. Shared Catalog replicates Shared, PostgreSQL, MySQL, DataLakeCatalog databases; supports per-replica-group settings overrides for SMT. (05, 34)

### J. Query execution on shared storage

58. Parallel replicas: the node that received the query is coordinator and also a worker; work units are granule ranges; replicas pull tasks; task stealing; consistent hashing for cache locality when cluster size ≤ `max_parallel_replicas`. (14b, 14)
59. Index sharding (SMT only): index analysis split across replicas by consistent hashing of parts. Without it each replica loads the full primary index of all parts (100-400 GiB at PB scale). (17)
60. Distributed cache: per-AZ dedicated nodes, ownership by consistent hashing; plus a userspace page cache in the compute node. (18, 02)
61. Multi-stage execution writes intermediate shuffle data to object storage. (16)

## GitHub issues / PRs (files 60-68)

About 950 search hits were screened; most were noise (CI job names containing "SMT", perf-regression bots, CPU "SMT"). 78 items kept, quoted verbatim with author, date and state. Caveat: many private details come from comments by automated accounts (`groeneai`, and `alexey-milovidov` comments marked with a detective emoji) that name private files and symbols. Credible, but not official docs.

| File | Topic | Key items |
|---|---|---|
| 60-github-keeper-layout-and-metadata.md | Keeper layout, table metadata | #64874, #89036, #108241, #99074, #109460, #102232 |
| 61-github-merges-coordination.md | Merge assignment, coordinator | #141195, #120085, #61708, #59745, #122704 |
| 62-github-parts-lifecycle-mutations.md | Outdated/condemned parts, killer, mutations | #129752, #110968, #123506, #118500, #113615, #114266, #127407 |
| 63-github-patch-parts-lightweight-updates.md | Patch parts on SMT | #120277, #119312, #117814 |
| 64-github-consistency-sync-transactions.md | SYNC REPLICA, alter_sync=3, transactions | #117395, #117517, #117365, #118824, #117822, #87125 |
| 65-github-shared-catalog-ddl.md | Shared Catalog, DDL | #126870, #124698, cloud_mode=2 items |
| 66-github-parallel-replicas-shared-storage.md | Parallel replicas, shared storage, public SMT-like engine | #26748, #105710, #136245, #101039 |
| 67-github-design-history-and-statements.md | Design history, staff statements | #13978, #44767, #54644 |
| 68-github-rmt-virtual-parts-background.md | RMT virtual parts background, SMT action locks | #47042, #76039, #129409, #110289 |

### K. Design facts from GitHub

62. Keeper paths seen on a partner SMT (Alibaba) for CREATE TABLE: `/clickhouse/tables/<uuid>`, then under `/clickhouse/tables/<uuid>/default/`: `metadata`, `columns`, `mutations`, `path_on_disk`, `replicas`; per replica `replicas/<r>/`: `is_active`, `host`, `flags`, `creator_info`, `columns`. The disk keeps its own metadata in Keeper (`/<svc>/_objects/<n>/.dir`). (60: #64874)
63. Replicas load parts by three strategies: `selectPartsForRendezvousFetch`, `selectPartsForCoordinatedFetch`, `selectPartsForFullFetch`. (60: #99074)
64. Failure mode: if Keeper refuses writes (ZOUTOFMEMORY), `SharedMergeTreeRestartingThread` never reaches `setNotReadonly()`; all SMT tables stayed read-only ~2 hours. (60: #109460)
65. The dedup block path lives in Keeper; SMT reads virtual parts plus a Keeper counter. (60: #102232)
66. The merge coordinator batches merge requests (`..._max_merge_request_size`) through `MergeSelectorApplier`. "SharedMergeTree merge process is completely different as it relies of shared storage." (61: #141195, #61708)
67. REPLACE PARTITION on SMT = 1 or 2 Keeper transactions, no wait for other replicas. SMT records a metadata version per part. (61: #59745, #122704)
68. Condemned parts are removed through the part storage without loading parts; the killer stages removal (failpoint `smt_parts_killer_pause_before_staging_part_removal`). Private symbols: `StorageSharedMergeTree::allocateBlockNumbersInAffectedPartitions`, `Mutations::applySharedData`. Mutations and metadata changes are Keeper transactions. Replica prewarms mark cache at startup. (62)
69. Patch parts on SMT: patch merges must not span the data version of a pending merge or mutation. With `select_sequential_consistency=1`, an UPDATE reads only partitions with allocated block numbers. (63)
70. `mutations_sync`/`alter_sync` = 3 is SMT-only: wait for active replicas only. `SYSTEM SYNC REPLICA` on SMT does not apply pending metadata alters (there is no replication queue). (64)
71. Shared Catalog replicas rebuild objects from the committed CREATE query instead of replaying ALTERs; stop flag for replicated DDL at `/clickhouse/stop_replicated_ddl_queries/{replica}`; `cloud_mode=2` rewrites DDL to SMT. (65)
72. Same-named parts are assumed identical on shared storage because Keeper allocates block numbers (`isSharedStorage()` hook). (66: #105710)
73. Open PR #136245 "SimpleReplicatedMergeTree" (2026-12) is a public engine close to the SMT model: one Keeper node per part, no replication log, one Keeper transaction per change, block numbers by CAS in the same transaction, version check to resolve commit outcome after connection loss. Best public reference implementation to study. (66)
74. Milovidov: SMT "uses the same principle as in this task but with only shared storage support" (#13978); Roadmap 2023: "SharedMergeTree - a table engine with a shared set of data parts" (#44767). (67)
