# 交办：从注释、留白、测试用例三方面找还没发现的偏离

只读：不改代码、不编译、不动 git、不起服务、不连 pod。只写你自己的报告。
代码：`/home/ham/work-clickhouse-smt/ClickHouse-official`，`main` = `5b642f227`；官方基线 `a6aeb2cf4`。判断官方行为只能用基线：`git show a6aeb2cf4:<路径>`。

## 材料（都在 `docs/official-traces/`，行格式 `路径:行号:内容`，全部来自官方基线）
- `cloud-blocks.txt`：所有 `CLICKHOUSE_CLOUD` 出现处。
- `src-mentions.txt`、`cloud-comments.txt`：源码、程序里提到 SMT / Shared* / cloud 的注释、设置、指标、故障点、报错。
- `test-mentions.txt`、`test-tags.txt`、`test-tag-reasons.txt`：测试和 CI 里的提及、`no-shared-merge-tree` 标签和理由（理由可能有多行，要打开原文件看全）。
- `docs-mentions.txt`：英文官方文档里的提及。
- `our-smt-only-failures.tsv`：官方 stateless 中我们失败、不换引擎时通过的 881 个（二进制 r5，和 main 很接近）。多数是引擎改写器的局限；旧归类见 `2026-12-19-stateless-official-report.md` 第五到七节、第十二节，和 `2026-12-20-stateless-unregistered-triage.md`。旧归类可以推翻。

## 三个方面
1. **注释**：官方注释、设置说明、指标说明、报错原文、`SettingsChangesHistory`、BuzzHouse 生成器、`tests/casa_del_dolor`、`clickhouse-test` 对 cloud / SMT 的特殊处理，明说或暗示了什么行为；我们的代码是否一致。
2. **留白**：公开版里被挖掉的地方。
   - 空的或只剩一半的 `CLICKHOUSE_CLOUD` 块；只声明没使用的设置、指标、事件、故障点、错误码；没有调用者的虚函数、参数、枚举值；只有声明没有定义的函数；公开代码里专为 SMT 留的接口。
   - 每一处：官方留它是为了什么；我们接上了没有；是接在它上面，还是绕开它自己另写了一套。
   - 声明了但我们 0 引用的，列全。
3. **测试**：
   - 带 `no-shared-merge-tree` 标签的：理由说明了官方 SMT 是什么行为；我们相同吗。不支持的东西我们却支持了，也算偏离。
   - 不带标签、涉及 Replicated 表的：官方 SMT 应当能过。我们失败的是真偏离还是改写器、环境造成的。重点看 ALTER、mutation、轻量更新、分区命令、去重、备份、system 表。
   - 直接写到 SMT 的测试和注释（例如参考输出、专用分支）。

## 要求
- 逐条过，不抽查。每份材料写清总条数、已看条数、没看的是哪些。相同的可以合并成一组，但要写组里的数量。
- 证据等级：官方直接写明 / 只有名字 / 推断。没有标签只能推断“官方能过”，不是证明。
- 已经知道的不用重复展开，但发现结论不对要说：`docs/2026-12-23-design-principle-review-result.md`（6 条已批准要改）、`docs/2026-12-23-smt-v1-ledger.md`。
- 不为凑数硬报。没有调用者不等于必须实现；先看它属于 SMT 表引擎、Shared Catalog、还是别的 cloud 功能。

## 报告
中文、短句。结构：
1. 总判断，新发现几条。
2. 新偏离清单：编号｜方面｜官方依据（文件:行、原文）和证据等级｜我们的代码（文件:行）｜后果｜改法｜严重度（必须改 / 建议 / 只登记）。
3. 0 引用的设置、指标、事件、故障点全表：名字｜官方说明｜属于什么功能｜该不该接。
4. 标签理由对照表：理由（合并同类）｜官方行为｜我们｜是否一致。
5. 失败用例里判断为真偏离的。
6. 覆盖统计和没看的范围。
边看边写进报告，别只留在对话里。
