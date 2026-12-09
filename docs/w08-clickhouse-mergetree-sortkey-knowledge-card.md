# W08 知识卡片：ClickHouse MergeTree 与排序键

> Albert · W8：ClickHouse、MergeTree、分区、排序键、稀疏主键与扫描量。**技术 L3 通过（2026-11-30，Asia/Shanghai）**；本卡片与 W9 卡片一并提交 PR，**不自行合并**。实验材料本轮不入库。

## 这周解决什么问题

弄清 MergeTree 里排序键如何决定查询会扫描多少数据。在同一份 100 万行订单、同一套列和过滤条件上，只改变 `ORDER BY`，对照三类查询的执行计划与扫描量，解释稀疏主键的左前缀裁剪，以及为什么只提供右侧键时，通常得不到与左侧键同等的收窄。本轮不比较分区裁剪，也不按耗时给两种排序键排名。

## 核心概念

- **写入与 part**：MergeTree 的一次插入会生成不可变的 data part；后台 merge 再把小 part 合并成更大的 part，part 内部按 `ORDER BY` 排序。查询读取的是当时仍然活跃的 part。主键索引和 mark 都按 part 组织，不是一张表级的全局索引。
- **PARTITION BY 与 ORDER BY 分工**：`PARTITION BY` 决定行落入哪个分区，查询可以按分区整体跳过；`ORDER BY` 决定 part 内的物理顺序，稀疏主键沿着它做 granule 级裁剪。二者不要混为一谈。本批数据的 UTC 日期都在 2024-01，本轮故意不写 `PARTITION BY`（默认单分区 `tuple()`）：若按日分区，每个分区内日期相同，两种 `ORDER BY` 在分区内几乎分不开；若按月分区，也只有一个分区。分区裁剪是另一类实验。
- **PRIMARY KEY 默认等于 ORDER BY**：不显式声明时，主键就是排序键；若单独指定，必须是 `ORDER BY` 的前缀。ClickHouse 的主键不保证唯一，不能按传统关系数据库的主键来理解。
- **稀疏主键、mark 与 granule**：默认 `index_granularity = 8192`，每隔这么多行形成一个 granule，并对应一条 mark。稀疏主键只记录各 granule 首行的键值，用来回答「哪些组可能命中」；每个 part 上每列的 mark 再回答「从列文件的哪里开始读」。mark 与 granule 一一对应，不是一张表级全局 mark。索引跳过某些 granule 后，仍要在留下的 granule 内按条件过滤，因此 `read_rows` 往往大于最终命中行数。granule 也不是压缩块：压缩块是存储与压缩单位，裁剪粒度是 granule。
- **左前缀过滤**：稀疏索引沿着 `ORDER BY` 从左到右收窄。只提供最左侧键时，通常能按连续区间跳过大量 granule；只提供右侧键、不提供左侧键时，通常无法得到与左侧键同等的裁剪。两个条件一起使用时，两张表都可能收到很窄的范围，但不要默认扫描量必然完全相同。
- **`event_date` 的计算**：必须用 `toDate(toDateTime(event_time, 'UTC'))`，显式按 UTC 计算，不要依赖服务器时区。不要写成 `toDate(fromUnixTimestamp(event_time, 'UTC'))`：在当前 ClickHouse 中，`fromUnixTimestamp(ts, fmt)` 的第二参数是格式串，不是时区，导入会报错。
- **`OPTIMIZE TABLE ... FINAL`**：本轮在导入后执行，是为了把两表都合并到更干净的 part 布局，减少未合并小 part 对扫描量对照的干扰。它会花时间、占用额外磁盘，不是日常写入路径的建议。

## 真实实验：条件与结果

正式对照完成于 **2026-11-30 20:33:56 +0800（Asia/Shanghai）**。环境为 WSL2 Ubuntu 22.04、ClickHouse 26.11.5.8、约 31G 内存，数据库 `w8_orders`。`max_threads = 1`，并关闭 `use_query_condition_cache` 与 `use_skip_indexes_on_data_read`。结果在 `/root/clickhouse-lab/results/bench-01`，过滤值来自 `results/import-01/filters.json`。下面只采用这次正式对照；周四烟测可以观察方向，但其数字不写入本表，也不用于定级。

数据是 W7 同一份 `orders.parquet`：100 万行，生成 `seed = 42`，全表 `sum(amount_cents) = 50039843155`，`official_dataset = true`。两表列与类型相同，均无 `PARTITION BY`，导入后各剩 1 个活跃 part。唯一差别是排序键：`orders_by_date` 为 `ORDER BY (event_date, user_id)`，`orders_by_user` 为 `ORDER BY (user_id, event_date)`；主键均未显式声明，默认等于 `ORDER BY`。

三类查询都是 `SELECT sum(amount_cents) AS amount_sum, count() AS n`，过滤值为 `event_date = '2024-01-02'`、`user_id = 2360`（该用户 21 笔订单，跨 19 天）。每表每条查询先做一次 `EXPLAIN indexes = 1`，预热 1 次（不计入），再正式跑 5 次；指标来源是同一趟客户端的 `print_profile_events`。5 次正式重复里，Granules 与 `read_rows` 完全相同，扫描量可作为稳定证据。主证据是 Granules 与 `read_rows`；`query_duration_ms` 中位数只作参考，不用来排名。`read_bytes` 是逻辑读取字节，不是物理磁盘 I/O。本轮不是冷读/热读对照，也不是分区裁剪对照，默认可能落在热缓存上。

### 扫描量（主证据）

| 表 | 查询 | Granules | read_rows | log_ms 中位数 | n | amount_sum |
|---|---|---|---:|---:|---:|---:|
| `orders_by_date` | date_only | 5/123 | 40960 | 2.447 | 33566 | 1675032493 |
| `orders_by_user` | date_only | 123/123 | 1000000 | 7.599 | 33566 | 1675032493 |
| `orders_by_date` | user_only | 34/123 | 278528 | 5.186 | 21 | 1208087 |
| `orders_by_user` | user_only | 1/123 | 8192 | 2.275 | 21 | 1208087 |
| `orders_by_date` | date_user | 1/123 | 8192 | 2.737 | 1 | 87626 |
| `orders_by_user` | date_user | 1/123 | 8192 | 2.673 | 1 | 87626 |

同一过滤条件下，两表的 `n` 与 `amount_sum` 完全一致。总 granule 数 123 等于 `ceil(1000000 / 8192)`。只按日期时，`orders_by_date` 扫 5 个 granule、40960 行，`orders_by_user` 扫全部 123 个、100 万行，约 24 倍；一天约 3.3 万行，相当于约 4 个完整 granule 再加边界，与「扫 5 个」相符。只按用户时结论反过来：`orders_by_user` 扫 1 个 granule、8192 行，`orders_by_date` 扫 34 个、278528 行，约 34 倍。按日期排序的表并没有退化成全表扫描：`user_id = 2360` 的 21 笔订单散落在 19 个日期的 granule 里，大约每个相关日期会碰到 1 到 2 个 granule，所以是 34/123 而不是 123/123。这比全表好，但仍远多于把 `user_id` 放在最左侧时的 1 个 granule。

两个条件一起用时，本轮两表都是 1/123、8192 行，扫描量恰好相同，但 `read_bytes` 仍不同（81406 对 147456）。即便 granule 数和 `read_rows` 一样，逻辑读取字节也不必相同，更不能推广成「组合条件下列扫描量总是一样」。

跳过 granule 之后仍要在留下的 granule 内过滤：只按日期时命中 33566 行，却读了 40960 行（恰好 5 × 8192）；只按用户在 `orders_by_user` 上命中 21 行，组合条件在两表上各命中 1 行，却都读了整整 1 个 granule（8192 行）。

### 耗时只能当参考

方向与扫描量一致，但倍率小得多。只按日期是 2.447 ms 对 7.599 ms，大约 3 倍，而扫描行数大约 24 倍；只按用户是 5.186 ms 对 2.275 ms；组合条件是 2.737 ms（2.592–2.780）对 2.673 ms（2.316–2.894），区间还有重叠。100 万行在热缓存、单线程下本来就很快，常数开销会占很大比重。`client_ms` 大约都在 54–67 ms，小查询明显被客户端开销主导，不能用来排名。

## 证据支持的取舍

| 工作负载 | 优先考虑 | 不要忘记 |
|---|---|---|
| 以按日期过滤为主 | `ORDER BY (event_date, user_id)` | 只按用户查时仍可能扫到不少 granule；本轮是 34/123，不是全表，也远不如用户在最左 |
| 以按用户过滤为主 | `ORDER BY (user_id, event_date)` | 只按日期查时可能退化为整表扫描；本轮是 123/123、100 万行 |
| 日期与用户经常一起出现 | 两种键在本轮都能收到 1 个 granule | 这是本轮观察，不是「组合条件下扫描量总是相同」；`read_bytes` 已不相同 |
| 需要按分区整体跳过 | 另做 `PARTITION BY` 实验 | 本批数据全在 2024-01，按日或按月分区都会让本轮排序键对照失真，故未设置 |

## 易错点与边界

1. **「主键保证一行一个键值。」** 错。MergeTree 的主键默认等于排序键，是稀疏的，也不保证唯一。
2. **「只过滤右侧键，也能像左侧键那样裁剪。」** 错。稀疏索引沿左前缀工作。本轮只按日期时，用户在最左的表扫了整表；只按用户时，日期在最左的表扫了 34 个 granule，约为另一张表的 34 倍。
3. **「按日期排序再只按用户查，一定是全表扫描。」** 错。同一用户会散落在多个日期的 granule 里，相关日期附近仍可能被选中。本轮是 34/123，不是 123/123。
4. **「组合条件下列扫描量总是一样。」** 错。本轮恰好都是 1/123、8192 行，但 `read_bytes` 为 81406 对 147456；换一批数据或边界时，Granules / `read_rows` 也不必相同。
5. **「谁耗时更短，谁的排序键就更好。」** 错。不要用 `client_ms` 排名，也不要只凭 `query_duration_ms` 定级。本轮扫描行数可差约 24 倍，耗时中位数只差约 3 倍；组合条件的耗时区间还重叠。这更说明常数开销和缓存状态会掩盖扫描量差异。
6. **「`read_bytes` 少了，就是磁盘少读了同样比例。」** 错。它是逻辑读取字节，不是物理磁盘 I/O。跳过一些 granule 也不等于物理 I/O 按相同比例下降。本轮未做冷热读对照，也没有拆 CPU 与实际磁盘 I/O。
7. **「`OPTIMIZE FINAL` 是日常写入的推荐步骤。」** 错。它只是为了让本轮对照更干净，改变了 part 布局，不代表日常合并刚完成时的状态。
8. **「`toDate(fromUnixTimestamp(event_time, 'UTC'))` 可以用来指定时区。」** 错。当前 ClickHouse 中该函数的第二参数是格式串。应使用 `toDate(toDateTime(event_time, 'UTC'))`。
9. **「按日或按月分区后再比较这两种排序键即可。」** 对这批数据不成立。按日分区后每个分区内日期相同，两种 `ORDER BY` 几乎分不开；按月则只有一个分区。本轮无分区，是有意控制变量，不是漏写。
10. **「周四烟测已经可以定级。」** 错。烟测默认只跑一轮、非正式口径。L2/L3 只用周六正式对照与随后写完的解读。

其它口径：默认单线程，不外推多线程；5 次正式重复的 max 不是 p99，没有统计置信区间；200 行一类的合成烟测往往整表只有 1 个 granule，不能说明排序键差异。

## 技术验收与交付状态

- **原计划本周达标是 L2–L3**：能够分析查询计划，解释排序键与数据扫描量之间的关系。按统一标准，L2 是能独立运行、修改、测试和排查；L3 是能提出假设、测量基线、定位问题、优化并复测，用证据完成一次工程分析。
- **技术验收实际通过 L3**（2026-11-30，Asia/Shanghai）。依据是 `/root/clickhouse-lab/results/bench-01` 的正式对照，以及比较报告中按 Granules 与 `read_rows` 写完的解读：假设、基线、可重复测量和受口径约束的结论都在。这不是因为已经通过 L2 就自动算作 L3，也没有把周四烟测当作 L3 依据。
- **本卡片已写出；第一次求职检查点尚未开始。**
- **仓库交付：本卡片开 PR 入库，不自行合并；比较报告与脚本本轮不入库。** 技术 L3 与仓库交付分开记录。卡片内预留的相对链接若仓库中尚无对应文件，以实验机路径为准，勿制造 404 死链。

### 来源

数字取自周六正式对照，未把周四烟测抄入结果表，也未在本环境重跑实验。实验机路径如下；仓库中的相对路径是预留位置，材料尚未入库。

- 正式对照目录：`/root/clickhouse-lab/results/bench-01/`（`bench_summary.txt`、`metrics.tsv`、`precheck.txt`、`warmup.tsv`、`explain-*.txt`、`report_draft.md`）
- 过滤值：`/root/clickhouse-lab/results/import-01/filters.json`
- 本轮仅入库知识卡片；bench-01 / README / 比较报告仍在实验机，不随本 PR 入库。
- 实验脚本：`import_orders.sh`、`run_queries.sh`、`run_bench.sh`（与 README、报告模板一同发放）
