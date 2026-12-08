# 股票系统 问题排查与优化记录

> 整理日期：2026-11-03 · 排查环境：Windows 主机 192.168.31.231（`E:\stock`）
> 数据支撑：`E:\stock\data\logs\backend.log` 全量统计 + 代码链路分析
>
> **更新 2026-11-03 夜间**：第三、四节的 tdx-api 22s、enriched 51s 等问题已处理并上线，
> 详见第六节；同时新发现两个**数据静默丢失**问题（竞价被覆盖、quote_ticks 未落盘），
> 状态为待修，见第六节「三」。
>
> **更新 2026-11-04（盘中实测 + 收盘后修复）**：历史重算重复扫描修掉（42s→4.3s）、
> 数据龄标注与监控评估异步化上线、候选池高频盯盘（A 方案）上线；
> 竞价覆盖/竞价盘中不可用、分钟策略采样粒度、全市场取数限主板等仍待处理，见第七节。
> 其中 6.3 的「quote_ticks 未落盘」已证伪（误判），7.8 记录了全部误判与教训。

本文记录本次会话对「抖音策略（真假上引线）」及「TickFlow Stock Panel 后端」的
完整排查结论：哪些已修复、哪些是遗留风险，供后续维护参考。

---

## 一、抖音策略（真假上引线）研究结论

### 核心结论：原策略是负期望，唯一有效的方向是「追强」

1. **作者核心命题证伪**：0.5% 量能阈值对后续涨跌无预测力
   （冲高回落子集 `<0.5%` 拉升率 34.1% vs `>=0.5%` 33.0%，差 -1.0%）。
2. **买点方向相反**：「回踩均价线/锚点」筛出的是「冲高回落」弱势子集
   （5 日≥+5% 概率仅 33.2%），而「未回落」子集是 73.6%。
3. **博主真实盈利案例全是「未回落/涨停」**（山东矿机/上海沪工/海阳科技/赛福天，
   5 日最高 +13%~+42%），失败案例（万年青/科陆电子）全是「冲高回落」收跌。
   —— 博主口头教「回踩买」，实际赚的是「追强」。
4. **可交易结论**：追强 = 封板预测问题。盈亏平衡需封板率 ≥ 35.7%（全事件仅 13.5%），
   反推因子闸（to20 低 + vr5 高 + dh20 高 + mvb 大）能把封板率抬到 top5% 的 38.4%，
   期望勉强转正（+0.2%~+0.5%），属薄边、小样本策略。

### 落地产物

- `data/strategies/custom/custom_chase_strength.py` —— 拉直线追强(封板预测)，
  seal_score 排序，1m 分钟策略，已支持实时监控。
- `custom_shadow_v4.py` —— 默认方向改为追强、快进快出（止损 -3%/1 日）。
- 研究脚本在 `docs/zhihu/抖音策略/research/`（gitignore，仅本地）。

---

## 二、后端性能/卡死问题（已修复）

### 1. 历史策略回填把 1m 策略塞进 1d 跑 → 刷报错
- 根因：`auction_replay.backfill_recent_strategy_history` 的 `requested_ids`
  未按 timeframe 过滤，分钟策略被按 `timeframe="1d"` 回填，抛
  `does not support timeframe '1d'`。
- 修复：只回填 `"1d" in timeframes` 的策略（`backend/app/services/auction_replay.py`）。

### 2. 分钟策略无法开启监控
- 根因：`monitor_rules.save_rule` 硬编码 `timeframe="1d"` 校验。
- 修复：按策略自身周期（1d/1m）校验；并给 `MonitorRuleEngine` 注入分钟K加载器，
  `_match_strategy` 对 `minute_filter` 后端走 1m 上下文（history=当日分钟K +
  daily_history=日线窗口）。
- 提交：`cf98849`（feat(monitor)）。

### 3. enriched 历史缓存 TTL 太短 → 每 5 分钟卡 51 秒 ⭐ 最大卡顿源
- 实测：`_load_enriched_history` 重算一次 **51s**（最大 199s），而 TTL 只有 5 分钟，
  行情轮询/监控每 5 分钟触发一次同步重算，一天 **69 次 ≈ 58 分钟**，且持有
  single-flight 锁阻塞所有需要历史的线程，把行情轮次从 19s 拖到 39s/130s。
- 修复：TTL 5min → 1h；扫描从全量 `**/*.parquet` glob 改为按 `date=` 分区精确拼接。
  - 提交：`c2e6e7b`（perf(screener)）。

### 4. 回填矩阵内存泄漏 → 后端涨到 19.5GB ⭐ 卡死根因
- 根因：`auction_replay._build_dynamic_frame` 的矩阵 cache_key 含 `trade_day`，
  每个历史交易日新建一份矩阵缓冲且**从不释放**（只有 reload 才清），逐日累积数 GB。
- 修复：`engine.release_realtime_matrix(cache_key)` + 回填用完立即释放。
- 效果：内存 19.5GB → ~1.2GB，`/api/screener/cached-result` 从 9s → 0.2s。
- 提交：`9103174`（fix(strategy)）。

### 5. 其它顺手修复
- `daily_history_bars` 60→90：`_vol_ma60` 至少需要 60 根历史，60 根是"刚好够"，
  任一标的停牌一天就会被静默剔除。
- 监控对分钟策略给清晰中文提示（后被「支持分钟监控」取代）。

### 6. 用户原有改动一并提交（非本次发现）
- `16b323ab`：分钟K分区路径按 Path 拼接（Windows 反斜杠下 rsplit("/") 失效）。
- `be63340f`：select 参数按 options 的 value 归一化（`[{label,value}]` 形态）。

---

## 三、剩余卡死风险（未修复，按优先级）

### 🔴 1. E 盘只剩 4.2GB（磁盘快满，最紧急）
```
E: 200GB → 剩余 4.2GB
├── WeGameApps     156.7GB   ← 游戏占的，非股票系统
├── stock            9.3GB   ← 股票系统自身数据
├── JSYOS            6.1GB
└── google_download  4.2GB
```
- 股票数据本身只 9.3GB（quote_ticks 4.7GB + kline_minute 1.6GB + …），问题不大。
- 但 E 盘快满会直接卡死：分钟K同步、逐笔成交写入、parquet 落盘一旦写不进去即失败/挂起。
- **建议**：清理/迁移 WeGame（156.7GB），给 E 盘留 20-30GB 余量。

### 🟠 2. tdx-api 行情拉取 22 秒/轮（最大持续瓶颈）
- 每轮行情刷新 22s（目标 3s，超 6 倍），阻塞行情线程，监控/分钟快照全顺延。
- 根因在 `E:\tdx-api`（Go 编译的 exe）：单批 50 只 ~1.27s，5579 只 = 112 批。
- 后端并发已试过 8→16 无效（瓶颈在 tdx-api 自身吞吐）。
- 修法：加大单批数量 / tdx-api 内部缓存 / 优化查通达信源头的批量。

### 🟠 3. enriched 历史重算 51s（1 小时一次的全局卡顿）
- TTL 已拉到 1h，但每次重算仍 51s，且持有 single-flight 锁，**阻塞所有需要历史
  数据的请求**（监控、screener run_all、cached-result）。
- 冷启动或每小时 TTL 过期都会来一次。
- 修法：盘后预计算 + 后台异步刷新 + 旧缓存兜底。

### 🟡 4. 监控评估串在行情线程
- `_fetch_quotes`（行情线程）→ `_evaluate_monitors`（同步）→ 日线+分钟策略扫描，
  全串一条链。行情慢 1 秒，出票晚 1 秒。
- 修法：监控评估挪到独立线程/队列，行情线程只产快照，监控异步消费。

### 🟡 5. 单 worker + 内存基线 ~10GB
- uvicorn 未配 `--workers`，所有 HTTP 共享一个事件循环 + 有限线程池；
- 内存基线 ~10GB（实时矩阵 buffer + 历史缓存）。回填泄漏已修，但基线偏高，
  再有一个泄漏点仍会涨。
- ⚠️ 不能简单加 `--workers`：后台单例任务（行情轮询/监控）会在多 worker 下重复起。

---

## 四、关键实测数据（2026-11-03 全量日志统计）

| 阶段 | 次数 | 总耗时 | 均值 | 最大 |
|---|---|---|---|---|
| 行情刷新（tdx-api 拉取+处理） | 400 | 7792s(≈2.2h) | 19.5s | 28.5s |
| enriched 历史重算 | 69 | 3502s(≈58min) | 51s | 199s |
| enriched 全量 | 373 | 1236s | 3.3s | 31.7s |
| enriched 增量 | 373 | 747s | 2.0s | 40.7s |
| 分钟快照落盘 | 192 | — | 40万行/轮 | 125万行 |
| 行情轮次超间隔 | 397 | — | 38.8s | 130.9s |

---

## 五、提交记录（本次会话）

| 提交 | 内容 |
|---|---|
| `16b323ab` | fix(minute): 分钟K分区路径按 Path 拼接 |
| `be63340f` | fix(backtest): select 参数按 value 归一化 |
| `12b59325` | fix(strategy): 分钟策略不进日线回填/监控 |
| `cf98849` | feat(monitor): 分钟策略支持实时监控 |
| `c2e6e7b` | perf(screener): enriched 历史缓存 TTL 1h + 日期分区扫描 |
| `9103174` | fix(strategy): 释放回填按日矩阵，修复内存累积 |

---

## 六、2026-11-03 夜间续：tdx-api 连接池 + 行情链路优化

> 本轮目标：把「行情刷新 19.5s」压到接近网络极限，并让 tdx-api 在代理抖动后能自愈。
> 全部改动已上线 Windows（`E:\tdx-api\tdx-api.exe` + `E:\stock` 后端）。

### 6.1 tdx-api 连接池（Go 侧，源码 `docs/zhihu/tdx-api`）

#### 定位到的六个问题（源码级）

| # | 位置 | 问题 |
|---|---|---|
| 1 | `client.go` `SendFrame` | 持 `sendMu`，**每条连接严格串行**，吞吐 = 连接数 / 单批 RTT |
| 2 | `web/server.go` `initQuotePool` | 连接池大小**硬编码 4**，且所有接口（行情/日K/分钟/代码表）共用这一个池 |
| 3 | `web/server_api_extended.go` | `handleBatchQuote` **硬限 50 只**，而协议实测上限是 80 |
| 4 | `web/server.go` `init()` | 同步 `DialDefault`，代理不通时在 40+ 节点里逐个试（每跳 sleep），**进程活着但 8080 十几分钟不监听** |
| 5 | `pool.go` `NewPoolLazy` | 先**同步** `dialMany` 再 `StartSupervisor`，首次慢拨号导致自愈循环**永不启动** → "启动即失联且永不重试" |
| 6 | `pool.go` 补拨路径 | `requestRepair` 通道容量只有 **1**（8 条同时断被压成 1 次信号）；`repairOne` **1 条/分钟**；只在"有请求失败"时触发 |

#### 本轮改动（提交 `bbe3476`，仅本地，未 push——origin 是上游仓库）

- `ensureLoop`：每 5s 保证连接数，失败退避 1s→30s，**永不放弃**，`Discard` 时立刻唤醒
- `healthLoop`：每 20s 用 `GetCount` 探活空闲连接，僵尸连接摘除后立即补拨
- **准入探活**：每条连接入池前先探一次（轮转代理约 50% 出口到不了通达信）
- `NewPoolLazy`：先起 supervisor，首次补拨异步触发，构造函数不阻塞
- `init()` 网络初始化全部后台化，HTTP 立即监听
- 池为空时 `tdxCall` 快速失败（不再让后端线程各等 45s ctx 超时）
- `dialTCP` 内重试 `TDX_SOCKS5_DIAL_ATTEMPTS`（轮转代理下重试即换出口 IP）
- `NewRangeDial` 单次最多试 `TDX_DIAL_HOST_LIMIT` 个节点 + **起始位置轮转**
- `NewRandomDial` 改用全局 `rand`（并发拨号下私有 `*rand.Rand` 有数据竞争）
- 池大小 / 批次上限 / 探活节奏等全部 env 化

#### 实测依据（本地基准 + 线上）

```
代理链路: SOCKS5 握手 0.20~0.25s; 单批 80 只完整往返 0.55~0.70s
批次上限: 50 通过(512ms) / 80 通过(532ms) / 120、200 → 「预期N个，实际80个」= 协议硬上限 80
全市场 6787 只 / 84 批:
  4 连接 · 50/批  = 21.7s  (305 只/s)   ← 改前基线，与线上 19.5s 吻合
  4 连接 · 80/批  = 14.6s  (440 只/s)
  8 连接 · 80/批  =  8.0s  (830 只/s)   ← 甜点
 16/24 连接       = 不稳定，代理商主动掐连接(use of closed network connection)
 32 连接          = 8.0s，与 8 连接持平 → 单节点侧有上限，靠加连接无收益
```

#### 已验证的自愈行为

```
22:48:20 行情连接池初始化成功, 目标 8 条 (实际 0 条)   ← 构造函数不阻塞，HTTP 立刻可用
22:48:20 服务启动成功
22:48:31 [连接池] 自愈补拨恢复 8 条, 当前 8/8          ← 11 秒补满
```

### 6.2 后端行情链路

| 提交 | 内容 | 效果 |
|---|---|---|
| `d3b878dd` | 批次 50→80、并发 4→8、Python 侧闸门 4→8 | 19.5s → 8.3s |
| `3b135a81` | 行情轮分段计时：`行情轮 8.6s (取数 8.6s / 监控 跳过), 距上轮 11.2s` | 为"监控异步化"提供判据 |
| `79624eb9` | 指数/ETF 全量 enriched 只扫所需日期分区，不再 `**/*.parquet` 全量 glob | 指数段 1749ms → 332ms |

**为什么指数段要改**：`kline_index_daily` 有 **2874 个 `date=` 分区（2015 至今）**，
而每轮只需要最近 90 天 + 60 天暖机。原实现为 4 只指数枚举 11 年的分区元数据。

#### 当前行情轮的耗时构成（收盘后实测）

```
行情轮 8.6s
├── 行情拉取（5579 只 / 70 批 / 8 连接）  6857ms   80%  ← 代理链路物理下限
├── MySQL 快照写入                        482ms    6%   ← 可异步化
├── 指数 enriched 全量                    332ms    4%   ← 已优化(原 1749ms)
├── 股票 enriched 增量                    238ms    3%
└── 其它（广播/写盘/通知）                ~700ms   8%
```

### 6.3 待修的两个数据静默丢失问题（收盘后处理）

#### P0：当天竞价数据被实时行情写覆盖

**现象**：`kline_daily_enriched/date=2026-11-03` 的 13 个 `auction_*` 列全为 null，
而 `2026-11-02` 正常（5566/5571 非空）。

**根因**：
```python
# repository.py `_optimistic_upsert_partition` 的合并语义
pl.concat([existing, incoming]).unique(subset=["symbol","date"], keep="last")
#                                          incoming 整行覆盖

# ENRICHED_STORAGE_COLS 包含全部 13 个 auction_* 列，
# 而实时行情路径算不出这些列（必为 null）→ 整行覆盖即清空
```

**触发面**：盘后管道（默认 15:35）`apply_auction_result_fields_to_enriched` 附着竞价之后，
任何一次实时 enriched 写都会抹掉 —— 包括**后端重启**（`_prime_quotes_once()` 启动即抓一轮）、
手动 `POST /api/intraday/refresh`、盘后数据修正。

**证据**：
```
date=2026-11-03\part.parquet  LastWriteTime = 2026/11/3 22:54:03   ← 当晚手动刷新改写
date=2026-11-02\part.parquet  LastWriteTime = 2026/11/2 15:41:14   ← 管道附着后未再被写
```

**临时恢复**（已验证可用，12.5s）：
```bash
curl -X POST http://127.0.0.1:3018/api/kline/sync_auction_results
# {"date":"2026-11-03","enriched":{"rows":5570,"populated":5542,"changed":true}}
```
数据源（MySQL 逐笔成交）是完整的，所以能重新附着。

**修复方案（待实施）**：在 `_optimistic_upsert_partition._merge` 内增加"保留列"语义，
按 symbol 对 `auction_*` 做 `coalesce(incoming, existing)`，调用方
`merge_live_enriched*` 传 `preserve_cols=[c for c in ENRICHED_STORAGE_COLS if c.startswith("auction_")]`。
成本：5500 行多一次 join（几毫秒）。语义：实时能算的列照常更新，算不出的竞价列保留已附着值。

#### P1（已证伪）：quote_ticks "一周未落盘" —— 是排查命令写错，数据正常

2026-11-03 夜间用 `dir /s /b ...\date=X` 判断为"0 个文件"，**该结论作废**：
命令在 expect/ssh 转义下失效，误报"找不到文件"。

2026-11-04 09:37 用 Python `glob` 复核：
```
quote_ticks\date=2026-11-03 : 1316 个文件
quote_ticks\date=2026-11-04 :  317 个文件（盘中持续写入）
quote_ticks\date=2026-10-31 :    0 个文件（周六，正确）
```
落盘路径 `date=X\hour=HH\part-*.parquet`，`quote_ticks 追加失败` 日志 0 条。
**结论：秒级事实层工作正常，无需处理。**

**教训**：远程判断"文件不存在"必须用脚本（Python/PowerShell 原生 API），
不要用 `dir /s /b` 经 ssh + expect 传参，容易静默失效。

#### P0'：盘中「监控评估」8~22s，根因是 enriched 历史窗口重算

2026-11-04 09:34–09:37 盘中实测：

```
行情轮 23.4s (取数 13.7s / 监控  9.8s)
行情轮 38.5s (取数 16.4s / 监控 22.0s)
行情轮 36.2s (取数 15.2s / 监控 21.0s)
行情轮 21.3s (取数 13.1s / 监控  8.2s)
「超过目标间隔」已累计 122 次
```

监控段的根因（`screener.py` `_load_enriched_history`）：
```
09:30:10 cache miss, computing (2026-11-04, 81)...
09:30:38 computed in 28520.8ms, 454655 rows
09:30:45 cache miss, computing (2026-11-04, 90)...
09:31:11 computed in 26207.9ms, 504218 rows
```

**两个窗口各算一遍**：缓存条目记录 `compute_lookback`，81 的缓存无法满足 90 的请求
（`cached_lookback >= lookback_days` 判定），于是同一小时内做两次全量重算，
每次 26~28s，且持 single-flight 锁阻塞所有需要历史的评估。

**修复路径（按性价比）**：
1. **窗口归一**：把 `_HISTORY_LOOKBACK_FLOOR` 抬到策略最大需求（当前 90），
   让 81 的请求复用 90 的缓存 → 从"两次"变"一次"，改一个常量。
2. **SWR**：TTL 过期时先返回旧帧 + 后台重算，避免阻塞监控评估。
3. **重算提速**：`_compute_enriched_batches` 现在每 256 只就全量重扫一遍分区
   （22 批 = 扫 22 遍），改为先整帧 collect 一次再分批。

### 6.4 明天（2026-11-04）盘中验收清单

```bash
grep "行情轮" E:\stock\backend.err.log | tail -20      # 分段耗时
grep "超过目标间隔" E:\stock\backend.err.log | tail     # 轮次是否被拖长
grep -E "连接池|补拨" E:\tdx-api\tdx-api.err.log | tail # 自愈行为
grep "quote_ticks 追加失败" E:\stock\backend.err.log    # P1 定位关键
```

| 现象 | 结论 |
|---|---|
| `行情轮 8~10s`，监控段 < 0.5s | 监控异步化收益太小，不做 |
| 监控段 2~5s | 值得做异步化，收益 = 监控段耗时 |
| `超过目标间隔` 明显少于以前的 397 次/天 | 优化生效 |
| `监控 跳过` 出现在 9:31–11:30 / 13:00–15:00 | 门控异常，需排查 |
| `enriched 全量: 4 只` 又回到 1.5s+ | 分区路径回退到全量 glob 了 |
| 出现 `一次最多查询` | Python 与 sidecar 批次不一致 |

### 6.5 本轮提交记录

| 提交 | 仓库 | 内容 |
|---|---|---|
| `bbe3476` | `docs/zhihu/tdx-api`（本地，未 push） | fix(连接池): 常驻自愈 + 准入探活 + 启动不再被拨号阻塞 |
| `d3b878dd` | 主仓库 | perf(tdxapi): 行情批次 50→80, 并发与 sidecar 连接池对齐 |
| `3b135a81` | 主仓库 | feat(quote): 行情轮分段计时 —— 取数/监控评估分开打点 |
| `79624eb9` | 主仓库 | perf(quote): 指数/ETF 全量 enriched 只扫所需日期分区 |

### 6.6 新增环境变量（均在 `E:\tdx-api\start.ps1` 可调，全部可回退）

| 变量 | 默认 | 作用 |
|---|---|---|
| `TDX_QUOTE_POOL` | 8 | 行情连接池大小 = 并发上限 = 同时使用的出口 IP 数（旧值 4） |
| `TDX_QUOTE_BATCH_MAX` | 80 | sidecar 单请求上限（旧值 50） |
| `TDX_API_QUOTE_BATCH` | 80 | Python 单批只数（旧值 50），需与上一项同步 |
| `TDX_API_REALTIME_WORKERS` | 8 | Python 并发拉取线程数（旧值 4） |
| `TDX_API_HTTP_CONCURRENCY` | 8 | Python 侧全局闸门（旧值 4；不放宽则 8 条池只能同时发 4 个请求） |
| `TDX_POOL_SUPERVISOR_INTERVAL_MS` | 5000 | 自愈循环间隔 |
| `TDX_POOL_HEALTH_INTERVAL_MS` | 20000 | 空闲连接探活间隔 |
| `TDX_POOL_PROBE_TIMEOUT_MS` | 8000 | 探活超时（与 client Wait 对齐） |
| `TDX_POOL_VERIFY_ATTEMPTS` | 3 | 准入探活时单条连接最多重拨几次 |
| `TDX_POOL_REPAIR_BURST` | 4 | 一轮补拨最多几条（旧值 1 条/分钟） |
| `TDX_SOCKS5_DIAL_ATTEMPTS` | 3 | 拨号内重试次数（旧值 1） |
| `TDX_HOST_SWITCH_DELAY_MS` | 800 | 换节点等待（旧值 2000） |
| `TDX_DIAL_HOST_LIMIT` | 6 | 单次拨号最多试几个节点（旧值遍历全表） |
| `TDX_QUOTE_SPREAD_NODES` | false | 打散 TDX 节点（默认关；单节点 8 连接已能跑满） |

**完全回滚**：`TDX_QUOTE_POOL=4 TDX_QUOTE_BATCH_MAX=50 TDX_API_QUOTE_BATCH=50`，无需改代码。

### 6.7 收盘后「全堵塞」：历史重算重复扫描 22 遍（已修复）

**症状**（2026-11-04 16:20）：前端 `/api/data/focus-readiness` 请求 30s 超时，
策略页、看板等需要历史数据的接口全部排队。

**定位**（日志）：收盘后策略批量跑 4 个日期 × 3 个窗口（81/90/91），
每个组合都是独立缓存键：

```
16:17:18  _load_enriched_history(2026-10-29, 81): 48.8s
16:17:59  _load_enriched_history(2026-11-04, 90): 40.2s
16:18:46  _load_enriched_history(2026-11-03, 81): 47.1s
16:19:28  _load_enriched_history(2026-11-03, 91): 42.6s
16:20:30  _load_enriched_history(2026-11-04, 91): 45.5s
本次会话 cache miss 累计 26 次
```

`_load_enriched_history` 外层是 `_singleflight_history_load`（一把全局锁），
26 次重算只能串行，累计占用锁约 18 分钟 → 交互请求排队超时。

**根因**：`_compute_enriched_batches` 在每批 256 只的循环里对同一个
`history_lf` 重复 `scan + filter + collect`。全市场 22 批 = 同一批 parquet 被扫 22 遍，
且每次都要重新枚举 ~90 个分区的元数据（IO 成本与行数无关）。

**修复**（`8c1fdc28`）：整帧物化一次（约 50 万行 × 十几列，几十 MB），后续按 symbol 切片。

**效果**：

```
_load_enriched_history 单次重算   40~49s  →  4.3s   (-90%)
/api/screener/run_preset (1d)     96.9s   →  6.1s   (-94%)
/api/data/focus-readiness         30s 超时 →  0.48s
```

**仍未解决**：重算期间持锁阻塞交互请求的结构没变（只是从 42s 缩短到 4.3s）。
彻底方案是 SWR —— 缓存过期时先返回旧帧、后台异步重算。另可把窗口下限 81 抬到 91
把同一天的 81/90/91 三个组合合并为一个（会改变缓存复用语义，需单独评审 + 修单测）。

### 6.8 已知运维缺口

1. **`start-backend.ps1` 用 `>` 重定向，每次重启截断 `backend.err.log`** ——
   本轮排查中 15:35 盘后管道的日志因此永久丢失。建议改 `>>` 追加或按日期分文件。
2. 竞价被覆盖、quote_ticks 未落盘两个问题**都没有任何日志或告警**（静默失败）。
   建议补健康检查：附着后校验分区内 auction 非空率、ticks 分区文件数，异常打 WARNING。


---

## 七、2026-11-04（盘中实测 + 收盘后修复）

> 本日为「盘中观察 → 收盘后修复」的一天。所有结论都基于当天真实日志/数据，
> 排查过程中有 4 处误判已单列在 7.8，作为方法论记录保留。

### 7.1 盘中实测基线（修复前）

```
行情轮        23 ~ 60s   （取数 12~24s + 监控评估 11~40s）
监控分段      13.2s 中位 / 82.5s 最大
策略规则耗时  拉直线追强 5.8s · 双刃合 9.8s · 震荡超跌 5.7s（合计 ~21s）
历史重算      40 ~ 49s，全天 26 次 cache miss 串行
今日告警      1 条（09:41 双刃合-Focus 桂林三金 +6.0%）
```

### 7.2 已修：历史窗口重算重复扫描 22 遍（`8c1fdc28`）

见 6.7。核心：`_compute_enriched_batches` 在每批 256 只的循环里重复
`scan+filter+collect` 整个历史窗口 → 同一批 parquet 被扫 22 遍。
整帧物化一次后：**42s → 4.3s**，`/api/data/focus-readiness` 从 30s 超时恢复 0.48s。

### 7.3 已修：数据龄标注 + 监控评估异步化（`620fa9d6`）

**数据龄标注**：`_enriched_data_age_s()` 取 enriched 的 `quote_ts` 最大值到现在，
得到"推送用的价格距现在多久"。

```
监控数据龄 3.2s
监控数据龄 22.4s (≥15s, 本轮推送价格已陈旧): 股票引擎 18.1s ...
```

此前系统完全不知道自己在推旧数据 —— 这是"实时推送"唯一可验证的口径。

**监控评估异步化**：行情线程只 `Event.set()` 投递信号，评估跑在 `monitor-eval` 线程，
单槽 latest-wins（评估慢于取数时合并，只算最新状态）。

```
行情轮 12.9s (取数 12.9s / 监控 异步)     ← 周期从「取数+评估」变为「max(取数, 评估)」
```

worker 未启动时自动回落同步调用，既有测试零改动。

### 7.4 新增：候选池高频盯盘（`6a2c0918`，A 方案）

**动机**：全市场 5579 只做不到 3~6 秒一轮（见 7.6 的实测），而"拉直线"信号只在
几十秒内有效（样本：桂林三金 09:41 推送 → 09:42:23 封板，窗口 82 秒）。

**两层结构**

```
低频(60s): 全市场按定义域收敛候选池
  沪深主板 / 价格≥2 / 历史≥100根 / 近20日无涨停 / 20日均量÷60日均量≤1.0
高频(5s):  候选池 ≤80 只 → 一次 batch-quote(约0.6s)
  6 秒窗口涨速 ≥1.2% + 距涨停 ≤3% + 未封板 + 冷却120s → 立即推送
```

- `app/services/candidate_watch.py`：池维护线程 + 盯盘线程 + 触发推送（复用 `alert_store` 落盘与 `quote_service` 的 SSE/系统通知）
- `GET /api/candidate-watch/status`：池大小/周期/今日触发数/最近触发
- 只在连续竞价时段工作，与监控中心同口径
- 全部参数环境变量可调（`CANDIDATE_WATCH_*`）

### 7.5 待修：竞价数据（两个独立问题）

**① 盘后实时写覆盖当天竞价（P0，未修）**

详见 6.3：`_optimistic_upsert_partition` 的 `unique(keep="last")` 整行覆盖，
把 `ENRICHED_STORAGE_COLS` 里的 13 个 `auction_*` 列抹成 null。
触发面 = 盘后管道附着（默认 15:35）之后的**任意一次实时 enriched 写**，包括后端重启。

当天已用 `POST /api/kline/sync_auction_results` 恢复（5570 行 / 5542 只有竞价）。
修复方案：`_merge` 内按 symbol 对 `auction_*` 做 `coalesce(incoming, existing)`。

**② 竞价数据盘中不可用（未修）**

竞价结果在 09:25 就已产生，但 enriched 的 `auction_*` 列要等 15:35 盘后管道才附着。
后果：所有依赖竞价的数据在盘中都是降级状态 ——

- 「双刃合-Focus」的 `signal_auction` 刃：缺 `auction_tick_*` / 量能维度，
  只能靠 `auction_price_or_open` 用开盘价代理（价格维度正确，因为开盘价=竞价成交价）
- 竞价类选股/竞价确认同样降级

建议：把竞价附着提前到 09:26（数据 09:25 就齐了）。

### 7.6 待修：分钟策略的采样粒度（结构性）

**现象**：`拉直线追强` 自上线至今 **0 条告警**（26 条历史告警全部来自另两条策略）。

**实测排查（2026-11-04 全市场漏斗，仅沪深主板 + 历史≥100 根）**

```
全市场(主板)                    3110 只
 ① 地量横盘 + 近20日无涨停       1587 只
 ② 单分钟成交额/流通市值 ≥0.5%     12 只
 ③ 且 2根K涨幅 ≥2%（放量拉直线）   11 只
 ④ 再叠加 min_dh20_pct≥-7% / vr5≥1.0
      002329.SZ  -5.3% / 1.63   ✓ 全部通过
      002361.SZ  -6.1% / 2.08   ✓ 全部通过
      其余 9 只  距20日高 -9% ~ -22%  ✗ 被 dh20 拒绝
```

**结论**：今天有 2 只票通过了所有可验证的闸门（002329、002361），但策略输出 0 只。
根因不是参数、不是数据：**行情轮 23~60s，而策略的触发条件是"某一根分钟 K"**——
评估时刻没落在那根 K 上，条件就从"当前 bar"变成了"历史 bar"，永远错过。

同理解释了另两件事：

- 桂林三金 09:41 推送 → 09:42:23 封板，82 秒窗口，用户来不及买
- Focus 今日候选 4 只（沪深主板），实际推 1 只；漏掉的 603448（天博智能）经核查
  是**次新股 37 个交易日 < 60**，属正确拒绝，非漏票

**唯一解法**：候选池 3~6 秒高频（7.4，已实现）或 tdx-api 内部快照缓存。

### 7.7 研究结论：主板池 vs 全量池（22 个月回测）

口径：`open_t+1` 成交、`max_positions=10`、2025-01-01 ~ 2026-11-03、仅改 `symbols`。

| 策略 | 池 | 笔数 | 胜率 | 单笔均值 | 合计 |
|---|---|---|---|---|---|
| 双刃合-Focus | 全量 | 284 | 44.7% | +0.6% | **+1.68** |
| 双刃合-Focus | 主板 | 284 | 43.3% | +0.4% | +1.28 |
| 震荡超跌反转 | 主板 | 22 | **54.5%** | **+1.1%** | +0.25 |
| 震荡超跌反转 | 全量 | 57 | 45.6% | +0.2% | +0.14 |

**两条策略方向相反，不能一刀切**：

- **Focus 不要限主板**：笔数相同但全量池合计更高（+1.68 vs +1.28），
  说明非主板候选进入 top-10 排名后的替换是赚的
- **震荡超跌建议限主板**：胜率 +9pp、单笔均值 5 倍；全量多出的 35 笔
  （创业板/科创板）把整体拖垮
- **两条策略 22 个月都是正期望**，2026-09~11 的亏损是行情弱势期，
  不是策略失效。月度表显示明显的时段性（2025-03~08 连续亏损，2026-03~07 连续盈利）

**暂不调整**：震荡超跌仅 22 笔样本，改 `boards` 前应先跑 walkforward 验证。

### 7.8 排查中的误判记录（方法论）

| # | 误判 | 事实 | 教训 |
|---|---|---|---|
| 1 | 防火墙封锁代理 IP 可模拟断线 | Windows Defender 三个 profile 全关，规则无效 | 注入前先确认前提条件生效 |
| 2 | 黑洞路由能切断连接 | 已建立连接未被切断，池零日志 | 同上 |
| 3 | `quote_ticks` 一周未落盘 | 是 `dir /s /b` 经 ssh+expect 传参失效；Python glob 复核 11-03 有 1316 个文件 | **远程判断"文件不存在"必须用脚本 API，不要用 dir/findstr** |
| 4 | `_load_minute_history` 读不到分钟数据（0 行） | 测试传 `current=None`，函数前置条件直接返回空表 | 复现内部函数时必须按真实调用方式传参 |
| 5 | claude 侧 `curl` 测得 503 / Mac 直连 8080 | 本机 `http_proxy=127.0.0.1:7897` 拦截；Mac 到 Windows 8080 实际不通 | **跨机验证一律在被测主机上做 loopback 探测** |

### 7.9 待办（按优先级，未开始）

| # | 事项 | 目标 |
|---|---|---|
| 1 | 竞价附着提前到 09:26 | Focus 竞价刃盘中可用 |
| 2 | 竞价覆盖修复（auction_* coalesce） | 盘后重启不丢当天竞价 |
| 3 | SWR（历史缓存过期先返回旧帧 + 后台重算） | 彻底消除重算期间阻塞 |
| 4 | 策略规则节流（日线 30s / 分钟每轮） | 评估 21s → ~7s |
| 5 | 全市场取数限主板（3191/5572，-43%） | 取数 12~24s → 9s（8 连接）/ 6s（12 连接） |
| 6 | tdx-api 内部快照缓存 | 全市场"每轮 3~6 秒"唯一可行路径 |
| 7 | `start-backend.ps1` 日志改追加 | 重启不再丢日志 |
| 8 | 数据健康检查（竞价非空率 / ticks 文件数） | 静默失败可见 |

---

## 八、2026-11-29/30：历史竞价数据补齐 + 写/读两条覆盖缺陷

### 1. 现象

前端历史日期的竞价列大面积读不到：`2025-11 ~ 2026-08-12` 共 188 个交易日
`auction_*` 全为 null；另有 9-28/29/30、10-08/12/13/16、11-04、11-16、11-23
等全缺日；`2026-11-23` 分区甚至从 28 列缩到 15 列（13 个 auction 列整个消失）。

TDX 源侧正常：`/api/trade-ticks/auction-result` 对 2025-01 之后任意交易日都能返回
09:25 竞价价/量/额。`data/auction_backfill/checkpoint.json` 显示 2026-09-20 曾成功
回补 226 天（`written≈5356 / enriched_populated≈5356`），说明数据是**后来被抹掉的**。

### 2. 三个独立根因

| # | 根因 | 表现 | 位置 |
| --- | --- | --- | --- |
| A | merge-upsert 整行覆盖：`concat + unique(keep="last")`，实时帧算不出 `auction_*` → 变 null | 11-04（事实 5539 只，enriched 0） | `repository._optimistic_upsert_partition` |
| B | 覆写路径 `select(storage_cols)`：入参缺列 → 整列从 parquet schema 消失 | 11-23（28 列→15 列） | `repository.flush_live_enriched_asset` |
| C | 历史缓存扫描列硬编码 15 列（只 3 个 `auction_result_*`）→ 缓存丢 10 个过程特征 | 磁盘有值但 API 返回 `tick=null` | `repository._refresh_enriched` 的 `read_cols` |

### 3. 取数路径：改用 eltdx（0x056a + 0x0fc6）

旧脚本 `scripts/backfill_auction_results.py` 走 tdx-api `/api/trade-history/full`
逐票拉一整天分笔，单日 5500 只 ≈ **32 分钟**，且拿不到竞价过程。

新脚本 `scripts/backfill_auction_eltdx.py`：

- `0x056a` 取 09:15–09:25 过程快照（价格/虚拟匹配量/未匹配量/方向），
  `0x0fc6` 取 09:25 正式撮合；单票一次往返 ~60ms，单日 **96 秒**（20 倍）；
- 过程点写入 `quote_ticks`（`price_type=auction_reference`、
  `market_phase=preopen_auction`），撮合行写 `price_type=trade`/
  `market_phase=opening_auction`，直接复用既有
  `apply_auction_result_fields_to_enriched` 派生 13 列 —— 不新增特征算法；
- 幂等（只补缺结果价或缺过程特征的票）、断点续跑、`--deadline` 开盘前收工、
  `--reverse`/`--checkpoint` 分段并行。

### 4. 执行结果

范围 2025-09-01 ~ 2026-11-27（300 个交易日），两条流水线并行（各 24 并发）：

```
2025-09-01 rows=5391 price=5380 tick=5380
2025-12-29 rows=5434 price=5366 tick=5359   ← 单日补跑后
2026-04-13 rows=5479 price=5456 tick=5456
2026-06-08 rows=5507 price=5488 tick=5488   ← 单日补跑后
2026-10-16 rows=5567 price=5488 tick=5472
2026-11-16 rows=5572 price=5458 tick=5451
2026-11-23 rows=5570 price=5550 tick=5548   ← 曾只剩 15 列
2026-11-27 rows=5576 price=5409 tick=5394
```

最终复检：300 天中 0 天低于 90% 覆盖（`sum_price 162.2 万 / sum_tick 162.0 万`）。
单日新增过程点约 22 万行、压缩后 **3.8MB**，全程约占 1.1GB。

**坑**：批量 48 并发会被主站瞬时限流 —— 21 秒内 5500 票全失败并记成
`partial`。表现是"跑过了但数据还是空的"（06-08/07-22/08-21/10-08/11-10/
12-03/12-19/12-29 共 8 天）。降到 `--workers 8` 单日重跑即恢复。
后续若再回补，**并发不要超过 24**，且跑完必须看 `populated` 而不是 `status`。

### 5. 主站深度限制

`0x056a` 竞价过程只到 **2025-09** 左右（2025-07-01 起返回 0 点）；
`0x0fc6` 的 09:25 撮合可回溯到 2024-06 甚至更早。因此：

- 2025-09-01 之后：13 列全齐；
- 更早日期：只能补 3 个 `auction_result_*`，10 个过程特征为 null。

补充更早历史需要给脚本加 `--no-series` 快速模式（每票只 1 次 0x0fc6），
按 ~2800 个交易日估算约 46 小时、~3GB。

### 6. 代码改动（已上线）

| 提交 | 内容 |
| --- | --- |
| `3a7a9715` | `_optimistic_upsert_partition(preserve_cols=...)` 对 `auction_*` 按 symbol/date 做 `coalesce(incoming, existing)`；`_write_daily_partition`（enriched 表）与 `merge_live_enriched_asset` 传入保留列；`flush_live_enriched_asset` 覆写前从旧分区按 symbol 取回缺失列；新增 `test_enriched_preserve_auction.py`（6 用例） |
| `98334fbe` | `_refresh_enriched` 的 `read_cols` 改为 `ENRICHED_STORAGE_COLS ∩ schema`，抽出 `_enriched_history_read_cols` 并补回归用例 |

部署时 Windows 到 GitHub 的 fetch/pull 间歇失败（`RPC failed`/连接超时），
最终用 scp 直接覆盖 `backend/app/tickflow/repository.py` +
`backend/tests/test_enriched_preserve_auction.py` 完成同步。该机器
`git status` 因此显示这两个文件 dirty，与远端 `98334fbe` 内容一致，
网络恢复后可 `git -C E:\stock checkout -- backend/app/tickflow/repository.py`
再 pull 清掉。
