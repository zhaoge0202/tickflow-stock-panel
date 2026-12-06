# 四度空间 · TPO 市场轮廓（外部扩展包）

TSP 的外部扩展包（`tick-extension-package` v1）：一个 ZIP 同时带后端路由 + 前端页面，不写程序源码目录，`git pull` 不冲突。

- 包 id：`market.profile`
- 当前版本：`1.3.3`（盘中实时 + 状态灯 + 指数支持）
- 产物：`market-profile-1.3.3.zip`

## 做什么

把本地分钟 K 聚成 **Market Profile / TPO 四度空间**图：

| 概念 | 本实现口径 |
| --- | --- |
| 段（字母） | 默认 30 分钟一段：A 09:30-10:00、B 10:00-10:30、C 10:30-11:00、D 11:00-11:30、E 13:00-13:30、F 13:30-14:00、G 14:00-14:30、H 14:30-15:00；可选 15 / 5 分钟 |
| 价格档 | 以 0.01 元为基准自适应，目标约 40 档（低价/高价股自动放大到 0.02/0.05/0.1…） |
| TPO 计数 | 同一段内同一价格档只记 1 个字母（时间机会口径，非成交量） |
| POC | TPO 最多的价格档（控制点） |
| VA70 | 从 POC 向两侧按相邻档 TPO 比较逐档并入，直到覆盖 70% 总 TPO；上下沿即 VAH / VAL |
| IB | 初始平衡：前 60 分钟（A+B 段）的高低区间 |
| 形态 | b（控制点在上沿）/ D（居中均衡）/ p（在下沿）/ double（双峰 + 中间 LVN） |
| 价值区迁移 | 与上一交易日对比 POC 位移、开盘是否在昨日 VA 之外、VA 重叠比例 |

只读本地股票、ETF 和指数分钟数据，不抓网、不落盘、不进入 enriched 流水线。

## 盘中实时（v1.1.x）

数据不用另接：主程序 `MinuteRefreshService` 在连续竞价时段每 **6 秒**（偏好 `minute_refresh_interval`，范围 3–120s，默认 6）把当日分钟 K 合并写入 `data/kline_minute/date=今天/part.parquet`，本扩展直接读这个分区，于是轮廓随交易推进生长。

页面行为：

- **自动刷新**：每 20s 一轮，仅当 `live.phase` 为 `morning` / `afternoon` 时轮询；午休、收盘、非交易日自动停
- **延迟**：6s（落盘）～26s（轮询窗口），分钟粒度，不是 tick
- **进行中的段**：该段字母半透明 + 虚线下划线（`title` 说明「进行中」），POC / VA / 形态标「未定型」
- **POC 漂移**：与上一次刷新对比，chip 上显示 ▲/▼ 差值
- **新鲜度**：`数据时间` + `新鲜度 x 秒前`；交易时段内滞后 >120s 变红（提示数据源或刷新服务异常）
- **盘中回放**：`at=HH:MM` 只用到该时刻的分钟 K，复盘「10:30 时它长什么样」

响应里的 `live` 块：

```json
{"phase": "afternoon", "market_open": true,
 "now": "2026-12-01 13:42:10", "as_of": "2026-12-01 13:42:00", "stale_seconds": 10.0,
 "current_segment": 5, "current_segment_label": "F",
 "segment_elapsed_minutes": 12, "segment_minutes": 30,
 "closed_segments": 5, "provisional": true, "replay_at": null}
```

`phase` 取值：`pre_open` / `morning` / `lunch_break` / `afternoon` / `closed` / `weekend` / `replay`。
`provisional=true` 表示轮廓还没定型（盘中或回放），此时形态只作参考。

### 盘中该怎么用

- 早盘看 **IB**（A+B 段，10:30 定型）：IB 被单边突破、且价值区跟着迁移，比单看涨跌有意义
- 看 **POC 漂移方向**与 **VA 扩张/收缩**：POC 一路抬升 = 买方在抬价值；VA 收窄 = 分歧收敛
- 看 **当前价在 VA 内/外**：反复回到 VA 内 = 均衡；持续在 VA 外 = 单边
- 收盘后再看一次定型结果，与盘中最后一次对比，差额就是尾盘那段的信息量

## 状态灯（v1.2.0）

页面顶部五个灯，只描述「价格相对某个参照位在什么位置」，**不含买卖语义**：

| 灯 | 参照位 | 三态 |
| --- | --- | --- |
| 当日价值区 | 今日 VAL / VAH | 上沿之外 / 之内 / 下沿之外 |
| 昨日价值区 | 昨日 VAL / VAH | 站上上沿 / 之内 / 失守下沿 |
| IB | 今日前 60 分钟高低 | 上破 / 区间内 / 下破（10:30 前标「IB 未定型」） |
| POC 迁移 | 今日 POC vs 昨日 | 上移 / 持平 / 下移 |
| 形态 | 当日分布 | b / D / p / 双峰（盘中标「未定型」） |

颜色（绿/红/灰）只表示方向上、下、持平，页面固定显示一行说明：**「颜色只表示价格相对参照位的位置，不表示买卖方向」**。

接口在 `/profile` 里新增 `signals` 数组，每项 `{key, tone, label, detail}`，`tone ∈ {up, down, flat, muted}`；`detail` 用于 tooltip，写明具体数值。

**不做**：飞书/系统推送、买卖建议、点位预测（按用户要求，暂不加推送）。

## 指数四度空间（v1.3.x）

工具栏右侧有 `上证 / 深证 / 创业板` 三个快捷按钮（000001.SH / 399001.SZ / 399006.SZ）。

数据来源与优先级：

| 源 | 覆盖 | 路径 |
| --- | --- | --- |
| 指数 1 分钟 | 取决于本地采集覆盖 | `data/research/index_minute/date=*/<symbol>.parquet` |
| 指数 30 分钟 | 取决于本地数据覆盖 | `data/research/index_minute_30m/<symbol>.parquet` |

- 1 分钟存在就用 1 分钟；否则回落 30 分钟（响应 `data_source=index_30m`）
- 30 分钟数据本身就是「段」，按行号分段，避免用收盘时刻算段导致错位（`rows_as_segments`）
- 价格档宽自适应：上证约 1 元/档，创业板约 0.5 元/档
- 个股 `000001.SZ`（平安银行）与指数 `000001.SH`（上证）是不同标的，别混

## 安装 / 升级 / 卸载

安装（面板）：设置 → 导入与备份 → 拖入 ZIP → 预览确认 `market.profile` → 保存 → **重启后端**。
升级：提高 `version` 后重新打包同上；同版本不同内容会被拒。
卸载/停用：设置 → 导入与备份 → 已安装扩展 → 停用 / 回退 / 卸载，重启生效。

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/extensions/market.profile/meta` | 可用交易日列表、段长选项、就绪状态 |
| GET | `/api/extensions/market.profile/dates` | 只要交易日列表 |
| GET | `/api/extensions/market.profile/profile?symbol=&date=&segment=&step=&at=` | 单标的单日轮廓；`segment` 取 30/15/5，`step` 空则自适应，`at=HH:MM` 盘中回放；附带 `live` / `previous` / `notes` |

## 数据前提与边界

- 可用日期取决于本地分钟 K 分区；扩展不补齐历史数据，也不计算跨日 composite profile。
- 一天标准 **242 根**（09:30–11:30 + 13:00–15:00 两端点都含）；不足会写在 `notes` 里。
- 股票读取 `kline_minute`，ETF 读取 `kline_etf_minute`；指数使用上文的本地 research 数据。缺少数据时返回明确错误。
- 分钟数据来自当前数据源（tdxapi 支持 1/5/15/30/60 分钟）；换源需确认新源有分钟能力。
- 本扩展按单标的、单日即时计算；**不要**直接接入全市场 enriched 流水线。

## 想再往前一步

若要让价值区进策略/回测，应另做（不要塞进本包）：在 enriched 加 `tpo_poc` / `tpo_vah` / `tpo_val` / `tpo_va_pos` 四列，口径取**前一交易日**价值区，且必须在分钟数据可用区间内回测。
