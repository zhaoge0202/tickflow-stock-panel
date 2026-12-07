// @vitest-environment jsdom
import { describe, expect, it } from 'vitest'
import { buildExplanation } from '../../../extensions/market-profile/frontend/extension.mjs'

const DAY = '2026-12-07'
const snapshot = (patch = {}) => ({
  symbol: '000001.SH', date: DAY, segment_minutes: 30, bar_minutes: 1,
  data_source: 'index_live_1m', step: 2, bars: 228, bars_expected: 240,
  close: 3597.48, poc: 3600, val: 3590, vah: 3618, va_ratio: 0.709,
  refresh: { status: 'live' },
  previous: { date: '2026-12-04', poc: 3626, val: 3610, vah: 3650 },
  live: { phase: 'afternoon', market_open: true, now: `${DAY} 14:48:11`,
    as_of: `${DAY} 14:48:00`, stale_seconds: 11, provisional: true },
  ...patch,
})
const allText = result => JSON.stringify(result)

describe('四度空间白话讲解的数据与金融语义', () => {
  it('按真实数值解释今日区内与昨日区外，不把重心下移说成未来下跌', () => {
    const result = buildExplanation(snapshot())
    expect(result.title).toBe('实时白话讲解')
    const text = allText(result)
    for (const fact of ['3597.48', '3590.00', '3618.00', '3600.00', '3610.00', '26.00', '下移', '今日主要活动区内']) expect(text).toContain(fact)
    expect(text).not.toMatch(/一定上涨|一定下跌|买入|卖出|胜率|看涨概率/)
    expect(result.watch.length).toBeGreaterThan(0)
  })

  it.each([[3620, '上方'], [3588, '下方'], [3590, '区内'], [3618, '区内']])('用实际价格比较区域位置：%s', (close, expected) => {
    expect(buildExplanation(snapshot({ close })).summary).toContain(expected)
  })

  it('收盘按完整分钟解释，不把自然经过的20分钟当作断流', () => {
    const result = buildExplanation(snapshot({ close: 3600.618, bars: 240,
      live: { phase: 'closed', market_open: false, now: `${DAY} 15:20:00`, as_of: `${DAY} 15:00:00`, stale_seconds: 1200, provisional: false } }))
    expect(result.title).toBe('收盘白话复盘')
    expect(result.warning).toBe('')
    expect(allText(result)).toContain('3600.62')
    expect(allText(result)).toContain('下一交易时段')
    expect(result.summary + JSON.stringify(result.details)).not.toContain('站稳')
  })

  it.each([
    { bars: 80, asOf: '10:50:00' },
    { bars: 240, asOf: '10:50:00' },
  ])('收盘时计数或截止时刻不符，暂停当前状态讲解：%o', ({ bars, asOf }) => {
    const result = buildExplanation(snapshot({ bars,
      live: { phase: 'closed', market_open: false, now: `${DAY} 15:20:00`, as_of: `${DAY} ${asOf}`, stale_seconds: 16200 } }))
    expect(result.warning).toContain('收盘数据不完整')
    expect(result.watch).toEqual([])
    expect(JSON.stringify(result.details)).not.toContain('收盘参考价')
  })

  it('盘中数据过旧时明确截止时间并暂停条件观察', () => {
    const result = buildExplanation(snapshot({ bars: 80,
      live: { ...snapshot().live, as_of: `${DAY} 10:50:00`, stale_seconds: 14280 } }))
    expect(result.warning).toContain('10:50:00')
    expect(result.warning).toContain('数据滞后')
    expect(result.watch).toEqual([])
    expect(result.summary).toContain('暂不判断当前状态')
  })

  it('午休不误报断流，同时明确是上午截止的数据', () => {
    const result = buildExplanation(snapshot({ bars: 120,
      live: { phase: 'lunch_break', market_open: false, now: `${DAY} 12:40:00`, as_of: `${DAY} 11:30:00`, stale_seconds: 4200 } }))
    expect(result.warning).toBe('')
    expect(result.title).toBe('午间白话小结')
    expect(allText(result)).toContain('11:30:00')
    expect(allText(result)).toContain('午休')
  })

  it('粗周期指数按30分钟口径判断时效', () => {
    const result = buildExplanation(snapshot({ data_source: 'index_30m', bar_minutes: 30, bars: 7, bars_expected: 8,
      live: { ...snapshot().live, as_of: `${DAY} 14:30:00`, stale_seconds: 1091 } }))
    expect(result.warning).toBe('')
    expect(allText(result)).toContain('30 分钟')
  })

  it('30分钟指数收盘必须有最后一段，一分钟开时刻标记允许14:59结束', () => {
    const live = { phase: 'closed', market_open: false, now: `${DAY} 15:20:00`, as_of: `${DAY} 14:30:00`, stale_seconds: 3000 }
    expect(buildExplanation(snapshot({ data_source: 'index_30m', bar_minutes: 30, bars: 8, bars_expected: 8, live })).warning).toContain('收盘数据不完整')
    expect(buildExplanation(snapshot({ bars: 240, live: { ...live, as_of: `${DAY} 14:59:00` } })).warning).toBe('')
  })

  it.each(['failed', 'unsupported'])('实时取数降级必须优先警示：%s', status => {
    const result = buildExplanation(snapshot({ refresh: { status } }))
    expect(result.warning).toContain('本地')
    expect(result.watch).toEqual([])
  })

  it('HTTP刷新失败后保留快照，但不能仍讲成当前行情', () => {
    const result = buildExplanation(snapshot(), null, true)
    expect(result.warning).toContain('刷新失败')
    expect(result.summary).toContain('暂不判断当前状态')
    expect(result.watch).toEqual([])
  })

  it('历史与回放都不输出对当前行情的条件判断', () => {
    for (const data of [snapshot({ date: '2026-12-04', live: { ...snapshot().live, as_of: '2026-12-04 15:00:00', phase: 'closed' }, bars: 240 }),
      snapshot({ live: { ...snapshot().live, phase: 'replay', replay_at: '10:00', as_of: `${DAY} 10:00:00` } })]) {
      const result = buildExplanation(data)
      expect(result.title).toMatch(/历史|回放/)
      expect(result.watch).toEqual([])
      expect(allText(result)).not.toContain('下一交易时段')
    }
  })

  it('没有昨日数据就不臆造昨天的方向', () => {
    const text = allText(buildExplanation(snapshot({ previous: null })))
    expect(text).toContain('缺少上一交易日')
    expect(text).not.toContain('26.00')
    expect(text).not.toContain('重心下移')
  })

  it.each([null, undefined, NaN, Infinity, -1])('缺少有效价格时不把空值当零：%s', close => {
    const result = buildExplanation(snapshot({ close }))
    expect(result.summary).toContain('缺少有效')
    expect(result.watch).toEqual([])
  })

  it('指数显示点，股票和ETF显示元，单位取自数据来源而非猜代码', () => {
    expect(allText(buildExplanation(snapshot()))).toContain('3600.00 点')
    for (const data_source of ['kline_minute', 'stock_live_1m', 'kline_etf_minute', 'etf_live_1m']) {
      const text = allText(buildExplanation(snapshot({ data_source })))
      expect(text).toContain('3600.00 元')
      expect(text).not.toContain('3600.00 点')
    }
  })

  it('只在相同口径快照之间描述价格变化，不从单帧声称站稳', () => {
    const before = snapshot()
    const after = snapshot({ close: 3600.618, live: { ...before.live, as_of: `${DAY} 14:49:00`, now: `${DAY} 14:49:11` } })
    const result = buildExplanation(after, before)
    expect(result.change).toContain('3.14 点')
    expect(result.change).toContain('回到密集价位上方')
    expect(result.change).toContain('不代表站稳')
  })

  it.each([
    { symbol: '399001.SZ' }, { date: '2026-12-04' }, { step: 1 },
    { segment_minutes: 15 }, { data_source: 'index_1m' }, { bar_minutes: 30 },
  ])('不跨标的日期段长档宽和来源比较：%o', patch => {
    const result = buildExplanation(snapshot({ close: 3600.618 }), snapshot(patch))
    expect(result.change).toContain('暂无可比')
    expect(result.change).not.toContain('3.14')
  })

  it('相同分钟相同数值不伪造新变化，同分钟价格更新仍可说明', () => {
    expect(buildExplanation(snapshot(), snapshot()).change).toContain('没有新增分钟')
    expect(buildExplanation(snapshot({ close: 3598 }), snapshot()).change).toContain('同一分钟更新')
  })

  it('时间倒退不当作最新价格变化，回放不与实时比较', () => {
    const before = snapshot({ live: { ...snapshot().live, as_of: `${DAY} 14:49:00` } })
    expect(buildExplanation(snapshot(), before).change).toContain('时间回退')
    expect(buildExplanation(snapshot({ live: { ...snapshot().live, phase: 'replay' } }), snapshot()).change).not.toContain('较上一份')
  })

  it('整段状态缺失或时间归属错误时不能伪装实时解读', () => {
    for (const live of [{}, { ...snapshot().live, as_of: '2026-12-04 15:00:00' }, { ...snapshot().live, stale_seconds: null }]) {
      expect(buildExplanation(snapshot({ live })).watch).toEqual([])
      expect(buildExplanation(snapshot({ live })).warning).not.toBe('')
    }
  })

  it('允许当前分钟结束标记轻微超前，但明显未来时间暂停解读', () => {
    expect(buildExplanation(snapshot({ live: { ...snapshot().live, stale_seconds: -49 } })).warning).toBe('')
    expect(buildExplanation(snapshot({ live: { ...snapshot().live, stale_seconds: -3600 } })).watch).toEqual([])
  })

  it('不根据D形或p形猜测涨跌，未知来源也不猜价格单位', () => {
    expect(buildExplanation(snapshot({ shape: 'p' })).summary).toBe(buildExplanation(snapshot({ shape: 'D' })).summary)
    const text = allText(buildExplanation(snapshot({ data_source: 'unknown' })))
    expect(text).not.toContain('3600.00 点')
    expect(text).not.toContain('3600.00 元')
  })

  it('上一可用日期不连续时明确给出日期，不称为昨天', () => {
    const result = buildExplanation(snapshot({ previous: { ...snapshot().previous, date: '2026-11-30' } }))
    expect(allText(result)).toContain('上一可用日 2026-11-30')
    expect(result.summary).not.toContain('昨天')
  })

  it('价格不变而POC和价值区变动时仍明确解释', () => {
    const result = buildExplanation(snapshot({ poc: 3602, vah: 3620 }), snapshot())
    expect(result.change).toContain('密集价位上移 2.00 点')
    expect(result.change).toContain('主要活动区上沿上移 2.00 点')
    expect(result.change).toContain('价格未变')
  })
})
