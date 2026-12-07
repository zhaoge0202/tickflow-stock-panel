// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import extension from '../../../extensions/market-profile/frontend/extension.mjs'

const TODAY = '2026-12-07'

function profile(overrides = {}) {
  return {
    symbol: '000001.SZ', date: TODAY, segment_minutes: 30, segments: 8,
    step: 0.01, bars: 31, bars_expected: 242, total_tpo: 3,
    poc: 10.01, poc_tpo: 1, vah: 10.02, val: 10, va_ratio: 1,
    ib: { low: 10, high: 10.02 }, open: 10, close: 10.01,
    high: 10.02, low: 10, va_position: 'inside', shape: 'D',
    previous: null, data_source: 'kline_minute',
    profile: [{ price: 10.01, tpo: 1, vol: 100, segs: [0], in_va: true }],
    letters_legend: [{ seg: 0, label: 'A' }], notes: ['当前标的说明'],
    signals: [{ key: 'today_va', tone: 'flat', label: '当前标的状态灯' }],
    live: {
      phase: 'morning', market_open: true, now: `${TODAY} 10:00:00`,
      as_of: `${TODAY} 09:59:00`, stale_seconds: 60, current_segment: 1,
      current_segment_label: 'B', segment_elapsed_minutes: 0,
      segment_minutes: 30, closed_segments: 1, provisional: true,
    },
    ...overrides,
  }
}

function deferred() {
  let resolve, reject
  const promise = new Promise((yes, no) => { resolve = yes; reject = no })
  return { promise, resolve, reject }
}

async function settle() {
  for (let i = 0; i < 12; i += 1) await Promise.resolve()
}

describe('四度空间真实页面的请求与刷新生命周期', () => {
  let container, dispose, request

  beforeEach(() => {
    vi.useFakeTimers()
    vi.setSystemTime(new Date(`${TODAY}T10:00:00+08:00`))
    container = document.createElement('div')
    document.body.appendChild(container)
  })

  afterEach(() => {
    dispose?.()
    container.remove()
    vi.useRealTimers()
  })

  async function mount(responder = () => profile(), dates = [TODAY, '2026-12-04'], meta = {}) {
    request = vi.fn((_id, path) => path === '/meta'
      ? Promise.resolve({ dates, latest: dates[0], ...meta })
      : Promise.resolve().then(() => responder(path)))
    dispose = extension.routes[0].mount(container, { api: { extensionRequest: request } })
    await settle()
  }

  function button(text) {
    return [...container.querySelectorAll('button')].find(el => el.textContent === text)
  }

  function submitSymbol(value) {
    const input = container.querySelector('input[placeholder="000001.SZ"]')
    input.value = value
    input.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', bubbles: true }))
  }

  function profileRequests() {
    return request.mock.calls.filter(([, path]) => path.startsWith('/profile'))
  }

  function explanation() {
    return container.querySelector('[aria-label="白话讲解"]')
  }

  it('讲解复用同一响应与轮询，不增加请求或计时器，保留术语展开状态', async () => {
    let calls = 0
    await mount(() => profile({ close: ++calls === 1 ? 10.01 : 10.03,
      live: { ...profile().live, as_of: `${TODAY} 09:59:${calls === 1 ? '00' : '30'}` },
    }))
    expect(explanation().textContent).toContain('一句话看懂')
    expect(explanation().textContent).toContain('10.01 元')
    const glossary = explanation().querySelector('details')
    glossary.open = true
    await vi.advanceTimersByTimeAsync(1)
    expect(request).toHaveBeenCalledTimes(2)
    expect(vi.getTimerCount()).toBe(1)
    await vi.advanceTimersByTimeAsync(20000)
    expect(explanation().textContent).toContain('回升 0.02 元')
    expect(explanation().querySelector('details').open).toBe(true)
    expect(profileRequests()).toHaveLength(2)
    await vi.advanceTimersByTimeAsync(1)
    expect(vi.getTimerCount()).toBe(1)
  })

  it('刷新报错时讲解同步标明保留旧快照，恢复后移除警告', async () => {
    let calls = 0
    await mount(() => {
      if (++calls === 2) throw new Error('临时断网')
      return profile()
    })
    await vi.advanceTimersByTimeAsync(20000)
    expect(explanation().textContent).toContain('本次刷新失败')
    expect(explanation().textContent).toContain('暂不判断当前状态')
    expect(explanation().textContent).not.toContain('接下来观察（条件')
    await vi.advanceTimersByTimeAsync(20000)
    expect(explanation().textContent).not.toContain('本次刷新失败')
  })

  it('切标的失败清空旧讲解，空代码和晚到响应不能恢复它', async () => {
    const pending = deferred()
    await mount(path => path.includes('399001.SZ') ? pending.promise : profile())
    button('深证').click()
    expect(explanation().style.display).toBe('none')
    submitSymbol('')
    pending.resolve(profile({ symbol: '399001.SZ' }))
    await settle()
    expect(explanation().textContent).toBe('')
    expect(explanation().style.display).toBe('none')
  })

  it('换档宽或来源时讲解与POC漂移都不跨口径比较', async () => {
    let calls = 0
    await mount(() => profile(++calls === 1 ? {} : { step: 0.02, poc: 10.02, data_source: 'stock_live_1m' }))
    await vi.advanceTimersByTimeAsync(20000)
    expect(explanation().textContent).toContain('暂无可比')
    expect(container.textContent).not.toContain('▲0.01')
  })

  it('指数图例与白话讲解使用点，且不以代码猜测单位', async () => {
    await mount(() => profile({ data_source: 'index_live_1m', symbol: '000001.SH', step: 2 }))
    expect(explanation().textContent).toContain('10.01 点')
    expect(container.textContent).toContain('价格档宽 2 点')
    expect(container.textContent).not.toContain('价格档宽 2 元')
  })

  it.each([240, 241, 242])('完整分钟计数不显示大于一的分数：%s', async bars => {
    await mount(() => profile({ bars, bars_expected: 240 }))
    const count = [...container.querySelectorAll('span')].find(el => el.textContent === '分钟 K').parentElement
    expect(count.textContent).toContain(bars === 240 ? '240/240' : String(bars) + ' 根')
    expect(count.textContent).not.toContain('241/240')
    expect(count.textContent).not.toContain('242/240')
  })

  it('仅当前日自动刷新请求实时分钟，历史、回放和关闭自动刷新不请求', async () => {
    await mount(() => profile(), [TODAY, '2026-12-04'], {
      today: TODAY, live_minute_supported: true, market_phase: 'morning',
    })
    expect(profileRequests()[0][1]).toContain('live=true')
    await vi.advanceTimersByTimeAsync(20000)
    expect(profileRequests().at(-1)[1]).toContain('live=true')
    const replay = container.querySelector('input[placeholder="回放 HH:MM"]')
    replay.value = '09:45'
    replay.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter' }))
    await settle()
    expect(profileRequests().at(-1)[1]).not.toContain('live=')
    const day = container.querySelector('select')
    day.value = '2026-12-04'
    day.dispatchEvent(new Event('change'))
    await settle()
    expect(profileRequests().at(-1)[1]).not.toContain('live=')
    day.value = TODAY
    day.dispatchEvent(new Event('change'))
    await settle()
    container.querySelector('input[type="checkbox"]').click()
    button('计算').click()
    await settle()
    expect(profileRequests().at(-1)[1]).not.toContain('live=')
  })

  it('实时源失败使用本地数据时明确显示降级状态', async () => {
    await mount(() => profile({ refresh: {
      status: 'failed', message: '实时分钟更新失败，显示本地缓存',
    } }))
    expect(container.textContent).toContain('实时分钟更新失败，显示本地缓存')
    expect(container.querySelector('table')).not.toBeNull()
  })

  it('宿主支持实时分钟时，本地日期为空也能打开今日轮廓', async () => {
    await mount(() => profile(), [], { today: TODAY, live_minute_supported: true, market_phase: 'morning' })
    expect(profileRequests()).toHaveLength(1)
    expect(profileRequests()[0][1]).toContain('live=true')
    expect(container.querySelector('table')).not.toBeNull()
  })

  it('旧宿主明确显示仅刷新本地数据', async () => {
    await mount(() => profile(), [TODAY], { today: TODAY, live_minute_supported: false })
    expect(container.textContent).toContain('仅刷新本地分钟数据')
    expect(profileRequests()[0][1]).not.toContain('live=')
  })

  it.each([
    ['kline_minute', '个股 · 1 分钟'],
    ['kline_etf_minute', 'ETF · 1 分钟'],
    ['index_1m', '指数 · 1 分钟'],
    ['index_30m', '指数 · 30 分钟'],
    ['stock_live_1m', '个股 · 实时 1 分钟'],
    ['etf_live_1m', 'ETF · 实时 1 分钟'],
    ['index_live_1m', '指数 · 实时 1 分钟'],
  ])('按实际数据来源显示标签：%s', async (source, label) => {
    await mount(() => profile({ data_source: source }))
    expect(container.textContent).toContain(label)
    expect(container.textContent).not.toContain(source)
  })

  it.each(['success', 'failure'])('忽略晚到的旧请求：%s', async outcome => {
    const old = deferred(), fresh = deferred()
    await mount(path => {
      const symbol = new URLSearchParams(path.split('?')[1]).get('symbol')
      if (symbol === '000001.SH') return old.promise
      if (symbol === '399001.SZ') return fresh.promise
      return profile()
    })
    button('上证').click()
    button('深证').click()
    await settle()
    fresh.resolve(profile({ symbol: '399001.SZ', poc: 12000 }))
    await settle()
    if (outcome === 'success') old.resolve(profile({ symbol: '000001.SH', poc: 3500 }))
    else old.reject(new Error('旧标的请求失败'))
    await settle()
    expect(container.textContent).toContain(`已计算 399001.SZ ${TODAY}`)
    expect(container.textContent).toContain('12000.00')
    expect(container.textContent).not.toContain('旧标的请求失败')
    expect(container.querySelector('table')).not.toBeNull()
    expect(vi.getTimerCount()).toBe(1)
  })

  it('切换上下文失败后清掉旧指标，切换自动刷新也不能复活旧数据', async () => {
    await mount(path => {
      if (path.includes('999999.SZ')) throw new Error('没有本地分钟数据')
      return profile()
    })
    expect(container.textContent).toContain('POC 控制点')
    submitSymbol('999999.SZ')
    await settle()
    expect(container.textContent).toContain('没有本地分钟数据')
    for (const stale of ['POC 控制点', '当前标的状态灯', '字母＝时段', '数据时间']) {
      expect(container.textContent).not.toContain(stale)
    }
    expect(container.querySelector('table')).toBeNull()
    const auto = container.querySelector('input[type="checkbox"]')
    auto.click()
    auto.click()
    expect(container.textContent).not.toContain('数据时间')
    expect(vi.getTimerCount()).toBe(0)
  })

  it('同一上下文刷新失败保留上次有效图表并继续重试', async () => {
    let calls = 0
    await mount(() => {
      if (++calls === 2) throw new Error('临时断网')
      return profile()
    })
    await vi.advanceTimersByTimeAsync(20000)
    expect(container.querySelector('table')).not.toBeNull()
    expect(container.textContent).toContain('POC 控制点')
    expect(container.textContent).toContain('临时断网')
    expect(container.textContent).toContain('上次')
    expect(vi.getTimerCount()).toBe(1)
  })

  it.each([
    ['pre_open', '09:00:00', 'morning', 30],
    ['lunch_break', '11:30:00', 'afternoon', 90],
  ])('%s 后自动在下个开盘时间恢复', async (phase, time, nextPhase, waitMinutes) => {
    vi.setSystemTime(new Date(`${TODAY}T${time}+08:00`))
    let calls = 0
    await mount(() => profile({
      live: { ...profile().live,
        phase: ++calls === 1 ? phase : nextPhase,
        now: `${TODAY} ${time}`, market_open: calls > 1 },
    }))
    expect(profileRequests()).toHaveLength(1)
    await vi.advanceTimersByTimeAsync(waitMinutes * 60000 - 1)
    expect(profileRequests()).toHaveLength(1)
    await vi.advanceTimersByTimeAsync(2)
    expect(profileRequests()).toHaveLength(2)
    expect(vi.getTimerCount()).toBe(1)
  })

  it.each(['historical', 'replay'])('%s 不进行实时轮询', async mode => {
    await mount(() => profile(mode === 'historical'
      ? { date: '2026-12-04' }
      : { live: { ...profile().live, phase: 'replay', replay_at: '10:00' } }),
    mode === 'historical' ? ['2026-12-04'] : [TODAY])
    await vi.advanceTimersByTimeAsync(120000)
    expect(profileRequests()).toHaveLength(1)
    expect(vi.getTimerCount()).toBe(0)
  })

  it('卸载后晚到的响应不渲染、不再创建轮询', async () => {
    const pending = deferred()
    await mount(() => pending.promise)
    dispose()
    pending.resolve(profile())
    await settle()
    await vi.advanceTimersByTimeAsync(120000)
    expect(container.textContent).toBe('')
    expect(profileRequests()).toHaveLength(1)
    expect(vi.getTimerCount()).toBe(0)
  })

  it('切换段长后不把计算口径差异显示为 POC 实时漂移', async () => {
    await mount(path => profile({
      poc: path.includes('segment=15') ? 11.01 : 10.01,
    }))
    const segment = container.querySelectorAll('select')[1]
    segment.value = '15'
    segment.dispatchEvent(new Event('change'))
    await settle()
    expect(container.textContent).toContain('11.01')
    expect(container.textContent).not.toContain('▲1.00')
  })

  it('裸代码由后端解析，北交所新代码不会被前端改成上交所', async () => {
    await mount(path => {
      const symbol = new URLSearchParams(path.split('?')[1]).get('symbol')
      if (symbol === '920002') return profile({ symbol: '920002.BJ' })
      if (symbol === '920002.SH') throw new Error('交易所错误')
      return profile()
    })
    submitSymbol('920002')
    await settle()
    expect(container.textContent).toContain(`已计算 920002.BJ ${TODAY}`)
  })

  it('清空代码后未完成的旧请求也不能恢复旧结果', async () => {
    const pending = deferred()
    await mount(() => pending.promise)
    submitSymbol('')
    pending.resolve(profile())
    await settle()
    expect(container.textContent).toContain('请填写标的代码')
    expect(container.querySelector('table')).toBeNull()
    expect(button('计算').disabled).toBe(false)
    expect(vi.getTimerCount()).toBe(0)
  })

  it('未触及的价格档显示零计数且不画成非零柱', async () => {
    await mount(() => profile({ profile: [
      { price: 10.01, tpo: 1, segs: [0], in_va: true },
      { price: 10, tpo: 0, segs: [], in_va: false },
    ] }))
    const row = [...container.querySelectorAll('tr')].find(el => el.cells[0].textContent === '10.00')
    expect(row.cells[3].textContent).toBe('0')
    expect(row.cells[2].querySelector('div > div').style.width).toBe('0%')
  })

  it('原生 DOM 长度有有效单位，TPO 柱不因零高度而消失', async () => {
    await mount()
    expect(getComputedStyle(container.querySelector('h1')).fontSize).toBe('18px')
    expect(getComputedStyle(container.querySelector('input')).height).toBe('30px')
    const rail = container.querySelector('tr').cells[2].firstElementChild
    expect(getComputedStyle(rail).height).toBe('9px')
    expect(container.firstElementChild.style.lineHeight).toBe('1.5')
    expect(container.querySelector('h1').style.fontWeight).toBe('600')
  })
})
