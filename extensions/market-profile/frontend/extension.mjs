/**
 * 四度空间 · TPO 市场轮廓 —— 运行时页面插件（Page Pack SDK v1）
 *
 * v1.1.0：盘中实时。轮询当日分钟 K（主程序 MinuteRefreshService 每 6s 落盘一次），
 * 轮廓随交易推进生长；当前段字母半透明表示「进行中」；支持 HH:MM 盘中回放。
 *
 * 产物即本文件：不依赖 React / ECharts，纯 DOM 渲染，零构建。
 */

const EXT_ID = 'market.profile'
const DEFAULT_SYMBOL = '000001.SZ'
const LIVE_POLL_MS = 20000
const UNITLESS_STYLE_KEYS = new Set(['fontWeight', 'lineHeight', 'opacity', 'flexGrow', 'flexShrink', 'order', 'zIndex'])

const CSS = {
  wrap: { padding: '18px 20px 32px', fontSize: 13, lineHeight: 1.5 },
  bar: { display: 'flex', flexWrap: 'wrap', gap: 10, alignItems: 'center', marginBottom: 10 },
  field: { display: 'flex', gap: 6, alignItems: 'center' },
  input: {
    height: 30, padding: '0 8px', fontSize: 13, borderRadius: 8,
    border: '1px solid rgba(127,127,127,0.35)', background: 'transparent', color: 'inherit',
  },
  select: {
    height: 30, padding: '0 6px', fontSize: 13, borderRadius: 8,
    border: '1px solid rgba(127,127,127,0.35)', background: 'transparent', color: 'inherit',
  },
  button: {
    height: 30, padding: '0 14px', fontSize: 13, borderRadius: 8, border: 'none',
    background: 'var(--accent, #3b82f6)', color: '#fff', cursor: 'pointer',
  },
  ghostBtn: {
    height: 30, padding: '0 10px', fontSize: 12, borderRadius: 8,
    border: '1px solid rgba(127,127,127,0.35)', background: 'transparent',
    color: 'inherit', cursor: 'pointer',
  },
  liveRow: { display: 'flex', flexWrap: 'wrap', gap: 14, alignItems: 'center', marginBottom: 10, fontSize: 12 },
  signals: { display: 'flex', flexWrap: 'wrap', gap: 8, alignItems: 'center', marginBottom: 12 },
  pill: {
    display: 'inline-flex', alignItems: 'center', gap: 6, padding: '4px 11px',
    borderRadius: 999, border: '1px solid rgba(127,127,127,0.3)',
    fontSize: 12, lineHeight: 1.4, cursor: 'help',
  },
  pillDot: { width: 7, height: 7, borderRadius: '50%', flex: '0 0 auto' },
  dot: { width: 7, height: 7, borderRadius: '50%', display: 'inline-block', marginRight: 6 },
  chips: { display: 'flex', flexWrap: 'wrap', gap: 8, marginBottom: 14 },
  chip: {
    padding: '6px 10px', borderRadius: 10, background: 'rgba(127,127,127,0.09)',
    border: '1px solid rgba(127,127,127,0.16)', minWidth: 96,
  },
  chipLabel: { fontSize: 11, opacity: 0.62, display: 'block' },
  chipValue: { fontSize: 14, fontWeight: 600, fontVariantNumeric: 'tabular-nums' },
  banner: {
    padding: '8px 12px', marginBottom: 12, borderRadius: 10, fontSize: 12,
    background: 'rgba(245,158,11,0.13)', border: '1px solid rgba(245,158,11,0.35)',
  },
  explanation: {
    padding: '14px 16px', marginBottom: 14, borderRadius: 12,
    border: '1px solid rgba(127,127,127,0.25)', background: 'rgba(127,127,127,0.05)',
    overflowWrap: 'anywhere',
  },
  panel: {
    border: '1px solid rgba(127,127,127,0.22)', borderRadius: 12,
    overflowX: 'auto', overflowY: 'hidden',
    background: 'rgba(127,127,127,0.03)',
  },
  table: { width: '100%', borderCollapse: 'collapse', fontVariantNumeric: 'tabular-nums' },
  price: { width: 92, textAlign: 'right', padding: '1px 8px', opacity: 0.85, whiteSpace: 'nowrap' },
  letters: {
    width: 200, padding: '1px 10px', fontFamily: 'ui-monospace, SFMono-Regular, Menlo, monospace',
    letterSpacing: '0.08em', color: 'var(--accent, #3b82f6)', whiteSpace: 'nowrap',
  },
  barCell: { padding: '1px 8px', width: '100%', minWidth: 120 },
  count: { width: 54, textAlign: 'right', padding: '1px 10px', opacity: 0.7 },
  notes: { marginTop: 14, padding: 0, listStyle: 'none', display: 'grid', gap: 6 },
  note: { padding: '8px 12px', borderRadius: 10, background: 'rgba(127,127,127,0.08)' },
  legend: { marginTop: 10, fontSize: 12, opacity: 0.62, lineHeight: 1.9 },
  status: { fontSize: 12, opacity: 0.7, marginLeft: 6 },
}

const TONE_COLOR = {
  up: '#22c55e',
  down: '#ef4444',
  flat: 'rgba(127,127,127,0.65)',
  muted: 'rgba(127,127,127,0.35)',
}

const PHASE_TEXT = {
  morning: '连续竞价（上午）',
  afternoon: '连续竞价（下午）',
  lunch_break: '午间休市',
  pre_open: '未开盘',
  closed: '已收盘',
  weekend: '非交易日',
  replay: '盘中回放',
}

function el(tag, style, text) {
  const node = document.createElement(tag)
  if (style) {
    // 原生 DOM 不会像 React 一样给数值长度补 px；缺单位会使柱高、字号等失效。
    for (const [key, value] of Object.entries(style)) {
      node.style[key] = typeof value === 'number' && !UNITLESS_STYLE_KEYS.has(key)
        ? `${value}px` : value
    }
  }
  if (text !== undefined) node.textContent = String(text)
  return node
}

function num(v, digits) {
  const n = Number(v)
  if (!Number.isFinite(n)) return '—'
  return n.toFixed(digits === undefined ? 2 : digits)
}

function fmtPct(v) {
  const n = Number(v)
  if (!Number.isFinite(n)) return '—'
  return `${(n * 100).toFixed(1)}%`
}

function fmtAgo(seconds) {
  const s = Math.abs(Number(seconds) || 0)
  if (s < 60) return `${Math.round(s)} 秒前`
  if (s < 3600) return `${Math.round(s / 60)} 分钟前`
  return `${(s / 3600).toFixed(1)} 小时前`
}

function chip(label, value, color) {
  const box = el('div', CSS.chip)
  box.appendChild(el('span', CSS.chipLabel, label))
  const val = el('span', CSS.chipValue, value)
  if (color) val.style.color = color
  box.appendChild(val)
  return box
}

async function fetchJson(ctx, path) {
  // 新宿主: 经能力桥调用（同源、自带登录态、统一错误处理）
  const api = ctx && ctx.api
  if (api && typeof api.extensionRequest === 'function') {
    return api.extensionRequest(EXT_ID, path)
  }
  // 旧宿主(无 extensionRequest): 同源 fetch 兜底, 浏览器自动携带会话 Cookie
  const res = await fetch(`/api/extensions/${EXT_ID}${path}`, {
    credentials: 'same-origin',
    headers: { Accept: 'application/json' },
  })
  const text = await res.text()
  let body = null
  try {
    body = text ? JSON.parse(text) : null
  } catch (e) {
    body = { detail: text }
  }
  if (!res.ok) {
    const err = new Error((body && (body.detail || body.message)) || `HTTP ${res.status}`)
    err.status = res.status
    err.detail = body && body.detail
    throw err
  }
  return body
}

function normalizeSymbol(raw) {
  // 裸代码交由后端共享规则解析，避免两端把同一代码分到不同交易所。
  return String(raw || '').trim().toUpperCase()
}

function profileUnit(data) {
  const source = data.data_source || ''
  if (['index_1m', 'index_30m', 'index_live_1m'].includes(source)) return '点'
  return ['kline_minute', 'kline_etf_minute', 'stock_live_1m', 'etf_live_1m'].includes(source) ? '元' : ''
}

function sameProfileBasis(a, b) {
  return Boolean(a && b && ['symbol', 'date', 'segment_minutes', 'step', 'bar_minutes', 'data_source']
    .every(key => a[key] === b[key]))
}

const validPrice = value => typeof value === 'number' && Number.isFinite(value) && value > 0
const validProfilePrices = data => Boolean(data && ['close', 'poc', 'val', 'vah'].every(key => validPrice(data[key]))
  && data.val <= data.poc && data.poc <= data.vah)

// 只翻译当前快照和可比的上一份快照，不把分布形态变成未经验证的涨跌预测。
export function buildExplanation(data, previous = null, refreshFailed = false) {
  const live = data.live || {}
  const replay = live.phase === 'replay'
  const historical = Boolean(data.date && live.now && data.date < live.now.slice(0, 10))
  const ended = !replay && (historical || ['closed', 'weekend'].includes(live.phase))
  const open = ['morning', 'afternoon'].includes(live.phase)
  const title = replay ? '回放白话讲解' : historical ? '历史白话复盘'
    : ended ? '收盘白话复盘' : live.phase === 'lunch_break' ? '午间白话小结' : '实时白话讲解'
  const result = { title, summary: '', details: [], change: '暂无可比的上一份快照，从本页开始记录变化。', watch: [], warning: '',
    caution: '这是按 TPO 快照生成的规则讲解，不是 AI 预测。单次越线不代表站稳，也不能据此确定下一步涨跌。' }
  if (!validProfilePrices(data)) {
    return { ...result, summary: '缺少有效价格或主要活动区边界，暂不解读。', warning: '关键数值缺失或无效。' }
  }
  const unit = profileUnit(data)
  const digits = unit === '点' ? 2 : data.close < 10 ? 3 : 2
  const price = value => `${num(value, digits)}${unit ? ` ${unit}` : ''}`
  const range = `${price(data.val)}～${price(data.vah)}`
  const position = data.close > data.vah ? '今日主要活动区上方'
    : data.close < data.val ? '今日主要活动区下方' : '今日主要活动区内'
  const prior = data.previous
  const hasPrior = Boolean(prior && prior.date < data.date && validPrice(prior.poc)
    && validPrice(prior.val) && validPrice(prior.vah) && prior.val <= prior.poc && prior.poc <= prior.vah)
  const migration = hasPrior ? data.poc - prior.poc : null
  result.summary = `${hasPrior ? `密集价位较 ${prior.date} ${migration > 0 ? '上移' : migration < 0 ? '下移' : '持平'}，` : ''}价格位于${position}。`
  result.details.push({ label: '现在在哪', text: `${replay ? '回放价格' : '快照价格'} ${price(data.close)}；今天主要活动区为 ${range}（VAL～VAH）。` })
  result.details.push({ label: '密集价位', text: `${price(data.poc)}（POC），是被最多时段覆盖的价格档之一；价格${data.close > data.poc ? '在它上方' : data.close < data.poc ? '在它下方' : '与它相同'}${data.close === data.poc ? '' : `，相差 ${price(Math.abs(data.close - data.poc))}`}。` })
  result.details.push({ label: '与前日对照', text: hasPrior
    ? `对比上一可用日 ${prior.date}：当时主要活动区为 ${price(prior.val)}～${price(prior.vah)}；当前价格${data.close < prior.val ? '低于当时下沿' : data.close > prior.vah ? '高于当时上沿' : '在当时区间内'}。密集价位${migration > 0 ? '上移' : migration < 0 ? '下移' : '持平'}${migration ? ` ${price(Math.abs(migration))}` : ''}，这不是当日涨跌幅。`
    : '缺少上一交易日的可用轮廓，暂不比较前日重心；不据此补出方向。' })

  const asOf = typeof live.as_of === 'string' ? live.as_of : ''
  const hasTime = /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(asOf) && asOf.slice(0, 10) === data.date
  const barMinutes = validPrice(data.bar_minutes) ? data.bar_minutes : data.data_source === 'index_30m' ? 30 : 1
  const endMinute = Number(asOf.slice(11, 13)) * 60 + Number(asOf.slice(14, 16))
  const hasCount = validPrice(data.bars) && validPrice(data.bars_expected)
  // 本地30分钟指数按周期结束时刻标记，缺最后一段不能因根数碰巧达标而当成收盘。
  const lastMinute = data.data_source === 'index_30m' ? 900 : 899
  const morningLastMinute = data.data_source === 'index_30m' ? 690 : 689
  if (refreshFailed) result.warning = `本次刷新失败，保留上次数据（${asOf || '时间未知'}），不能当作当前行情。`
  else if (['failed', 'unsupported'].includes(data.refresh?.status)) result.warning = `实时分钟不可用，当前显示本地数据（${asOf || '时间未知'}）。`
  else if (!hasTime || !live.now || !['morning', 'afternoon', 'lunch_break', 'closed', 'weekend', 'pre_open', 'replay'].includes(live.phase)) result.warning = '数据时段或日期归属不明确。'
  else if (live.phase === 'pre_open') result.warning = '尚未开盘，已有数据不能作为连续竞价中的当前状态。'
  else if (!replay && !historical && (!Number.isFinite(live.stale_seconds) || live.stale_seconds < -Math.max(90, barMinutes * 60 + 30))) result.warning = '数据时间无法核实或明显超前，请先检查数据源时间。'
  else if (open && !historical && live.stale_seconds > Math.max(120, barMinutes * 60 + 60)) result.warning = `数据滞后，当前仅截至 ${asOf}；时段进度按时钟推进，不代表已收到最新分钟。`
  else if (ended && (!hasCount || data.bars < data.bars_expected || endMinute < lastMinute)) result.warning = `收盘数据不完整：目前收到 ${data.bars ?? '未知'}/${data.bars_expected ?? '未知'} 根，截至 ${asOf}，不能当作全天结果。`
  else if (live.phase === 'lunch_break' && (!hasCount || data.bars < Math.ceil(120 / barMinutes) || endMinute < morningLastMinute)) result.warning = `午休中，但上午数据尚未收齐，目前仅截至 ${asOf}。`

  if (result.warning) {
    result.summary = '当前仅可查看已有快照，暂不判断当前状态。'
    result.change = '数据状态未满足比较条件，暂停本轮变化解读。'
    return result
  }
  result.details.push({ label: '数据说明', text: `${replay ? `回放到 ${live.replay_at || '所选时刻'}；实际` : ''}数据截至 ${asOf}，收到 ${data.bars} 根 ${barMinutes} 分钟 K。${ended ? '已收盘，收盘后的自然时间差不表示断流；根数达标不等于逐分钟完整性审计。' : live.phase === 'lunch_break' ? '午休期间不产生连续竞价分钟，13:00 后继续观察。' : '分钟 K 可能以该分钟的结束时刻标记，轮廓尚未定型。'}` })
  if (replay || historical) {
    result.change = '这是所选时刻的复盘，不与当前行情比较，也不推断之后已经发生的走势。'
    return result
  }
  const comparable = sameProfileBasis(data, previous) && validProfilePrices(previous)
    && previous.live?.phase !== 'replay' && !['failed', 'unsupported'].includes(previous.refresh?.status)
    && typeof previous.live?.as_of === 'string' && previous.live.as_of.slice(0, 10) === data.date
  if (comparable) {
    if (asOf < previous.live.as_of) {
      result.change = '数据时间回退，本轮不与上一份快照比较。'
    } else {
      const unchanged = ['close', 'poc', 'val', 'vah'].every(key => data[key] === previous[key])
      const sameTime = asOf === previous.live.as_of
      if (sameTime && unchanged) result.change = `数据时间仍为 ${asOf.slice(11)}，没有新增分钟，关键位置也未变。`
      else {
        const delta = data.close - previous.close
        const changes = [`${sameTime ? '同一分钟更新' : '较上一份有效快照'}（${previous.live.as_of.slice(11)} → ${asOf.slice(11)}）：价格${delta > 0 ? '回升' : delta < 0 ? '回落' : '未变'}${delta ? ` ${price(Math.abs(delta))}` : ''}`]
        for (const [key, label] of [['poc', '密集价位'], ['vah', '主要活动区上沿'], ['val', '主要活动区下沿']]) {
          const move = data[key] - previous[key]
          if (move) changes.push(`${label}${move > 0 ? '上移' : '下移'} ${price(Math.abs(move))}`)
        }
        if (previous.close < previous.poc && data.close > data.poc) changes.push('本次回到密集价位上方，但单次越线不代表站稳')
        if (previous.close > previous.poc && data.close < data.poc) changes.push('本次回到密集价位下方，但单次越线不等于后续持续走弱')
        result.change = `${changes.join('；')}。`
      }
    }
  }
  result.watch = [
    `${ended ? '下一交易时段' : '后续'}若持续在 ${price(data.vah)} 上方活动，再观察向上扩展；单次越线不足以确认。`,
    `若持续在 ${price(data.val)} 下方活动，再观察向下扩展；还要看能否回到区内。`,
    `若仍在 ${range} 之间反复，就仍是区内活动，暂不能据此选定涨跌方向。`,
  ]
  return result
}

function renderPage(container, ctx) {
  container.innerHTML = ''
  const wrap = el('div', CSS.wrap)
  container.appendChild(wrap)

  const title = el('div', { display: 'flex', alignItems: 'baseline', gap: 10, marginBottom: 10 })
  title.appendChild(el('h1', { fontSize: 18, fontWeight: 600, margin: 0 }, '四度空间 · TPO 市场轮廓'))
  title.appendChild(el('span', { fontSize: 12, opacity: 0.6 }, '时段×价格的机会分布 · 盘中实时生长'))
  wrap.appendChild(title)

  // ── 工具栏 ──
  const toolbar = el('div', CSS.bar)
  const symbolInput = el('input', CSS.input)
  symbolInput.value = DEFAULT_SYMBOL
  symbolInput.placeholder = '000001.SZ'
  symbolInput.style.width = 126
  const dateSelect = el('select', CSS.select)
  const segSelect = el('select', CSS.select)
  ;[30, 15, 5].forEach((m) => {
    const opt = el('option', null, `${m} 分钟/段`)
    opt.value = String(m)
    segSelect.appendChild(opt)
  })
  const replayInput = el('input', CSS.input)
  replayInput.placeholder = '回放 HH:MM'
  replayInput.style.width = 96

  const autoLabel = el('label', { display: 'flex', alignItems: 'center', gap: 5, fontSize: 12, opacity: 0.8 })
  const autoBox = el('input')
  autoBox.type = 'checkbox'
  autoBox.checked = true
  autoLabel.appendChild(autoBox)
  autoLabel.appendChild(el('span', null, '自动刷新'))

  const calcBtn = el('button', CSS.button, '计算')
  const liveBtn = el('button', CSS.ghostBtn, '回到最新')
  const status = el('span', CSS.status, '')

  const fieldSymbol = el('div', CSS.field)
  fieldSymbol.appendChild(el('span', { opacity: 0.7 }, '标的'))
  fieldSymbol.appendChild(symbolInput)
  const quickBox = el('div', { display: 'flex', gap: 4 })
  for (const [sym, label] of [['000001.SH', '上证'], ['399001.SZ', '深证'], ['399006.SZ', '创业板']]) {
    const btn = el('button', CSS.ghostBtn, label)
    btn.style.height = '26px'
    btn.style.fontSize = '11px'
    btn.style.padding = '0 8px'
    btn.title = `切到 ${label} ${sym}`
    btn.addEventListener('click', () => {
      symbolInput.value = sym
      replayInput.value = ''
      load()
    })
    quickBox.appendChild(btn)
  }
  fieldSymbol.appendChild(quickBox)
  const fieldDate = el('div', CSS.field)
  fieldDate.appendChild(el('span', { opacity: 0.7 }, '交易日'))
  fieldDate.appendChild(dateSelect)
  const fieldSeg = el('div', CSS.field)
  fieldSeg.appendChild(el('span', { opacity: 0.7 }, '段长'))
  fieldSeg.appendChild(segSelect)
  const fieldReplay = el('div', CSS.field)
  fieldReplay.appendChild(replayInput)

  toolbar.append(fieldSymbol, fieldDate, fieldSeg, fieldReplay, autoLabel, calcBtn, liveBtn, status)
  wrap.appendChild(toolbar)

  const liveRow = el('div', CSS.liveRow)
  wrap.appendChild(liveRow)
  const signalsRow = el('div', CSS.signals)
  wrap.appendChild(signalsRow)
  const banner = el('div', CSS.banner)
  banner.style.display = 'none'
  wrap.appendChild(banner)
  const explanation = el('section', CSS.explanation)
  explanation.setAttribute('role', 'region')
  explanation.setAttribute('aria-label', '白话讲解')
  explanation.style.display = 'none'
  wrap.appendChild(explanation)
  const chips = el('div', CSS.chips)
  wrap.appendChild(chips)
  const panel = el('div', CSS.panel)
  panel.tabIndex = 0
  panel.setAttribute('role', 'region')
  panel.setAttribute('aria-label', 'TPO 轮廓，可横向滚动查看完整时段和计数')
  wrap.appendChild(panel)
  const notesBox = el('ul', CSS.notes)
  wrap.appendChild(notesBox)
  const legendBox = el('div', CSS.legend)
  wrap.appendChild(legendBox)

  let disposed = false
  let timer = null
  let lastPoc = null
  let lastKey = null
  let lastData = null
  let lastContext = null
  let requestSeq = 0
  let liveMinuteSupported = false
  let serverToday = null

  function setStatus(text, tone) {
    status.textContent = text
    status.style.color = tone === 'error' ? '#ef4444' : ''
  }

  function clearTimer() {
    if (timer) {
      clearTimeout(timer)
      timer = null
    }
  }

  function refreshDelay(data) {
    const live = data && data.live
    if (!autoBox.checked || !live || live.phase === 'replay') return null
    if (data.date !== (live.now || '').slice(0, 10)) return null
    if (live.phase === 'morning' || live.phase === 'afternoon') return LIVE_POLL_MS
    const nextOpen = live.phase === 'pre_open' ? '09:30:00'
      : live.phase === 'lunch_break' ? '13:00:00' : null
    if (!nextOpen) return null
    // 以服务器北京时间计算相对等待时间，不依赖浏览器时区或本机时钟。
    const now = Date.parse(`${live.now.replace(' ', 'T')}+08:00`)
    const target = Date.parse(`${data.date}T${nextOpen}+08:00`)
    return Number.isFinite(now) && Number.isFinite(target)
      ? Math.max(1000, target - now) : 60000
  }

  function scheduleRefresh(data, retry = false) {
    clearTimer()
    if (disposed) return
    const delay = refreshDelay(data)
    if (delay !== null) timer = setTimeout(load, retry ? Math.min(delay, 60000) : delay)
  }

  function clearResult() {
    for (const node of [panel, notesBox, liveRow, signalsRow, chips, legendBox, explanation]) {
      node.innerHTML = ''
    }
    banner.style.display = 'none'
    explanation.style.display = 'none'
    lastPoc = lastKey = lastData = lastContext = null
  }

  function renderLive(data) {
    liveRow.innerHTML = ''
    const live = data.live || {}
    const open = Boolean(live.market_open)
    const dot = el('span', CSS.dot)
    dot.style.background = open ? '#22c55e' : 'rgba(127,127,127,0.5)'
    const stateBox = el('span', { display: 'flex', alignItems: 'center' })
    stateBox.appendChild(dot)
    stateBox.appendChild(el('span', null, PHASE_TEXT[live.phase] || live.phase || '未知'))
    liveRow.appendChild(stateBox)

    const srcLabel = data.data_source === 'index_30m' ? '指数 · 30 分钟'
      : data.data_source === 'index_1m' ? '指数 · 1 分钟'
        : data.data_source === 'kline_etf_minute' ? 'ETF · 1 分钟'
          : data.data_source === 'kline_minute' ? '个股 · 1 分钟'
            : data.data_source === 'stock_live_1m' ? '个股 · 实时 1 分钟'
              : data.data_source === 'etf_live_1m' ? 'ETF · 实时 1 分钟'
                : data.data_source === 'index_live_1m' ? '指数 · 实时 1 分钟' : (data.data_source || '')
    if (srcLabel) liveRow.appendChild(el('span', { opacity: 0.6 }, srcLabel))
    if (data.refresh?.message) {
      liveRow.appendChild(el('span', { color: '#f59e0b' }, data.refresh.message))
    } else if (autoBox.checked && serverToday === data.date && !liveMinuteSupported && live.phase !== 'replay') {
      liveRow.appendChild(el('span', { opacity: 0.6 }, '当前宿主仅刷新本地分钟数据'))
    }
    liveRow.appendChild(el('span', { opacity: 0.75 }, `数据时间 ${(live.as_of || '').slice(11) || '—'}`))
    if (live.phase === 'replay') {
      liveRow.appendChild(el('span', { opacity: 0.75, color: '#f59e0b' },
        `回放至 ${live.replay_at}（第 ${live.current_segment_label} 段，段内 ${live.segment_elapsed_minutes}/${live.segment_minutes} 分钟）`))
    } else {
      const stale = Number(live.stale_seconds)
      const staleColor = open && stale > 120 ? '#ef4444' : ''
      const staleText = el('span', { opacity: 0.75 }, `新鲜度 ${fmtAgo(stale)}`)
      if (staleColor) staleText.style.color = staleColor
      liveRow.appendChild(staleText)
      liveRow.appendChild(el('span', { opacity: 0.75 },
        `已收 ${live.closed_segments}/${data.segments} 段 · 当前 ${live.current_segment_label} 段 ${live.segment_elapsed_minutes}/${live.segment_minutes} 分钟`))
    }
    if (autoBox.checked) {
      const nextOpen = live.phase === 'pre_open' ? '09:30' : '13:00'
      const delay = refreshDelay(data)
      liveRow.appendChild(el('span', { opacity: 0.55 },
        delay === null ? '当前轮廓不进行实时刷新'
          : live.phase === 'pre_open' || live.phase === 'lunch_break'
            ? `休市中，${nextOpen} 自动恢复` : `每 ${LIVE_POLL_MS / 1000}s 自动刷新`))
    }

    if (live.provisional) {
      banner.style.display = ''
      banner.textContent = live.phase === 'replay'
        ? `盘中回放：轮廓只反映 ${live.replay_at} 之前的信息，POC / 价值区 / 形态随时会变。`
        : `盘中未定型：${data.segments} 段已收 ${live.closed_segments} 段，POC 与价值区还会随剩余时段移动，形态仅作参考。`
    } else {
      banner.style.display = 'none'
    }
  }

  function renderSignals(data) {
    signalsRow.innerHTML = ''
    const list = data.signals || []
    for (const sig of list) {
      const pill = el('div', CSS.pill)
      const dot = el('span', CSS.pillDot)
      const color = TONE_COLOR[sig.tone] || TONE_COLOR.flat
      dot.style.background = color
      pill.style.borderColor = sig.tone === 'muted'
        ? 'rgba(127,127,127,0.25)'
        : `${color}66`
      pill.appendChild(dot)
      const text = el('span', null, sig.label)
      if (sig.tone === 'muted') text.style.opacity = '0.7'
      pill.appendChild(text)
      pill.title = sig.detail || ''
      signalsRow.appendChild(pill)
    }
    if (list.length) {
      const note = el('span', { fontSize: 11, opacity: 0.55, marginLeft: 4 },
        '颜色只表示价格相对参照位的位置，不表示买卖方向')
      signalsRow.appendChild(note)
    }
  }

  function renderExplanation(data, previous, failed = false) {
    const expanded = explanation.querySelector('details')?.open || false
    const text = buildExplanation(data, previous, failed)
    explanation.innerHTML = ''
    explanation.style.display = ''
    explanation.appendChild(el('h2', { fontSize: 15, margin: '0 0 8px', fontWeight: 600 }, text.title))
    if (text.warning) explanation.appendChild(el('p', { color: '#d97706', margin: '0 0 8px' }, text.warning))
    explanation.appendChild(el('p', { fontSize: 14, fontWeight: 600, margin: '0 0 10px' }, `一句话看懂：${text.summary}`))
    for (const row of [...text.details, { label: '较上次更新', text: text.change }]) {
      const line = el('p', { margin: '5px 0' })
      line.append(el('strong', null, `${row.label}：`), document.createTextNode(row.text))
      explanation.appendChild(line)
    }
    if (text.watch.length) {
      explanation.appendChild(el('strong', { display: 'block', marginTop: 10 }, '接下来观察（条件，不是预测）'))
      const list = el('ul', { margin: '6px 0 10px', paddingLeft: 20 })
      for (const item of text.watch) list.appendChild(el('li', { margin: '4px 0' }, item))
      explanation.appendChild(list)
    }
    const glossary = el('details', { marginTop: 10, fontSize: 12 })
    glossary.open = expanded
    glossary.appendChild(el('summary', { cursor: 'pointer' }, '术语翻译：价值区、POC、IB、字母是什么意思？'))
    for (const item of [
      '价值区（VAL～VAH）：主要活动区，算法覆盖约 70% 的 TPO 格子；不是合理估值，也不是上涨概率。',
      'POC：被最多时段覆盖的价格档；不是成交量最大的价位，也不是主力成本线。',
      'IB：开盘后前 60 分钟的高低区间；10:30 前尚未定型。',
      '字母：每个字母是一段时间。同段同价格档只记一次，不代表成交笔数或精确停留时长。',
    ]) glossary.appendChild(el('p', { margin: '6px 0' }, item))
    explanation.append(glossary, el('p', { opacity: 0.65, fontSize: 12, margin: '10px 0 0' }, text.caution))
  }

  function renderProfile(data, key) {
    renderLive(data)
    renderSignals(data)
    renderExplanation(data, lastContext === key ? lastData : null)
    chips.innerHTML = ''
    const drift = (lastPoc === null || lastKey !== key || !sameProfileBasis(data, lastData)) ? null : Number(data.poc) - lastPoc
    const pocChip = chip(
      'POC 控制点',
      `${num(data.poc, 2)}${drift ? (drift > 0 ? ` ▲${drift.toFixed(2)}` : ` ▼${Math.abs(drift).toFixed(2)}`) : ''}`,
      '#ef4444',
    )
    chips.append(
      pocChip,
      chip('VAH 价值区上沿', num(data.vah, 2), '#f59e0b'),
      chip('VAL 价值区下沿', num(data.val, 2), '#f59e0b'),
      chip('VA70 覆盖率', fmtPct(data.va_ratio)),
      chip('TPO 总格数', String(data.total_tpo)),
      chip('IB 初始平衡', `${num(data.ib.low, 2)} ~ ${num(data.ib.high, 2)}`),
      chip((data.live && data.live.provisional) ? '现价 / 位置' : '收盘 / 位置',
        `${num(data.close, 2)} · ${data.va_position === 'inside' ? '区内' : data.va_position === 'above' ? '区上' : '区下'}`),
      chip('形态', data.shape === 'double' ? '双峰' : `${data.shape} 形`),
      chip('分钟 K', data.bars > (data.bars_expected || 240)
        ? `${data.bars} 根` : `${data.bars}/${data.bars_expected || 240}`),
    )
    if (data.previous) {
      chips.appendChild(chip(
        '价值区迁移',
        `${data.previous.value_migration} ${data.previous.poc_delta > 0 ? '+' : ''}${num(data.previous.poc_delta, 2)}`,
      ))
      chips.appendChild(chip('与昨日 VA 重叠', fmtPct(data.previous.va_overlap)))
    }

    const legendMap = {}
    for (const item of data.letters_legend || []) legendMap[item.seg] = item.label
    const live = data.live || {}
    const activeSeg = live.provisional ? live.current_segment : null

    panel.innerHTML = ''
    const table = el('table', CSS.table)
    const body = el('tbody')
    const rows = data.profile.slice().sort((a, b) => b.price - a.price)
    const maxTpo = rows.reduce((m, r) => Math.max(m, r.tpo), 1)
    for (const row of rows) {
      const tr = el('tr')
      if (row.price === data.poc) {
        tr.style.background = 'rgba(239,68,68,0.12)'
      } else if (row.in_va) {
        tr.style.background = 'rgba(245,158,11,0.07)'
      }
      const priceCell = el('td', CSS.price)
      priceCell.textContent = num(row.price, row.price < 10 ? 3 : 2)
      if (row.price === data.vah || row.price === data.val) priceCell.style.color = '#f59e0b'
      if (row.price === data.poc) priceCell.style.fontWeight = '700'

      const letters = el('td', CSS.letters)
      const segs = Array.isArray(row.segs) ? row.segs : []
      if (segs.length) {
        for (const s of segs) {
          const sp = el('span', null, legendMap[s] !== undefined ? legendMap[s] : String(s))
          if (activeSeg !== null && Number(s) === Number(activeSeg)) {
            sp.style.opacity = '0.4'
            sp.style.textDecoration = 'underline dotted'
            sp.title = '进行中（该段尚未收盘）'
          }
          letters.appendChild(sp)
        }
      } else {
        letters.textContent = row.letters || ''
      }

      const barCell = el('td', CSS.barCell)
      const rail = el('div', { height: 9, borderRadius: 4, background: 'rgba(127,127,127,0.16)' })
      const fill = el('div', {
        height: '100%',
        width: `${row.tpo > 0 ? Math.max(2, (row.tpo / maxTpo) * 100) : 0}%`,
        borderRadius: 4,
        background: row.price === data.poc
          ? '#ef4444'
          : row.in_va ? 'rgba(245,158,11,0.85)' : 'rgba(59,130,246,0.75)',
      })
      rail.appendChild(fill)
      barCell.appendChild(rail)

      const countCell = el('td', CSS.count, row.tpo)
      tr.append(priceCell, letters, barCell, countCell)
      body.appendChild(tr)
    }
    table.appendChild(body)
    panel.appendChild(table)

    notesBox.innerHTML = ''
    for (const text of data.notes || []) {
      notesBox.appendChild(el('li', CSS.note, text))
    }

    const legend = (data.letters_legend || [])
      .map((x) => `${x.label}=第${x.seg + 1}段`)
      .join('　')
    legendBox.textContent = `字母＝时段：${legend}　│　价格档宽 ${data.step} ${profileUnit(data)}　│　段长 ${data.segment_minutes} 分钟`

    lastPoc = Number(data.poc)
    lastKey = key
  }

  async function load() {
    const seq = ++requestSeq
    clearTimer()
    const symbol = normalizeSymbol(symbolInput.value)
    if (!symbol) {
      clearResult()
      setStatus('请填写标的代码', 'error')
      calcBtn.disabled = false
      return
    }
    const at = (replayInput.value || '').trim()
    const qs = new URLSearchParams({ symbol, segment: segSelect.value })
    if (dateSelect.value) qs.set('date', dateSelect.value)
    if (at) qs.set('at', at)
    if (autoBox.checked && liveMinuteSupported && dateSelect.value === serverToday && !at) {
      qs.set('live', 'true')
    }
    const context = qs.toString()
    if (lastContext !== context) clearResult()
    setStatus('计算中…')
    calcBtn.disabled = true
    try {
      const data = await fetchJson(ctx, `/profile?${context}`)
      if (disposed || seq !== requestSeq) return
      renderProfile(data, context)
      lastData = data
      lastContext = context
      setStatus(`已计算 ${data.symbol} ${data.date}${at ? ` · 回放 ${at}` : ''}`)
      scheduleRefresh(data)
    } catch (err) {
      if (disposed || seq !== requestSeq) return
      const message = (err && (err.detail || err.message)) || String(err)
      if (lastData && lastContext === context) {
        renderExplanation(lastData, null, true)
        setStatus(`刷新失败：${message}；保留上次有效结果（${lastData.live?.as_of || lastData.date}）`, 'error')
        scheduleRefresh(lastData, true)
      } else {
        clearResult()
        setStatus(`失败：${message}`, 'error')
        notesBox.appendChild(el('li', CSS.note, `请确认 ${symbol} 在该交易日有分钟 K 数据，或换一个交易日。`))
      }
    } finally {
      if (!disposed && seq === requestSeq) calcBtn.disabled = false
    }
  }

  async function init() {
    try {
      const meta = await fetchJson(ctx, '/meta')
      if (disposed) return
      dateSelect.innerHTML = ''
      liveMinuteSupported = meta.live_minute_supported === true
      serverToday = meta.today || null
      const dates = [...(meta.dates || [])]
      if (!dates.length && liveMinuteSupported && serverToday
          && ['morning', 'lunch_break', 'afternoon', 'closed'].includes(meta.market_phase)) {
        dates.push(serverToday)
      }
      if (!dates.length) {
        setStatus('本地没有分钟 K 数据（data/kline_minute 为空）', 'error')
        return
      }
      for (const d of dates) {
        const opt = el('option', null, d)
        opt.value = d
        dateSelect.appendChild(opt)
      }
      dateSelect.value = meta.latest || dates[0]
      await load()
    } catch (err) {
      if (disposed) return
      const message = (err && (err.detail || err.message)) || String(err)
      setStatus(`初始化失败：${message}`, 'error')
    }
  }

  calcBtn.addEventListener('click', load)
  dateSelect.addEventListener('change', () => {
    replayInput.value = ''
    load()
  })
  segSelect.addEventListener('change', load)
  autoBox.addEventListener('change', () => {
    scheduleRefresh(lastData)
    if (lastData) renderLive(lastData)
  })
  liveBtn.addEventListener('click', () => {
    replayInput.value = ''
    if (dateSelect.options.length) dateSelect.value = dateSelect.options[0].value
    load()
  })
  replayInput.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') load()
  })
  symbolInput.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') load()
  })

  init()

  return () => {
    disposed = true
    requestSeq += 1
    clearTimer()
    container.innerHTML = ''
  }
}

const extension = {
  id: EXT_ID,
  apiVersion: 1,
  routes: [
    {
      id: 'market-profile',
      path: '/market-profile',
      mount: (elm, ctx) => renderPage(elm, ctx),
    },
  ],
  navigation: [
    { id: 'market-profile', routeId: 'market-profile', label: '四度空间', icon: 'BarChart3', order: 520 },
  ],
}

export default extension
