function maWidth(ma) { return Math.max(1, Math.min(4, Math.round(Number(ma.width) || 2))); }
function maOpacity(ma) { return Math.max(0, Math.min(100, Number(ma.opacity ?? 100))); }
function maStroke(ma) { const hex = /^#[0-9a-f]{6}$/i.test(ma.color) ? ma.color : '#888888'; return `rgba(${parseInt(hex.slice(1,3),16)},${parseInt(hex.slice(3,5),16)},${parseInt(hex.slice(5,7),16)},${maOpacity(ma)/100})`; }
function maStyleControls(ma) { return `<div class="ma-style-grid"><label>粗細<select class="form-select form-select-sm ma-style" data-field="width" data-period="${ma.period}">${[1,2,3,4].map(n=>`<option value="${n}" ${n===maWidth(ma)?'selected':''}>${n} px</option>`).join('')}</select></label><label>不透明度 (%)<input class="form-control form-control-sm ma-style" data-field="opacity" data-period="${ma.period}" type="number" min="0" max="100" step="5" value="${maOpacity(ma)}"></label></div>`; }
const $ = id => document.getElementById(id);
const LEGACY_STORAGE_KEY = "investDashboard.kline.v1";
const SCALE_STORAGE_KEY = "investDashboard.kline.scale.v2";
let activeScale = 'daily';
let chartRequestId = 0;
function storageObject(key) { try { const value = JSON.parse(localStorage.getItem(key) || '{}'); return value && typeof value === 'object' && !Array.isArray(value) ? value : {}; } catch { return {}; } }
const oldSettings = storageObject(LEGACY_STORAGE_KEY);
const scaleSettings = storageObject(SCALE_STORAGE_KEY);
if (!scaleSettings.migrated) {
  const oldScale = ['day', 'week', 'month', 'year'].includes(oldSettings.interval || 'day') ? 'daily' : 'intraday';
  for (const scale of ['daily', 'intraday']) {
    const copy = structuredClone(oldSettings);
    copy.interval = scale === oldScale ? (copy.interval || 'day') : (scale === 'daily' ? 'day' : '5m');
    localStorage.setItem(`${SCALE_STORAGE_KEY}.${scale}`, JSON.stringify(copy));
  }
  scaleSettings.active = oldScale; scaleSettings.migrated = true;
  localStorage.setItem(SCALE_STORAGE_KEY, JSON.stringify(scaleSettings));
}
activeScale = scaleSettings.active === 'intraday' ? 'intraday' : 'daily';
const initialSelectors = {};
const allIntervalOptions = [];
const DEFAULT_MAS = [
  { period: 5, color: "#f59e0b", visible: true },
  { period: 10, color: "#38bdf8", visible: true },
  { period: 20, color: "#22c55e", visible: true },
  { period: 60, color: "#eab308", visible: true },
];
const DEFAULT_VOLUME_MAS = [{period: 5, color: '#f59e0b', visible: true}, {period: 10, color: '#ca8a04', visible: true}];
const volumeMaSeries = new Map();
const DEFAULT_DRAW_SETTINGS = {
  horizontal: { color: "#ef4444", style: 2, width: 2 },
  vertical: { color: "#8b5cf6", style: 2, width: 2 },
};
const state = { payload: null, chart: null, candle: null, volume: null, dif: null, macd: null, osc: null, levelLabels: null, maSeries: new Map(), priceLines: new Map(), verticalPrimitives: [], editingLineId: null, editingVerticalId: null, drawMode: null, expanded: false, settingsCollapsed: false, observer: null, updatePollTimer: null, updateStartedHere: false, nextLineSortDirection: "desc", nextVerticalSortDirection: "asc" };

class VerticalLineRenderer {
  constructor(view) { this.view = view; }
  draw(target) {
    const x = this.view.x;
    if (x === null) return;
    target.useBitmapCoordinateSpace(scope => {
      const ctx = scope.context;
      const scaledX = Math.round(x * scope.horizontalPixelRatio);
      ctx.save();
      ctx.strokeStyle = this.view.item.color;
      ctx.lineWidth = Math.max(1, Number(this.view.item.width || 2) * scope.horizontalPixelRatio);
      ctx.setLineDash(this.view.item.style === 0 ? [] : this.view.item.style === 1 ? [2, 4] : [8, 5]);
      ctx.beginPath(); ctx.moveTo(scaledX, 0); ctx.lineTo(scaledX, scope.bitmapSize.height); ctx.stroke(); ctx.restore();
    });
  }
}

class VerticalLinePaneView {
  constructor(source) { this.source = source; this.item = source.item; this.x = null; }
  update() { this.x = this.source.chart?.timeScale().timeToCoordinate(this.item.time) ?? null; }
  renderer() { return new VerticalLineRenderer(this); }
  zOrder() { return "top"; }
}

class VerticalLineAxisView {
  constructor(source) { this.source = source; this.x = null; }
  update() { this.x = this.source.chart?.timeScale().timeToCoordinate(this.source.item.time) ?? null; }
  visible() { return this.x !== null; }
  tickVisible() { return true; }
  coordinate() { return this.x ?? -1; }
  text() { return this.source.item.name || this.source.item.requestedDate; }
  textColor() { return "#ffffff"; }
  backColor() { return this.source.item.color; }
}

class VerticalLinePrimitive {
  constructor(item, showAxisLabel = false) {
    this.item = item; this.chart = null; this.requestUpdate = null;
    this.paneView = new VerticalLinePaneView(this);
    this.axisView = showAxisLabel ? new VerticalLineAxisView(this) : null;
  }
  attached({ chart, requestUpdate }) { this.chart = chart; this.requestUpdate = requestUpdate; requestUpdate(); }
  detached() { this.chart = null; this.requestUpdate = null; }
  updateAllViews() { this.paneView.update(); this.axisView?.update(); }
  paneViews() { return [this.paneView]; }
  timeAxisViews() { return this.axisView ? [this.axisView] : []; }
}

function escapeHtml(value) { return String(value ?? "").replace(/[&<>'"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "'": "&#39;", '"': "&quot;" }[c])); }
function readStorage() { return storageObject(`${SCALE_STORAGE_KEY}.${activeScale}`); }
function writeStorage(value) { localStorage.setItem(`${SCALE_STORAGE_KEY}.${activeScale}`, JSON.stringify(value)); }
function drawSettings(kind) {
  const saved = readStorage(); saved.drawSettings ||= {};
  return { ...DEFAULT_DRAW_SETTINGS[kind], ...(saved.drawSettings[kind] || {}) };
}
function rememberDrawSettings(kind, values) {
  const saved = readStorage(); saved.drawSettings ||= {};
  saved.drawSettings[kind] = { color: values.color, style: Number(values.style), width: Number(values.width) };
  writeStorage(saved);
}
function formDrawSettings(kind) {
  const prefix = kind === "horizontal" ? "line" : "vertical";
  return { color: $(`${prefix}Color`).value, style: Number($(`${prefix}Style`).value), width: Number($(`${prefix}Width`).value) };
}
function applyDrawSettings(kind) {
  const prefix = kind === "horizontal" ? "line" : "vertical";
  const settings = drawSettings(kind);
  $(`${prefix}Color`).value = settings.color;
  $(`${prefix}Style`).value = String(settings.style);
  $(`${prefix}Width`).value = String(settings.width);
}
function layoutKey() { return `${state.payload?.meta.market_key || $("market").value}:${state.payload?.meta.interval_key || $("interval").value}`; }
function currentLayout() {
  const saved = readStorage(); saved.layouts ||= {};
  saved.layouts[layoutKey()] ||= { mas: structuredClone(DEFAULT_MAS), lines: [], verticals: [] };
  saved.layouts[layoutKey()].mas ||= structuredClone(DEFAULT_MAS);
  saved.layouts[layoutKey()].lines ||= [];
  saved.layouts[layoutKey()].verticals ||= [];
  for (const ma of saved.layouts[layoutKey()].mas) delete ma.horizontal;
  for (const line of saved.layouts[layoutKey()].lines) { line.price = Math.round(Number(line.price)); line.width ??= 2; line.visible ??= true; }
  for (const line of saved.layouts[layoutKey()].verticals) { line.width ??= 2; line.visible ??= true; }
  return { saved, layout: saved.layouts[layoutKey()] };
}
function saveSelectors() { const saved = readStorage(); saved.market = $("market").value; saved.interval = $("interval").value; saved.startDate = $("startDate").value; saved.endDate = $("endDate").value; saved.updateModules = [$("updateTaiexKbar").checked ? "taiex_kbar" : "", $("updateFuturesKbar").checked ? "futures_kbar" : ""].filter(Boolean); writeStorage(saved); }
// Free-drawing history is isolated by chart layout and scale, and lasts for this page session.
const extraHistory = new Map();
function extraHistoryKey() { return JSON.stringify([activeScale, layoutKey()]); }
function extraHistoryFor() {
  const key = extraHistoryKey();
  if (!extraHistory.has(key)) extraHistory.set(key, {undo: [], redo: []});
  return extraHistory.get(key);
}
function pushExtraHistory(stack, snapshot) { stack.push(snapshot); if (stack.length > 100) stack.shift(); }
function saveLayout(layout, replay = false) {
  const saved = readStorage(); saved.layouts ||= {};
  const key = layoutKey();
  const before = JSON.stringify(saved.layouts[key]?.extras || []);
  const after = JSON.stringify(layout.extras || []);
  saved.layouts[key] = layout; writeStorage(saved);
  if (!replay && before !== after) {
    const history = extraHistoryFor(); pushExtraHistory(history.undo, before); history.redo.length = 0;
  }
}
function replayExtraHistory(redo) {
  const history = extraHistoryFor();
  const source = redo ? history.redo : history.undo;
  const destination = redo ? history.undo : history.redo;
  if (!source.length) return;
  cancelExtraDrag();
  if (pendingPoint || extraPreview) finishExtraShape();
  resetExtraEditor(); clearExtraSelection();
  const {layout} = currentLayout();
  const before = JSON.stringify(layout.extras || []);
  layout.extras = JSON.parse(source[source.length - 1]);
  saveLayout(layout, true);
  source.pop(); pushExtraHistory(destination, before);
  renderExtras();
}
function restoreSelectors() {
  const saved = readStorage();
  $('interval').replaceChildren(...allIntervalOptions.filter(option =>
    ['day', 'week', 'month', 'year'].includes(option.value) === (activeScale === 'daily')).map(option => option.cloneNode(true)));
  for (const id of ['market', 'interval']) {
    const value = saved[id] || (id === 'interval' ? (activeScale === 'daily' ? 'day' : '5m') : initialSelectors.market);
    if ([...$(id).options].some(option => option.value === value)) $(id).value = value;
  }
  for (const id of ['startDate', 'endDate']) {
    $(id).removeAttribute('min'); $(id).removeAttribute('max');
    $(id).type = activeScale === 'intraday' ? 'datetime-local' : 'date';
    $(id).step = activeScale === 'intraday' ? '60' : '1';
    const value = saved[id] || initialSelectors[id];
    $(id).value = activeScale === 'daily' ? value.slice(0, 10) : value.includes('T') ? value.slice(0, 16) : `${value.slice(0, 10)}T${id === 'startDate' ? '00:00' : '23:59'}`;
    document.querySelector(`label[for="${id}"]`).textContent = activeScale === 'daily' ? (id === 'startDate' ? '開始日期' : '結束日期') : (id === 'startDate' ? '開始日期時間' : '結束日期時間');
  }
  if (Array.isArray(saved.updateModules)) {
    $('updateTaiexKbar').checked = saved.updateModules.includes('taiex_kbar');
    $('updateFuturesKbar').checked = saved.updateModules.includes('futures_kbar');
  } else { $('updateTaiexKbar').checked = true; $('updateFuturesKbar').checked = true; }
  for (const scale of ['daily', 'intraday']) $(`${scale}ScaleTab`).setAttribute('aria-selected', String(scale === activeScale));
}
function switchScale(scale) {
  if (scale === activeScale) return;
  saveSelectors(); ++chartRequestId; activeScale = scale;
  const saved = storageObject(SCALE_STORAGE_KEY); saved.active = scale;
  localStorage.setItem(SCALE_STORAGE_KEY, JSON.stringify(saved));
  setLoading(false); setDrawMode(null);
  state.levelLabels?.destroy();
  state.chart?.remove(); state.chart = null; state.payload = null;
  state.candle = null; state.volume = null; state.dif = null; state.macd = null; state.osc = null;
  state.levelLabels = null; state.maSeries.clear(); volumeMaSeries.clear(); state.priceLines.clear(); state.verticalPrimitives = [];
  for (const id of ['klineLevelLabels', 'maLegend', 'maList', 'lineList', 'verticalList', 'extraList']) $(id).replaceChildren();
  $('macdLegend').classList.add('d-none'); $('ohlcLegend').textContent = '請按重新整理載入 K 線';
  $('chartTitle').textContent = scale === 'daily' ? '日 K 以上' : '日 K 以下';
  $('sourceBadge').textContent = '等待重新整理';
  restoreSelectors(); applyDrawSettings('horizontal'); applyDrawSettings('vertical');
  resetLineEditor(); resetVerticalEditor(); resetExtraEditor();
  $('volumeVisible').checked = readStorage().volumeVisible !== false;
  renderVolumeMas();
  $('difVisible').checked = Boolean(readStorage().difVisible);
  selectSettingsTab(readStorage().settingsTab === 'annotation' ? 'annotation' : 'subplot');
  setSettingsCollapsed(Boolean(readStorage().settingsCollapsed), false);
  const height = Number(readStorage().chartHeight);
  $('klineChartFrame').style.height = height >= 480 && height <= 1200 ? `${height}px` : '';
  restoreSettingSections(); updatePresetControls(); hideAlert();
}

function setLoading(show) { $("loadingOverlay").classList.toggle("d-none", !show); }
function showAlert(message, type = "danger") { const box = $("alertBox"); box.className = `alert alert-${type} app-alert`; box.textContent = message; }
function hideAlert() { $("alertBox").classList.add("d-none"); }
async function requestJson(url, options = {}) { const response = await fetch(url, options); const data = await response.json().catch(() => ({})); if (!response.ok) throw new Error(data.detail || `HTTP ${response.status}`); return data; }
function formatNumber(value, digits = 0) { return Number(value).toLocaleString("zh-TW", { minimumFractionDigits: digits, maximumFractionDigits: digits }); }
function lineStyleName(style) { return ({ 0: "實線", 1: "點線", 2: "虛線" })[Number(style)] || "虛線"; }

function formatTaipeiTime(time, includeDate = true) {
  if (typeof time !== "number") {
    if (time && typeof time === "object") {
      const month = String(time.month).padStart(2, "0");
      const day = String(time.day).padStart(2, "0");
      return `${time.year}/${month}/${day}`;
    }
    return String(time ?? "");
  }
  const options = {
    timeZone: "Asia/Taipei",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23",
  };
  if (includeDate) Object.assign(options, { year: "numeric", month: "2-digit", day: "2-digit" });
  return new Intl.DateTimeFormat("zh-TW", options).format(new Date(time * 1000));
}

function formatTaipeiTick(time, tickMarkType) {
  // Lightweight Charts 的 Unix timestamp 刻度預設以 UTC 呈現；分 K 必須固定轉回臺北時間。
  if (Number(tickMarkType) <= 2) {
    return new Intl.DateTimeFormat("zh-TW", {
      timeZone: "Asia/Taipei",
      month: "2-digit",
      day: "2-digit",
    }).format(new Date(Number(time) * 1000));
  }
  return formatTaipeiTime(time, false);
}

function calculateMa(bars, period, field = "close") {
  let sum = 0;
  return bars.map((bar, index) => {
    sum += Number(bar[field]);
    if (index >= period) sum -= Number(bars[index - period][field]);
    return index >= period - 1 ? { time: bar.time, value: sum / period } : null;
  }).filter(Boolean);
}

// EMA uses an SMA seed; the first DIF is available after 26 bars.
function calculateDif(bars, fast = 12, slow = 26) {
  let fastSum = 0, slowSum = 0, fastEma = null, slowEma = null;
  const result = [];
  bars.forEach((bar, index) => {
    const close = Number(bar.close);
    if (index < fast) fastSum += close;
    if (index < slow) slowSum += close;
    if (index === fast - 1) fastEma = fastSum / fast;
    else if (index >= fast) fastEma += (close - fastEma) * 2 / (fast + 1);
    if (index === slow - 1) slowEma = slowSum / slow;
    else if (index >= slow) slowEma += (close - slowEma) * 2 / (slow + 1);
    if (slowEma !== null) result.push({ time: bar.time, value: fastEma - slowEma });
  });
  return result;
}

function calculateMacd(bars) {
  const dif = calculateDif(bars);
  let sum = 0, signal = null;
  return dif.map((point, index) => {
    if (index < 9) sum += point.value;
    if (index === 8) signal = sum / 9;
    else if (index > 8) signal += (point.value - signal) * 2 / 10;
    return { ...point, signal, osc: signal === null ? null : point.value - signal,
      direction: index === 0 ? '' : point.value > dif[index - 1].value ? '↑' : point.value < dif[index - 1].value ? '↓' : '→' };
  });
}

function updateDifLegend(time) {
  const point = state.macdPoints?.find(item => item.time === time);
  $('macdLegend').textContent = point
    ? `DIF ${formatNumber(point.value, 2)} ${point.direction}　MACD9 ${point.signal === null ? '—' : formatNumber(point.signal, 2)}　OSC ${point.osc === null ? '—' : formatNumber(point.osc, 2)}`
    : '資料不足 26 根 K 棒';
}

function renderDif() {
  if (!state.chart) return;
  // Remove companions before DIF so the shared pane remains available.
  for (const key of ['osc', 'macd', 'dif']) {
    if (state[key]) state.chart.removeSeries(state[key]);
    state[key] = null;
  }
  $('macdLegend').classList.toggle('d-none', !$('difVisible').checked);
  if (!$('difVisible').checked) { $('macdLegend').textContent = 'DIF12−26 / MACD9 / OSC'; state.levelLabels?.schedule(); return; }
  state.macdPoints = calculateMacd(state.payload?.bars || []);
  const common = { priceLineVisible: false, priceFormat: { type: 'price', precision: 2, minMove: .01 } };
  state.osc = state.chart.addSeries(LightweightCharts.HistogramSeries, { ...common, title: 'OSC' }, state.volume ? 2 : 1);
  state.osc.setData(state.macdPoints.filter(point => point.osc !== null).map(point => ({ time: point.time, value: point.osc, color: point.osc >= 0 ? '#ef4444' : '#22c55e' })));
  state.dif = state.chart.addSeries(LightweightCharts.LineSeries, { ...common, color: '#f97316', lineWidth: 2, title: 'DIF' }, state.volume ? 2 : 1);
  state.dif.setData(state.macdPoints.map(point => ({ time: point.time, value: point.value })));
  state.macd = state.chart.addSeries(LightweightCharts.LineSeries, { ...common, color: '#eab308', lineWidth: 2, title: 'MACD9' }, state.volume ? 2 : 1);
  state.macd.setData(state.macdPoints.filter(point => point.signal !== null).map(point => ({ time: point.time, value: point.signal })));
  state.dif.createPriceLine({ price: 0, color: '#94a3b8', lineWidth: 1, lineStyle: 2, axisLabelVisible: false, title: '' });
  const pane = state.chart.panes()[state.volume ? 2 : 1];
  if (pane) pane.setHeight(Math.max(100, Math.round($('klineChart').clientHeight * .2)));
  updateDifLegend(state.macdPoints.at(-1)?.time);
  state.levelLabels?.schedule();
}

function destroyChart() {
  cancelExtraDrag(); pendingPoint=null; extraPreview=null;
  state.observer?.disconnect(); state.observer = null;
  state.levelLabels?.destroy(); state.levelLabels = null;
  state.chart?.remove(); state.chart = null; state.candle = null; state.volume = null; state.dif = null; state.macd = null; state.osc = null; state.macdPoints = [];
  state.maSeries.clear(); volumeMaSeries.clear(); state.priceLines.clear(); state.verticalPrimitives = [];
}

function createChart(payload) {
  closeTextEditor();
  destroyChart();
  if (!window.LightweightCharts) throw new Error("Lightweight Charts 載入失敗，請檢查網路連線後重新整理");
  const LC = window.LightweightCharts; const container = $("klineChart");
  state.chart = LC.createChart(container, {
    width: container.clientWidth, height: container.clientHeight,
    layout: { background: { type: "solid", color: "#ffffff" }, textColor: "#526178", fontFamily: 'Inter, "Segoe UI", "Microsoft JhengHei", sans-serif', panes: { separatorColor: "#dbe3ee", separatorHoverColor: "#93c5fd", enableResize: true } },
    grid: { vertLines: { color: "#edf1f6" }, horzLines: { color: "#edf1f6" } },
    crosshair: { mode: LC.CrosshairMode.Normal },
    rightPriceScale: { borderColor: "#d7dee9", scaleMargins: { top: 0.08, bottom: 0.08 } },
    timeScale: {
      borderColor: "#d7dee9",
      timeVisible: Boolean(payload.meta.intraday),
      secondsVisible: false,
      rightOffset: 3,
      barSpacing: 8,
      minBarSpacing: 2,
      tickMarkFormatter: payload.meta.intraday ? formatTaipeiTick : undefined,
    },
    localization: {
      locale: "zh-TW",
      priceFormatter: price => formatNumber(price, 0),
      timeFormatter: payload.meta.intraday ? time => formatTaipeiTime(time, true) : undefined,
    },
  });
  state.candle = state.chart.addSeries(LC.CandlestickSeries, { upColor: "#ef4444", downColor: "#22c55e", borderUpColor: "#ef4444", borderDownColor: "#22c55e", wickUpColor: "#ef4444", wickDownColor: "#22c55e", priceLineVisible: false, lastValueVisible: false, priceFormat: { type: "price", precision: 0, minMove: 1 } });
  if ($("volumeVisible").checked) state.volume = state.chart.addSeries(LC.HistogramSeries, { priceFormat: { type: "volume" }, priceLineVisible: false, lastValueVisible: false }, 1);
  state.levelLabels = new PriceLevelLabels(state.chart, state.candle, container, $("klineLevelLabels"));
  state.candle.setData(payload.bars.map(({ time, open, high, low, close }) => ({ time, open, high, low, close })));
  state.volume?.setData(payload.bars.map(bar => ({ time: bar.time, value: bar.volume, color: bar.close >= bar.open ? "rgba(239,68,68,.72)" : "rgba(34,197,94,.72)" })));
  renderVolumeMas();
  const panes = state.chart.panes(); if (panes[1]) panes[1].setHeight(Math.max(120, Math.round(container.clientHeight * .24)));
  state.chart.subscribeCrosshairMove(updateLegend);
  state.chart.subscribeClick(handleChartDrawClick);
  state.observer = new ResizeObserver(entries => { const rect = entries[0].contentRect; if (rect.width && rect.height) state.chart?.resize(Math.floor(rect.width), Math.floor(rect.height)); });
  state.observer.observe(container);
}

function updateLegend(param) {
  if (!param?.time || !state.candle) return;
  const bar = param.seriesData.get(state.candle); if (!bar) return;
  const volume = (state.volume ? param.seriesData.get(state.volume)?.value : null) ?? state.payload?.bars.find(item => item.time === param.time)?.volume ?? 0; const change = bar.close - bar.open; const pct = bar.open ? change / bar.open * 100 : 0;
  if (state.dif) {
    updateDifLegend(param.time);
  }
  const timeText = state.payload?.meta.intraday
    ? formatTaipeiTime(param.time, true)
    : String(param.time);
  const volumeLabel = state.payload?.meta?.volume_label || "成交量";
  $("ohlcLegend").innerHTML = `<strong>${escapeHtml(timeText)}</strong><span>開 ${formatNumber(bar.open)}</span><span>高 ${formatNumber(bar.high)}</span><span>低 ${formatNumber(bar.low)}</span><span>收 ${formatNumber(bar.close)}</span><span class="${change >= 0 ? "quote-up" : "quote-down"}">${change >= 0 ? "+" : ""}${formatNumber(change)}（${pct >= 0 ? "+" : ""}${pct.toFixed(2)}%）</span><span>${escapeHtml(volumeLabel)} ${formatNumber(volume, volumeLabel.includes("億元") ? 2 : 0)}</span>`;
  for (const [period, item] of volumeMaSeries) {
    const value = param.seriesData.get(item.series)?.value ?? item.values.get(param.time);
    if (Number.isFinite(value)) $('ohlcLegend').insertAdjacentHTML('beforeend', `<span style="color:${item.color}">量MA${period} ${formatNumber(value, volumeLabel.includes('億元') ? 2 : 0)}</span>`);
  }
  const { layout } = currentLayout();
  $("maLegend").innerHTML = layout.mas.filter(ma => ma.visible && state.maSeries.has(ma.period)).map(ma => {
    const series = state.maSeries.get(ma.period);
    const value = param.seriesData.get(series)?.value ?? calculateMa(state.payload.bars.filter(item => item.time <= param.time), ma.period).at(-1)?.value;
    return Number.isFinite(value) ? `<span><i style="background:${ma.color}"></i><strong>MA${ma.period}</strong> ${formatNumber(value)}</span>` : "";
  }).join("");
}

function applyVisibleRange() {
  const bars = state.payload?.bars || []; if (!bars.length) return;
  const visible = bars.filter(bar => {
    if (!state.payload.meta.intraday) return bar.time >= state.payload.meta.display_start_date && bar.time <= state.payload.meta.display_end_date;
    const start = Date.parse(`${state.payload.meta.display_start_date}+08:00`) / 1000;
    const end = Date.parse(`${state.payload.meta.display_end_date}+08:00`) / 1000;
    return Number(bar.time) >= start && Number(bar.time) <= end;
  });
  if (visible.length) state.chart.timeScale().setVisibleRange({ from: visible[0].time, to: visible[visible.length - 1].time }); else state.chart.timeScale().fitContent();
}

function volumeMaSettings() {
  const saved = readStorage();
  return { visible: saved.volumeMaVisible !== false, mas: saved.volumeMas ?? structuredClone(DEFAULT_VOLUME_MAS) };
}
function renderVolumeMas() {
  const settings = volumeMaSettings();
  $('volumeMaVisible').checked = settings.visible;
  $('volumeMaList').innerHTML = settings.mas.map(ma => `<div class="setting-item ma-setting-item"><label><input class="form-check-input volume-ma-visible" type="checkbox" data-period="${ma.period}" ${ma.visible ? 'checked' : ''}><span class="setting-swatch" style="background:${ma.color}"></span><strong>MA${ma.period}</strong></label>${maStyleControls(ma)}<button type="button" class="setting-delete volume-ma-delete" data-period="${ma.period}" aria-label="刪除 MA${ma.period}"><i class="bi bi-trash3"></i></button></div>`).join('');
  if (state.chart) for (const item of volumeMaSeries.values()) state.chart.removeSeries(item.series);
  volumeMaSeries.clear();
  if (!state.chart || !state.volume || !state.payload || !settings.visible) return;
  for (const ma of settings.mas.filter(item => item.visible)) {
    const data = calculateMa(state.payload.bars, ma.period, 'volume');
    const series = state.chart.addSeries(LightweightCharts.LineSeries, {color: maStroke(ma), lineWidth: maWidth(ma), priceFormat: {type: 'volume'}, priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false}, 1);
    series.setData(data);
    volumeMaSeries.set(ma.period, {series, color: ma.color, values: new Map(data.map(p => [p.time, p.value]))});
  }
}
function saveVolumeMas(settings) {
  const saved = readStorage(); saved.volumeMas = settings.mas; saved.volumeMaVisible = settings.visible; writeStorage(saved);
  const range = state.chart?.timeScale().getVisibleLogicalRange();
  renderVolumeMas();
  if (range) state.chart.timeScale().setVisibleLogicalRange(range);
  updateLatestLegend();
}
$('volumeMaVisible').addEventListener('change', () => { const settings = volumeMaSettings(); settings.visible = $('volumeMaVisible').checked; saveVolumeMas(settings); });
$('volumeMaForm').addEventListener('submit', event => {
  event.preventDefault(); const period = Number($('volumeMaPeriod').value);
  if (!Number.isInteger(period) || period < 2 || period > 500) return;
  const settings = volumeMaSettings(); const previous = settings.mas.find(ma=>ma.period===period); settings.mas = settings.mas.filter(ma => ma.period !== period);
  settings.mas.push({...previous, period, color: $('volumeMaColor').value, visible: true}); settings.mas.sort((a,b) => a.period-b.period); saveVolumeMas(settings);
});
$('volumeMaList').addEventListener('change', event => {
  if (event.target.matches('.ma-style')) { const settings=volumeMaSettings(); const ma=settings.mas.find(m=>m.period===Number(event.target.dataset.period)); if(ma && event.target.value!=='' && event.target.checkValidity()){ ma[event.target.dataset.field]=Number(event.target.value); saveVolumeMas(settings); } return; } if (!event.target.matches('.volume-ma-visible')) return;
  const settings = volumeMaSettings(); const ma = settings.mas.find(ma => ma.period === Number(event.target.dataset.period)); if (ma) ma.visible = event.target.checked; saveVolumeMas(settings);
});
$('volumeMaList').addEventListener('click', event => {
  const button = event.target.closest('.volume-ma-delete'); if (!button) return;
  const settings = volumeMaSettings(); settings.mas = settings.mas.filter(ma => ma.period !== Number(button.dataset.period)); saveVolumeMas(settings);
});
$('resetVolumeMaBtn').addEventListener('click', () => saveVolumeMas({visible: true, mas: structuredClone(DEFAULT_VOLUME_MAS)}));

function renderMas() {
  if (!state.chart || !state.payload) return;
  for (const series of state.maSeries.values()) state.chart.removeSeries(series);
  state.maSeries.clear(); const { layout } = currentLayout();
  for (const ma of layout.mas) {
    if (!ma.visible) continue;
    const maData = calculateMa(state.payload.bars, ma.period);
    const series = state.chart.addSeries(LightweightCharts.LineSeries, { color: maStroke(ma), lineWidth: maWidth(ma), title: "", priceLineVisible: false, lastValueVisible: false, crosshairMarkerVisible: false });
    series.setData(maData);
    series.applyOptions({ title: "", priceLineVisible: false, lastValueVisible: false });
    state.maSeries.set(ma.period, series);
  }
  $("maList").innerHTML = layout.mas.map(ma => `<div class="setting-item ma-setting-item"><label><input class="form-check-input ma-visible" type="checkbox" data-period="${ma.period}" ${ma.visible ? "checked" : ""}><span class="setting-swatch" style="background:${ma.color}"></span><strong>MA${ma.period}</strong></label>${maStyleControls(ma)}<div class="ma-item-actions"><button class="setting-add-line ma-add-line" data-period="${ma.period}" title="將最右側 K 棒的 MA${ma.period} 新增為水平點位" ${ma.visible ? "" : "disabled"}><i class="bi bi-plus-lg"></i></button><button class="setting-delete ma-delete" data-period="${ma.period}" title="刪除"><i class="bi bi-trash3"></i></button></div></div>`).join("");
  updateLatestLegend();
}

function updateLatestLegend() {
  const last = state.payload?.bars?.at(-1);
  if (!last || !state.candle) return;
  const seriesData = new Map([[state.candle, last], [state.volume, { value: last.volume }]]);
  for (const [period, series] of state.maSeries) {
    const point = calculateMa(state.payload.bars, period).at(-1);
    if (point) seriesData.set(series, point);
  }
  if (state.dif) {
    const point = calculateDif(state.payload.bars).at(-1);
    if (point) seriesData.set(state.dif, point);
  }
  updateLegend({ time: last.time, seriesData });
}

function setSettingsCollapsed(collapsed, persist = true) {
  state.settingsCollapsed = collapsed;
  $("klinePanel").classList.toggle("settings-collapsed", collapsed);
  const button = $("settingsToggleBtn");
  button.title = collapsed ? "展開右側設定" : "收合右側設定";
  button.querySelector("i").className = `bi ${collapsed ? "bi-layout-sidebar" : "bi-layout-sidebar-inset-reverse"}`;
  if (persist) { const saved = readStorage(); saved.settingsCollapsed = collapsed; writeStorage(saved); }
  setTimeout(() => state.chart?.resize($("klineChart").clientWidth, $("klineChart").clientHeight), 80);
}

async function downloadChartScreenshot(saveDaily = false) {
  if (!state.chart || !state.payload) return showAlert("目前沒有可下載的 K 線圖");
  try {
    // addTopLayer=true：將自訂垂直線等 primitives 一併輸出；截圖不保留滑鼠十字線。
    const chartCanvas = state.chart.takeScreenshot(true, false);
    const includeMacd = Boolean(state.dif);
    const headerHeight = includeMacd ? 96 : 74;
    const canvas = document.createElement("canvas");
    const includeLevelLabels = (state.levelLabels?.items.length ?? 0) > 0;
    const railWidth = includeLevelLabels ? Math.round($("klineLevelLabels").clientWidth * chartCanvas.width / $("klineChart").clientWidth) : 0;
    canvas.width = chartCanvas.width + railWidth; canvas.height = chartCanvas.height + headerHeight;
    const context = canvas.getContext("2d");
    context.fillStyle = "#ffffff"; context.fillRect(0, 0, canvas.width, canvas.height);
    context.fillStyle = "#162033"; context.font = '700 15px Inter, "Microsoft JhengHei", sans-serif';
    context.fillText($("chartTitle").textContent, 14, 22);
    context.fillStyle = "#526178"; context.font = '12px Inter, "Microsoft JhengHei", sans-serif';
    context.fillText($("ohlcLegend").innerText.replace(/\s+/g, "  "), 14, 43);
    let x = 14;
    for (const item of $("maLegend").querySelectorAll("span")) {
      const text = item.innerText.replace(/\s+/g, " ");
      context.fillStyle = item.querySelector("i")?.style.background || "#64748b";
      context.beginPath(); context.arc(x + 4, 60, 4, 0, Math.PI * 2); context.fill();
      context.fillStyle = "#344258"; context.fillText(text, x + 13, 64);
      x += context.measureText(text).width + 32;
    }
    if (includeMacd) {
      context.fillStyle = "#344258";
      context.fillText($("macdLegend").textContent, 14, 86);
    }
    context.drawImage(chartCanvas, 0, headerHeight);
    if (includeLevelLabels) state.levelLabels?.drawScreenshot(context, chartCanvas.width, headerHeight, chartCanvas.width / $("klineChart").clientWidth);
    const link = document.createElement("a");
    const meta = state.payload.meta;
    if (saveDaily === true) {
      const day = meta.display_end_date.slice(0, 10);
      const chart = meta.market_key + "-" + meta.interval_key;
      const last = state.payload.bars.at(-1)?.time;
      const lastDay = typeof last === "number" ? new Date((last + 28800) * 1000).toISOString().slice(0,10) : last;
      if (!["tx_full-day","taiex-day","taiex-1m"].includes(chart) || lastDay !== day ||
          day !== $("endDate").value.slice(0,10) || meta.market_key !== $("market").value ||
          meta.interval_key !== $("interval").value || (meta.intraday && meta.display_start_date.slice(0,10) !== day))
        throw new Error("請重新整理並確認日報市場、週期及末根日期");
      const body = await new Promise(resolve => canvas.toBlob(resolve, "image/png"));
      const res = await fetch("/api/daily-center/chart?" + new URLSearchParams({day, chart}), {
        method:"POST", headers:{"X-Daily-Action":"chart","Content-Type":"image/png"}, body
      });
      const result = await res.json();
      if (!res.ok) throw new Error(result.detail);
      return showAlert(day + " 已儲存 " + result.file, "success");
    }
    link.download = `${meta.market_name}_${meta.interval_name}_${meta.display_start_date}_${meta.display_end_date}.png`.replace(/[\\/:*?"<>|\s]+/g, "_");
    link.href = canvas.toDataURL("image/png");
    link.click();
    showAlert("K 線截圖已下載。", "success");
  } catch (error) { showAlert(`截圖下載失敗：${error.message}`); }
}

function rightmostVisibleMaPoint(period) {
  const bars = state.payload?.bars || [];
  if (!bars.length || !state.chart) return null;
  const range = state.chart.timeScale().getVisibleLogicalRange();
  const rightIndex = Math.min(bars.length - 1, Math.max(0, Math.floor(range?.to ?? bars.length - 1)));
  if (rightIndex < period - 1) return null;
  let sum = 0;
  for (let index = rightIndex - period + 1; index <= rightIndex; index += 1) sum += Number(bars[index].close);
  return { time: bars[rightIndex].time, value: sum / period };
}

function addMaAsPriceLine(period) {
  const { layout } = currentLayout();
  const ma = layout.mas.find(item => item.period === period);
  if (!ma?.visible) return showAlert(`請先開啟 MA${period} 均線`);
  const point = rightmostVisibleMaPoint(period);
  if (!point) return showAlert(`最右側 K 棒之前的資料不足，無法計算 MA${period}`);
  layout.lines.unshift({
    id: `${Date.now()}-${Math.random().toString(16).slice(2)}`,
    price: Math.round(point.value),
    name: `MA${period}（${point.time}）`,
    color: ma.color,
    style: 2,
    width: 2,
    visible: true,
  });
  saveLayout(layout); renderPriceLines(); hideAlert();
  const latestItem = $("lineList").firstElementChild;
  latestItem?.classList.add("setting-item-added");
  latestItem?.scrollIntoView({ behavior: "smooth", block: "nearest" });
}

function renderPriceLines() {
  if (!state.chart || !state.payload) return;
  for (const line of state.priceLines.values()) state.candle.removePriceLine(line);
  state.priceLines.clear(); const { layout } = currentLayout();
  for (const item of layout.lines) {
    if (!item.visible) continue;
    const line = state.candle.createPriceLine({ price: item.price, color: item.color, lineWidth: Number(item.width || 2), lineStyle: Number(item.style), axisLabelVisible: false, title: "" });
    state.priceLines.set(item.id, line);
  }
  state.levelLabels?.setItems(layout.lines.filter(item => item.visible).map(item => ({ price: item.price, name: item.name || "點位", color: item.color })));
  $("lineList").innerHTML = layout.lines.map(item => `<div class="setting-item ${item.visible ? "" : "setting-item-muted"}"><label class="setting-visibility" title="${item.visible ? "隱藏" : "顯示"}這條水平線"><input class="form-check-input line-visible" type="checkbox" data-id="${escapeHtml(item.id)}" ${item.visible ? "checked" : ""}></label><div><span class="setting-swatch" style="background:${item.color}"></span><span class="setting-item-copy"><strong>${escapeHtml(item.name || "點位")}</strong><small>${formatNumber(item.price)} · ${Number(item.width || 2)}px · ${lineStyleName(item.style)}</small></span></div><div class="setting-item-actions"><button class="setting-edit line-edit" data-id="${escapeHtml(item.id)}" title="編輯"><i class="bi bi-pencil"></i></button><button class="setting-delete line-delete" data-id="${escapeHtml(item.id)}" title="刪除"><i class="bi bi-trash3"></i></button></div></div>`).join("") || `<div class="setting-empty">尚未加入水平點位</div>`;
}

function resetLineEditor() {
  state.editingLineId = null; $("lineForm").reset(); applyDrawSettings("horizontal");
  $("lineSubmitText").textContent = "加入點位"; $("cancelLineEditBtn").classList.add("d-none");
}

function editPriceLine(id) {
  const { layout } = currentLayout(); const item = layout.lines.find(line => line.id === id); if (!item) return;
  state.editingLineId = id; $("linePrice").value = item.price; $("lineName").value = item.name || ""; $("lineColor").value = item.color; $("lineStyle").value = String(item.style); $("lineWidth").value = String(item.width || 2);
  $("lineSubmitText").textContent = "儲存變更"; $("cancelLineEditBtn").classList.remove("d-none"); $("linePrice").focus();
}

function sortPriceLines() {
  const { layout } = currentLayout();
  const direction = state.nextLineSortDirection;
  layout.lines.sort((a, b) => direction === "asc" ? Number(a.price) - Number(b.price) : Number(b.price) - Number(a.price));
  state.nextLineSortDirection = direction === "asc" ? "desc" : "asc";
  const button = $("sortLinesBtn");
  const nextDescending = state.nextLineSortDirection === "desc";
  button.title = nextDescending ? "依點位由高到低排序" : "依點位由低到高排序";
  button.querySelector("i").className = nextDescending ? "bi bi-sort-numeric-down-alt" : "bi bi-sort-numeric-up";
  saveLayout(layout); renderPriceLines();
}

function utcDate(dateText) { const [year, month, day] = dateText.split("-").map(Number); return new Date(Date.UTC(year, month - 1, day)); }
function weekKey(dateText) { const date = utcDate(dateText); const day = date.getUTCDay() || 7; date.setUTCDate(date.getUTCDate() + 4 - day); const yearStart = new Date(Date.UTC(date.getUTCFullYear(), 0, 1)); return `${date.getUTCFullYear()}-${String(Math.ceil((((date - yearStart) / 86400000) + 1) / 7)).padStart(2, "0")}`; }
function barDateText(time) {
  if (typeof time === "number") return new Date(time * 1000).toLocaleDateString("sv-SE", { timeZone: "Asia/Taipei" });
  return String(time).slice(0, 10);
}
function resolveVerticalTime(requestedDate) {
  const bars = state.payload?.bars || []; const interval = $("interval").value;
  if (state.payload?.meta.intraday) return bars.find(bar => barDateText(bar.time) === requestedDate)?.time || null;
  if (interval === "day") return bars.find(bar => bar.time === requestedDate)?.time || null;
  if (interval === "week") { const key = weekKey(requestedDate); return bars.find(bar => weekKey(bar.time) === key)?.time || null; }
  if (interval === "month") { const month = requestedDate.slice(0, 7); return bars.find(bar => bar.time.slice(0, 7) === month)?.time || null; }
  const year = requestedDate.slice(0, 4); return bars.find(bar => bar.time.slice(0, 4) === year)?.time || null;
}

function chartTimeKey(time) { return typeof time === "object" ? JSON.stringify(time) : String(time); }

function resolveVerticalItemTime(item) {
  const bars = state.payload?.bars || [];
  if (item.exactTime !== undefined && item.exactTime !== null) {
    const exactKey = chartTimeKey(item.exactTime);
    const exact = bars.find(bar => chartTimeKey(bar.time) === exactKey);
    if (exact) return exact.time;
  }
  return resolveVerticalTime(item.requestedDate);
}

function clearVerticalPrimitives() {
  for (const { series, primitive } of state.verticalPrimitives) series?.detachPrimitive(primitive);
  state.verticalPrimitives = [];
}

let extraOwner = null, extraPrimitive = null, pendingPoint = null;
let extraPreview = null, extraDrag = null, extraRepaint = null, extraSelection = null;
function clearExtraSelection(){extraSelection=null;repaintExtras();}
function selectedExtraIndex(items){
  if(!extraSelection || extraSelection.key!==layoutKey())return -1;
  const i=extraSelection.index;
  return items[i] && items[i].visible!==false && JSON.stringify(items[i])===extraSelection.snapshot?i:-1;
}
function selectExtra(index,item){extraSelection={index,key:layoutKey(),snapshot:JSON.stringify(item)};repaintExtras();}
function finishExtraShape(){pendingPoint=null;extraPreview=null;$('drawModeHint').textContent=state.drawMode==='text'?'請點擊主圖文字位置':'請點擊主圖第一個位置';repaintExtras();}
function repaintExtras(){ extraRepaint?.(); }
function extraStyle(kind,a,b){return {kind,a,b,color:$('extraColor').value,width:Number($('extraWidth').value),size:Number($('extraSize').value),visible:true};}
function extraXY(p){return [state.chart.timeScale().timeToCoordinate(p.time),state.candle.priceToCoordinate(p.price)];}
function extraPointer(e){
  if(textEditor || !state.chart || !state.candle)return null;
  const host=$('klineChart'), r=host.getBoundingClientRect();
  const x=e.clientX-r.left,y=e.clientY-r.top;
  if(x<0 || y<0 || x>=state.chart.timeScale().width() || y>=state.chart.panes()[0].getHeight())return null;
  return {x,y};
}
function extraPointAt(p){
  const bar=nearestBarFromClick({point:p}); const price=state.candle.coordinateToPrice(p.y);
  return bar && Number.isFinite(price)?{time:bar.time,price}:null;
}
function extraDistance(p,a,b){const dx=b[0]-a[0],dy=b[1]-a[1];const t=Math.max(0,Math.min(1,((p.x-a[0])*dx+(p.y-a[1])*dy)/(dx*dx+dy*dy||1)));return Math.hypot(p.x-a[0]-t*dx,p.y-a[1]-t*dy);}
function extraHit(p,item){
  if(item.visible===false)return false;
  const a=extraXY(item.a);if(a.some(v=>v===null))return false;
  const tol=Math.max(7,(item.width||2)+4);
  if(item.kind==='text'){const ctx=document.createElement('canvas').getContext('2d');ctx.font=`${item.size||16}px sans-serif`;return p.x>=a[0]-tol && p.x<=a[0]+ctx.measureText(item.text).width+tol && Math.abs(p.y-a[1])<=(item.size||16)/2+tol;}
  const b=extraXY(item.b);if(b.some(v=>v===null))return false;
  if(item.kind==='rect'){const c=[a[0],b[1]],d=[b[0],a[1]];return [[a,c],[c,b],[b,d],[d,a]].some(([u,v])=>extraDistance(p,u,v)<=tol);}
  return extraDistance(p,a,b)<=tol;
}
function extraHandles(item){
  const [x,y]=extraXY(item.a);if(x===null||y===null)return [];
  if(item.kind==='text'){const h=item.size||16;const ctx=document.createElement('canvas').getContext('2d');ctx.font=`${h}px sans-serif`;return [{x:x+ctx.measureText(item.text).width+4,y:y+h/2+4,kind:'size',cursor:'nwse-resize'}];}
  const [u,v]=extraXY(item.b);if(u===null||v===null)return [];
  if(item.kind!=='rect')return [{x,y,ax:0,ay:0,cursor:'move'},{x:u,y:v,ax:1,ay:1,cursor:'move'}];
  return [0,1,2].flatMap(i=>[0,1,2].filter(j=>i!==1||j!==1).map(j=>({x:[x,(x+u)/2,u][i],y:[y,(y+v)/2,v][j],ax:i===1?null:i/2,ay:j===1?null:j/2,cursor:i===1?'ns-resize':j===1?'ew-resize':((u-x)*(v-y)>=0)===(i===j)?'nwse-resize':'nesw-resize'})));
}
function extraHandleAt(p,item){return item&&extraHandles(item).find(h=>Math.hypot(p.x-h.x,p.y-h.y)<=8);}
function extraCursor(host,cursor){host.dataset.extraCursor=cursor||'';}
function cancelExtraDrag(){if(!extraDrag)return;const id=extraDrag.id;extraDrag=null;const host=$('klineChart');if(host.hasPointerCapture(id))host.releasePointerCapture(id);host.classList.remove('extra-dragging');extraCursor(host,'');repaintExtras();}
function installExtraPointer(){
  const host=$('klineChart');let suppressClick=false;
  host.addEventListener('pointerdown',e=>{
    suppressClick=false;if(e.button!==0 || state.drawMode || !state.chart)return;
    const p=extraPointer(e);if(!p)return;
    const {layout}=currentLayout();const items=layout.extras||[], selected=selectedExtraIndex(items), handle=extraHandleAt(p,items[selected]);const index=handle?selected:items.findIndex(item=>extraHit(p,item));if(index<0){clearExtraSelection();return;}
    const item=layout.extras[index];selectExtra(index,item);const scale=state.chart.timeScale();
    const anchors=[item.a,item.b].filter(Boolean).map(a=>({logical:scale.coordinateToLogical(scale.timeToCoordinate(a.time)),y:state.candle.priceToCoordinate(a.price)}));
    if(anchors.some(a=>!Number.isFinite(a.logical)||!Number.isFinite(a.y)))return;
    extraDrag={id:e.pointerId,index,layout,item:structuredClone(item),anchors,handle,original:structuredClone(item),start:p,logical:scale.coordinateToLogical(p.x),key:layoutKey()};
    suppressClick=true;host.setPointerCapture(e.pointerId);host.classList.add('extra-dragging');extraCursor(host,handle?.cursor);e.preventDefault();e.stopImmediatePropagation();
  },true);
  host.addEventListener('pointermove',e=>{
    const p=extraPointer(e);
    if(extraDrag){if(e.pointerId!==extraDrag.id)return;e.preventDefault();e.stopImmediatePropagation();if(!p)return;
      const d=extraDrag, bars=state.payload.bars, scale=state.chart.timeScale();
      if(d.handle){
        const h=d.handle, dx=p.x-d.start.x, dy=p.y-d.start.y;
        if(h.kind==='size'){const old=d.original.size||16;const w=Math.max(1,h.x-extraXY(d.original.a)[0]-4);d.item.size=Math.max(8,Math.min(96,Math.round(old*(1+(dx*w+dy*old/2)/(w*w+old*old/4)))));}
        else {const points=[structuredClone(d.original.a),structuredClone(d.original.b)];if(h.ax!==null){const a=d.anchors[h.ax];const n=Math.max(0,Math.min(bars.length-1,Math.round(a.logical+scale.coordinateToLogical(p.x)-d.logical)));points[h.ax].time=bars[n].time;}if(h.ay!==null){const price=state.candle.coordinateToPrice(d.anchors[h.ay].y+dy);if(!Number.isFinite(price))return;points[h.ay].price=price;}[d.item.a,d.item.b]=points;}
        repaintExtras();return;
      }
      const delta=Math.round(scale.coordinateToLogical(p.x)-d.logical);
      const shift=Math.max(-Math.min(...d.anchors.map(a=>Math.round(a.logical))),Math.min(bars.length-1-Math.max(...d.anchors.map(a=>Math.round(a.logical))),delta));
      const points=d.anchors.map(a=>({time:bars[Math.round(a.logical)+shift]?.time,price:state.candle.coordinateToPrice(a.y+p.y-d.start.y)}));
      if(points.some(a=>a.time===undefined||!Number.isFinite(a.price)))return;
      d.item.a=points[0];if(points[1])d.item.b=points[1];repaintExtras();return;
    }
    if(pendingPoint && ['segment','arrow','rect'].includes(state.drawMode)){const point=p&&extraPointAt(p);extraPreview=point?extraStyle(state.drawMode,pendingPoint,point):null;repaintExtras();}
    else if(!state.drawMode && p){const items=currentLayout().layout.extras||[];const h=extraHandleAt(p,items[selectedExtraIndex(items)]);extraCursor(host,h?.cursor);host.classList.toggle('extra-hover',!!h||items.some(item=>extraHit(p,item)));}
    else host.classList.remove('extra-hover');
  },true);
  host.addEventListener('pointerup',e=>{if(!extraDrag||e.pointerId!==extraDrag.id)return;e.preventDefault();e.stopImmediatePropagation();const d=extraDrag;if(d.key===layoutKey()){d.layout.extras[d.index]=d.item;saveLayout(d.layout);selectExtra(d.index,d.item);}cancelExtraDrag();renderExtras();},true);
  host.addEventListener('pointercancel',cancelExtraDrag,true);host.addEventListener('lostpointercapture',cancelExtraDrag,true);
  host.addEventListener('pointerleave',()=>{host.classList.remove('extra-hover');if(!extraDrag)extraCursor(host,'');if(extraPreview){extraPreview=null;repaintExtras();}});
  host.addEventListener('dblclick',e=>{if(state.drawMode||textEditor)return;const p=extraPointer(e);if(!p)return;const {layout}=currentLayout();const items=layout.extras||[],index=selectedExtraIndex(items);if(index<0||(!extraHit(p,items[index])&&!extraHandleAt(p,items[index])))return;e.preventDefault();e.stopImmediatePropagation();openExtraStylePopup(index,p);},true);
  host.addEventListener('click',e=>{if(suppressClick){suppressClick=false;e.preventDefault();e.stopImmediatePropagation();}},true);
}

var extraEditing=null;
function resetExtraEditor(){extraEditing=null;$('extraEditForm').classList.add('d-none');}
function editExtraItem(index){
  if(state.drawMode)setDrawMode(state.drawMode);
  const {layout}=currentLayout(),item=layout.extras?.[index];if(!item)return;
  extraEditing={index,key:layoutKey(),snapshot:JSON.stringify(item)};
  const text=item.kind==='text';
  $('extraEditTitle').textContent='編輯'+({text:'文字',segment:'斜線',arrow:'箭頭',rect:'框選'}[item.kind]||'標記');
  $('extraEditText').value=item.text||'';$('extraEditColor').value=item.color||'#facc15';
  $('extraEditWidth').value=item.width||2;$('extraEditSize').value=item.size||16;
  for(const [id,visible] of [['extraEditText',text],['extraEditSize',text],['extraEditWidth',!text]]){
    $(id+'Row').classList.toggle('d-none',!visible);$(id).disabled=!visible;
  }
  $('extraEditText').required=text;
  $('extraEditForm').classList.remove('d-none');selectExtra(index,item);
  $('extraEditForm').scrollIntoView({block:'nearest'});$(text?'extraEditText':'extraEditColor').focus({preventScroll:true});
}
function renderExtras() {
  if (!state.chart || !state.candle) return;
  const {layout}=currentLayout(); const items=layout.extras || [];
  if(extraOwner===state.candle && extraPrimitive) extraOwner.detachPrimitive(extraPrimitive);
  const candle=state.candle, chart=state.chart;
  const view={zOrder:()=> 'top', renderer:()=>({draw(target){target.useMediaCoordinateSpace(({context:ctx})=>{
    const xy=p=>[chart.timeScale().timeToCoordinate(p.time),candle.priceToCoordinate(p.price)];
    const selected=selectedExtraIndex(items);
    for(const [index,item] of [...items.map((item,i)=>extraDrag?.index===i?extraDrag.item:item), ...(extraPreview?[extraPreview]:[])].entries()){if(item.visible===false)continue; const [x,y]=xy(item.a); if(x===null||y===null)continue;
      ctx.save();ctx.strokeStyle=item.color;ctx.fillStyle=item.color;ctx.lineWidth=item.width||2;
      if(item.kind==='text'){ctx.font=`${item.size||16}px sans-serif`;ctx.textBaseline='middle';ctx.fillText(item.text,x,y);}
      else {const [u,v]=xy(item.b);if(u!==null&&v!==null){ctx.beginPath();if(item.kind==='rect'){ctx.strokeRect(x,y,u-x,v-y);}else{ctx.moveTo(x,y);ctx.lineTo(u,v);ctx.stroke();if(item.kind==='arrow'){const a=Math.atan2(v-y,u-x);ctx.beginPath();ctx.moveTo(u,v);ctx.lineTo(u-12*Math.cos(a-.5),v-12*Math.sin(a-.5));ctx.moveTo(u,v);ctx.lineTo(u-12*Math.cos(a+.5),v-12*Math.sin(a+.5));ctx.stroke();}}}}
      if(index===selected){
        ctx.strokeStyle='#2563eb';ctx.fillStyle='#ffffff';ctx.lineWidth=1.5;
        if(item.kind==='text'){const h=item.size||16;ctx.setLineDash([4,3]);ctx.strokeRect(x-4,y-h/2-4,ctx.measureText(item.text).width+8,h+8);ctx.setLineDash([]);}
        for(const {x:ax,y:ay} of extraHandles(item)){ctx.fillRect(ax-4,ay-4,8,8);ctx.strokeRect(ax-4,ay-4,8,8);}
      }
      ctx.restore();
    }
  });}})};
  extraPrimitive={paneViews:()=>[view],updateAllViews(){},attached({requestUpdate}){extraRepaint=requestUpdate;},detached(){extraRepaint=null;}};extraOwner=candle;candle.attachPrimitive(extraPrimitive);
  $('extraList').innerHTML = items.length ? items.map((item,i)=>{
    const kinds={text:['type','文字'],segment:['slash-lg','斜線'],arrow:['arrow-up-right','箭頭'],rect:['square','框選']};
    const [icon,label]=kinds[item.kind] || ['pencil','標記'];
    const color=/^#[0-9a-f]{6}$/i.test(item.color)?item.color:'#facc15';
    return `<div class="setting-item ${item.visible===false?'setting-item-muted':''}"><div><label class="setting-visibility"><input class="form-check-input" type="checkbox" aria-label="顯示標記" data-index="${i}" ${item.visible!==false?'checked':''}></label><i class="bi bi-${icon} extra-item-icon" style="color:${color}"></i><div class="setting-item-copy"><strong>${escapeHtml(item.text||label)}</strong><small>${label} · ${Number(item.width)||2}px</small></div></div><div class="setting-item-actions"><button type="button" data-edit="${i}" class="setting-edit" title="編輯" aria-label="編輯"><i class="bi bi-pencil"></i></button><button type="button" data-delete="${i}" class="setting-delete" title="刪除" aria-label="刪除"><i class="bi bi-trash"></i></button></div></div>`;
  }).join('') : '<div class="setting-empty">尚未新增自由標記</div>';
}
function renderVerticalLines() {
  if (!state.chart || !state.payload) return;
  renderExtras(); clearVerticalPrimitives(); const { layout } = currentLayout();
  for (const item of layout.verticals) {
    if (!item.visible) continue;
    const resolvedTime = resolveVerticalItemTime(item);
    if (!resolvedTime) continue;
    const renderedItem = { ...item, time: resolvedTime };
    const pricePrimitive = new VerticalLinePrimitive(renderedItem, true);
    const volumePrimitive = new VerticalLinePrimitive(renderedItem, false);
    state.candle.attachPrimitive(pricePrimitive);
    state.verticalPrimitives.push({ series: state.candle, primitive: pricePrimitive });
    if (state.volume) {
      state.volume.attachPrimitive(volumePrimitive);
      state.verticalPrimitives.push({ series: state.volume, primitive: volumePrimitive });
    }
  }
  $("verticalList").innerHTML = layout.verticals.map(item => {
    const resolvedTime = resolveVerticalItemTime(item);
    const detail = resolvedTime && resolvedTime !== item.requestedDate ? `${item.requestedDate} → ${resolvedTime}` : item.requestedDate;
    return `<div class="setting-item ${item.visible ? "" : "setting-item-muted"}"><label class="setting-visibility" title="${item.visible ? "隱藏" : "顯示"}這條垂直線"><input class="form-check-input vertical-visible" type="checkbox" data-id="${escapeHtml(item.id)}" ${item.visible ? "checked" : ""}></label><div><span class="setting-swatch" style="background:${item.color}"></span><span class="setting-item-copy"><strong>${escapeHtml(item.name || "時間")}</strong><small>${escapeHtml(detail)} · ${Number(item.width || 2)}px · ${lineStyleName(item.style)}${resolvedTime ? "" : "（區間內無對應 K 棒）"}</small></span></div><div class="setting-item-actions"><button class="setting-edit vertical-edit" data-id="${escapeHtml(item.id)}" title="編輯"><i class="bi bi-pencil"></i></button><button class="setting-delete vertical-delete" data-id="${escapeHtml(item.id)}" title="刪除"><i class="bi bi-trash3"></i></button></div></div>`;
  }).join("") || `<div class="setting-empty">尚未加入垂直時間</div>`;
}

function resetVerticalEditor() {
  state.editingVerticalId = null; $("verticalForm").reset(); applyDrawSettings("vertical");
  $("verticalDate").value = state.payload?.meta.display_end_date?.slice(0, 10) || ""; $("verticalSubmitText").textContent = "加入時間"; $("cancelVerticalEditBtn").classList.add("d-none");
}

function editVerticalLine(id) {
  const { layout } = currentLayout(); const item = layout.verticals.find(line => line.id === id); if (!item) return;
  state.editingVerticalId = id; $("verticalDate").value = item.requestedDate; $("verticalName").value = item.name || ""; $("verticalColor").value = item.color; $("verticalStyle").value = String(item.style); $("verticalWidth").value = String(item.width || 2);
  $("verticalSubmitText").textContent = "儲存變更"; $("cancelVerticalEditBtn").classList.remove("d-none"); $("verticalDate").focus();
}

function sortVerticalLines() {
  const { layout } = currentLayout();
  const direction = state.nextVerticalSortDirection;
  layout.verticals.sort((a, b) => direction === "asc"
    ? String(a.requestedDate).localeCompare(String(b.requestedDate))
    : String(b.requestedDate).localeCompare(String(a.requestedDate)));
  state.nextVerticalSortDirection = direction === "asc" ? "desc" : "asc";
  const button = $("sortVerticalsBtn");
  const nextAscending = state.nextVerticalSortDirection === "asc";
  button.title = nextAscending ? "依日期由舊到新排序" : "依日期由新到舊排序";
  button.querySelector("i").className = nextAscending ? "bi bi-sort-down" : "bi bi-sort-up";
  saveLayout(layout); renderVerticalLines();
}

function hideDrawModeHint() {
  $("drawModeHint").classList.add("d-none");
}

function setDrawMode(mode) {
  closeTextEditor();
  hideDrawModeHint();
  clearExtraSelection();
  state.drawMode = state.drawMode === mode ? null : mode;
  const active = state.drawMode; pendingPoint=null; extraPreview=null; cancelExtraDrag(); repaintExtras();
  for(const kind of ['text','segment','arrow','rect']) { const b=$('draw-'+kind); b.classList.toggle('active',active===kind); b.setAttribute('aria-pressed',String(active===kind)); }
  $("drawHorizontalBtn").classList.toggle("active", active === "horizontal");
  $("drawVerticalBtn").classList.toggle("active", active === "vertical");
  $("drawHorizontalBtn").setAttribute("aria-pressed", String(active === "horizontal"));
  $("drawVerticalBtn").setAttribute("aria-pressed", String(active === "vertical"));
  $("klineChart").classList.toggle("chart-draw-active", Boolean(active));
  const hint = $("drawModeHint");
  hint.classList.toggle("d-none", !active);
  if (active) hint.innerHTML = active === "horizontal"
    ? '<i class="bi bi-magnet"></i> 水平畫線：吸附最近 K 棒的開／高／低／收'
    : '<i class="bi bi-magnet"></i> 垂直畫線：吸附最近一根 K 棒的時間';
  if (['text','segment','arrow','rect'].includes(active)) hint.textContent=active==='text'?'請點擊主圖文字位置':'請點擊主圖第一個位置';
}

// Inline chart text editor; no native browser dialogs.
let textEditor = null;
function closeTextEditor() {
  if (!textEditor) return;
  const editor = textEditor; textEditor = null;
  editor.remove();
}
function openExtraStylePopup(index,p) {
  const {layout}=currentLayout(), item=layout.extras?.[index]; if(!item)return;
  resetExtraEditor(); closeTextEditor();
  const key=layoutKey(), snapshot=JSON.stringify(item), isText=item.kind==='text';
  const host=$('klineChart'), editor=document.createElement('form');
  editor.className='chart-text-editor'; editor.setAttribute('aria-label','編輯標記樣式');
  const title={text:'文字',segment:'斜線',arrow:'箭頭',rect:'矩形'}[item.kind]||'標記';
  editor.innerHTML=`<div class="chart-text-heading"><i class="bi bi-pencil-square"></i><strong>編輯${title}</strong><button type="button" class="chart-text-close" aria-label="取消"><i class="bi bi-x-lg"></i></button></div>${isText?'<label class="form-label mb-1">文字內容<input name="content" class="form-control" maxlength="120" required></label>':''}<div class="d-flex gap-2 mb-2"><label class="flex-fill">顏色<input name="color" type="color" class="form-control form-control-color w-100"></label><label class="flex-fill">${isText?'字級':'粗細'} (px)<input name="size" type="number" class="form-control" min="${isText?8:1}" max="${isText?96:4}" step="1" required></label></div><div class="chart-text-actions"><button type="button" class="btn btn-sm btn-outline-secondary chart-text-cancel">取消</button><button type="submit" class="btn btn-sm btn-primary">儲存變更</button></div>`;
  const color=editor.elements.namedItem('color'), size=editor.elements.namedItem('size'), content=editor.elements.namedItem('content');
  color.value=item.color||'#facc15'; size.value=isText?(item.size||16):(item.width||2); if(content)content.value=item.text||'';
  host.appendChild(editor); textEditor=editor;
  editor.style.left=`${Math.max(4,Math.min(host.clientWidth-editor.offsetWidth-4,p.x+8))}px`;
  editor.style.top=`${Math.max(4,Math.min(host.clientHeight-editor.offsetHeight-4,p.y+8))}px`;
  for(const button of editor.querySelectorAll('.chart-text-close,.chart-text-cancel'))button.addEventListener('click',closeTextEditor);
  for(const type of ['pointerdown','pointerup','click','dblclick','wheel','mousedown','mouseup','touchstart','touchmove'])editor.addEventListener(type,e=>e.stopPropagation());
  editor.addEventListener('keydown',e=>{e.stopPropagation();if(e.key==='Escape'){e.preventDefault();closeTextEditor();}});
  editor.addEventListener('submit',e=>{e.preventDefault();e.stopPropagation();if(content&&!content.value.trim()){content.focus();return;}const {layout:latest}=currentLayout(),target=latest.extras?.[index];if(key!==layoutKey()||!target||JSON.stringify(target)!==snapshot){closeTextEditor();return;}target.color=color.value;if(isText){target.text=content.value.trim();target.size=Number(size.value);}else target.width=Number(size.value);saveLayout(latest);closeTextEditor();selectExtra(index,target);renderExtras();});
  (content||size).focus({preventScroll:true});
}
function openTextEditor(item, onSave, editing = false) {
  closeTextEditor();
  const host = $('klineChart');
  const editor = document.createElement('form');
  editor.className = 'chart-text-editor';
  editor.setAttribute('aria-label', editing ? '編輯圖表文字' : '新增圖表文字');
  editor.innerHTML = `<div class="chart-text-heading"><i class="bi bi-type"></i><strong>${editing?'編輯文字':'新增文字'}</strong><button type="button" class="chart-text-close" aria-label="取消"><i class="bi bi-x-lg"></i></button></div><input type="text" class="form-control" maxlength="120" required placeholder="輸入標記文字" aria-label="標記文字"><div class="chart-text-actions"><small>Enter 確定 · Esc 取消</small><button type="button" class="btn btn-sm btn-outline-secondary chart-text-cancel">取消</button><button type="submit" class="btn btn-sm btn-primary">確定</button></div>`;
  const input = editor.querySelector('input');
  input.value = item.text || '';
  input.style.color = item.color;
  input.style.fontSize = `${item.size || 16}px`;
  host.appendChild(editor); textEditor = editor;
  const [x,y] = extraXY(item.a);
  const maxX = Math.max(4, host.clientWidth - editor.offsetWidth - 4);
  const maxY = Math.max(4, host.clientHeight - editor.offsetHeight - 4);
  editor.style.left = `${Math.max(4,Math.min(maxX,Number.isFinite(x)?x+8:12))}px`;
  editor.style.top = `${Math.max(4,Math.min(maxY,Number.isFinite(y)?y+8:12))}px`;
  const cancel = () => closeTextEditor();
  editor.querySelector('.chart-text-close').addEventListener('click',cancel);
  editor.querySelector('.chart-text-cancel').addEventListener('click',cancel);
  for (const type of ['pointerdown','pointerup','click','dblclick','wheel','mousedown','mouseup','touchstart','touchmove']) editor.addEventListener(type,e=>e.stopPropagation());
  editor.addEventListener('keydown',e=>{e.stopPropagation();if(e.key==='Escape'){e.preventDefault();cancel();}});
  editor.addEventListener('submit',e=>{e.preventDefault();e.stopPropagation();const value=input.value.trim();if(!value){input.focus();return;}closeTextEditor();onSave(value);});
  input.focus({preventScroll:true}); if(editing)input.select();
}

function handleExtraClick(param,bar) {
  if(param.paneIndex!==undefined && param.paneIndex!==0)return;
  const price=state.candle.coordinateToPrice(param.point.y); if(price===null||!Number.isFinite(price))return;
  const kind=state.drawMode, point={time:bar.time,price};
  const {layout}=currentLayout();layout.extras ||= [];
  const item={kind,a:point,color:$('extraColor').value,width:Number($('extraWidth').value),size:Number($('extraSize').value),visible:true};
  if(kind==='text'){
    const key=layoutKey(); finishExtraShape();
    openTextEditor(item,value=>{if(key!==layoutKey())return;const {layout:latest}=currentLayout();latest.extras ||= [];latest.extras.unshift({...item,text:value});saveLayout(latest);renderExtras();});return;
  }
  else {if(!pendingPoint){pendingPoint=point;extraPreview=extraStyle(kind,point,point);repaintExtras();$('drawModeHint').textContent='請點擊第二個位置';return;}item.a=pendingPoint;item.b=point;}
  layout.extras.unshift(item);saveLayout(layout);finishExtraShape();renderExtras();
}
function nearestBarFromClick(param) {
  const bars = state.payload?.bars || [];
  if (!bars.length) return null;
  if (param?.time !== undefined) {
    const key = chartTimeKey(param.time);
    const exact = bars.find(bar => chartTimeKey(bar.time) === key);
    if (exact) return exact;
  }
  const logical = state.chart?.timeScale().coordinateToLogical(param?.point?.x);
  if (!Number.isFinite(logical)) return null;
  return bars[Math.max(0, Math.min(bars.length - 1, Math.round(logical)))] || null;
}

function highlightLatestItem(listId) {
  const item = $(listId).firstElementChild;
  item?.classList.add("setting-item-added");
  item?.scrollIntoView({ behavior: "smooth", block: "nearest" });
}

function handleChartDrawClick(param) {
  if (textEditor || !state.drawMode || !param?.point || !state.candle) return;
  const bar = nearestBarFromClick(param);
  if (!bar) return showAlert("游標附近找不到可吸附的 K 棒");
  if (['text','segment','arrow','rect'].includes(state.drawMode)) return handleExtraClick(param,bar);
  const { layout } = currentLayout();
  const id = `${Date.now()}-${Math.random().toString(16).slice(2)}`;
  if (state.drawMode === "horizontal") {
    const cursorPrice = Number(state.candle.coordinateToPrice(param.point.y));
    if (!Number.isFinite(cursorPrice)) return showAlert("請點擊價格圖表區域");
    const candidates = [["開", Number(bar.open)], ["高", Number(bar.high)], ["低", Number(bar.low)], ["收", Number(bar.close)]].filter(([, value]) => Number.isFinite(value));
    const [label, snappedPrice] = candidates.reduce((best, item) => Math.abs(item[1] - cursorPrice) < Math.abs(best[1] - cursorPrice) ? item : best);
    const settings = formDrawSettings("horizontal");
    rememberDrawSettings("horizontal", settings);
    layout.lines.unshift({ id, price: Math.round(snappedPrice), name: `${label}（${barDateText(bar.time)}）`, visible: true, ...settings });
    saveLayout(layout); renderPriceLines(); highlightLatestItem("lineList");
    showAlert(`水平線已吸附至 ${barDateText(bar.time)} ${label}價 ${formatNumber(snappedPrice)}。`, "success");
    return;
  }
  const settings = formDrawSettings("vertical");
  rememberDrawSettings("vertical", settings);
  layout.verticals.unshift({ id, requestedDate: barDateText(bar.time), exactTime: bar.time, name: "", visible: true, ...settings });
  saveLayout(layout); renderVerticalLines(); highlightLatestItem("verticalList");
  showAlert(`垂直線已吸附至 ${state.payload?.meta.intraday ? formatTaipeiTime(bar.time, true) : barDateText(bar.time)}。`, "success");
}

async function loadChart(success = false) {
  closeTextEditor();
  hideAlert(); setLoading(true); saveSelectors();
  const requestId = ++chartRequestId; const requestedScale = activeScale;
  try {
    const qs = new URLSearchParams({ market: $("market").value, interval: $("interval").value, start_date: $("startDate").value, end_date: $("endDate").value });
    const payload = await requestJson(`/api/kline?${qs}`);
    if (requestId !== chartRequestId || requestedScale !== activeScale) return;
    state.payload = payload;
    for (const id of ['startDate', 'endDate']) {
      $(id).min = payload.meta.source_min_date + (payload.meta.intraday ? 'T00:00' : '');
      $(id).max = payload.meta.source_max_date + (payload.meta.intraday ? 'T23:59' : '');
    }
    $('verticalDate').min = payload.meta.source_min_date; $('verticalDate').max = payload.meta.source_max_date;
    $("startDate").value = payload.meta.display_start_date;
    $("endDate").value = payload.meta.display_end_date;
    resetLineEditor(); resetVerticalEditor(); resetExtraEditor();
    saveSelectors(); createChart(payload); renderDif(); renderMas(); renderPriceLines(); renderVerticalLines(); applyVisibleRange();
    $("sourceBadge").innerHTML = `<i class="bi bi-database-check"></i> ${payload.meta.source_min_date} ～ ${payload.meta.source_max_date}`;
    $("chartTitle").textContent = `${payload.meta.market_name}｜${payload.meta.interval_name}`;
    updateLatestLegend();
    updatePresetControls();
    if (success) showAlert("K 線圖已重新整理。", "success");
  } catch (error) { if (requestId === chartRequestId) showAlert(`讀取失敗：${error.message}`); }
  finally { if (requestId === chartRequestId) setLoading(false); }
}

function setKbarUpdateDisabled(disabled) {
  $("updateKbarBtn").disabled = disabled;
  $("kbarUpdateMenu").classList.toggle("update-menu-disabled", disabled);
  $("updateTaiexKbar").disabled = disabled;
  $("updateFuturesKbar").disabled = disabled;
}

async function pollKbarUpdateStatus() {
  try {
    const status = await requestJson("/api/report-update/status");
    $("kbarUpdateStatus").innerHTML = `<i class="bi ${status.running ? "bi-arrow-repeat spin" : status.step === "failed" ? "bi-exclamation-triangle" : "bi-database-check"}"></i> ${escapeHtml(status.message)}`;
    setKbarUpdateDisabled(status.running);
    if (status.running) {
      if (!state.updatePollTimer) state.updatePollTimer = setInterval(pollKbarUpdateStatus, 1500);
      return;
    }
    if (state.updatePollTimer) { clearInterval(state.updatePollTimer); state.updatePollTimer = null; }
    if (!state.updateStartedHere) return;
    state.updateStartedHere = false;
    if (status.step === "completed") await loadChart(false).then(() => showAlert(`${status.message}，K 線圖已重新載入。`, "success"));
    if (status.step === "failed") showAlert(status.message);
  } catch (error) {
    if (state.updatePollTimer) { clearInterval(state.updatePollTimer); state.updatePollTimer = null; }
    state.updateStartedHere = false; setKbarUpdateDisabled(false);
    showAlert(`無法取得更新狀態：${error.message}`);
  }
}

async function startKbarUpdate() {
  const modules = [
    $("updateTaiexKbar").checked ? "taiex_kbar" : "",
    $("updateFuturesKbar").checked ? "futures_kbar" : "",
  ].filter(Boolean);
  if (!modules.length) { $("kbarUpdateMenu").open = true; return showAlert("請至少選擇一個分 K 更新模組。"); }
  hideAlert(); setKbarUpdateDisabled(true);
  $("kbarUpdateMenu").open = false; saveSelectors();
  try {
    const status = await requestJson("/api/report-update", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ modules }),
    });
    state.updateStartedHere = true;
    $("kbarUpdateStatus").textContent = status.message;
    if (!state.updatePollTimer) state.updatePollTimer = setInterval(pollKbarUpdateStatus, 1500);
    await pollKbarUpdateStatus();
  } catch (error) {
    state.updateStartedHere = false; setKbarUpdateDisabled(false);
    showAlert(`啟動更新失敗：${error.message}`);
  }
}

$("maForm").addEventListener("submit", event => { event.preventDefault(); const period = Number($("maPeriod").value); if (!Number.isInteger(period) || period < 2 || period > 500) return showAlert("均線週期必須是 2～500 的整數"); const { layout } = currentLayout(); const existing = layout.mas.find(ma => ma.period === period); if (existing) { existing.color = $("maColor").value; existing.visible = true; } else layout.mas.push({ period, color: $("maColor").value, visible: true }); layout.mas.sort((a,b) => a.period-b.period); saveLayout(layout); renderMas(); });
$("maList").addEventListener("change", event => { if (event.target.matches(".ma-style")) { const {layout}=currentLayout(); const ma=layout.mas.find(m=>m.period===Number(event.target.dataset.period)); if(ma && event.target.value!=="" && event.target.checkValidity()){ ma[event.target.dataset.field]=Number(event.target.value); saveLayout(layout); const series=state.maSeries.get(ma.period); series?.applyOptions({color:maStroke(ma),lineWidth:maWidth(ma)}); } return; } if (!event.target.matches(".ma-visible")) return; const { layout } = currentLayout(); const ma = layout.mas.find(item => item.period === Number(event.target.dataset.period)); ma.visible = event.target.checked; saveLayout(layout); renderMas(); });
$("maList").addEventListener("click", event => { const addButton = event.target.closest(".ma-add-line"); if (addButton) return addMaAsPriceLine(Number(addButton.dataset.period)); const deleteButton = event.target.closest(".ma-delete"); if (!deleteButton) return; const { layout } = currentLayout(); layout.mas = layout.mas.filter(ma => ma.period !== Number(deleteButton.dataset.period)); saveLayout(layout); renderMas(); });
$("resetMaBtn").addEventListener("click", () => { const { layout } = currentLayout(); layout.mas = structuredClone(DEFAULT_MAS); saveLayout(layout); renderMas(); });
$("lineForm").addEventListener("submit", event => { event.preventDefault(); const rawPrice = Number($("linePrice").value); if (!Number.isFinite(rawPrice) || rawPrice <= 0) return showAlert("請輸入正確的水平點位"); const price = Math.round(rawPrice); const { layout } = currentLayout(); const values = { price, name: $("lineName").value.trim(), ...formDrawSettings("horizontal") }; rememberDrawSettings("horizontal", values); if (state.editingLineId) { const item = layout.lines.find(line => line.id === state.editingLineId); if (item) Object.assign(item, values); } else layout.lines.unshift({ id: `${Date.now()}-${Math.random().toString(16).slice(2)}`, visible: true, ...values }); saveLayout(layout); renderPriceLines(); resetLineEditor(); hideAlert(); });
$("lineList").addEventListener("change", event => { if (!event.target.matches(".line-visible")) return; const { layout } = currentLayout(); const item = layout.lines.find(line => line.id === event.target.dataset.id); if (!item) return; item.visible = event.target.checked; saveLayout(layout); renderPriceLines(); });
$("lineList").addEventListener("click", event => { const editButton = event.target.closest(".line-edit"); if (editButton) return editPriceLine(editButton.dataset.id); const deleteButton = event.target.closest(".line-delete"); if (!deleteButton) return; const { layout } = currentLayout(); layout.lines = layout.lines.filter(line => line.id !== deleteButton.dataset.id); saveLayout(layout); if (state.editingLineId === deleteButton.dataset.id) resetLineEditor(); renderPriceLines(); });
$("cancelLineEditBtn").addEventListener("click", resetLineEditor);
$("sortLinesBtn").addEventListener("click", sortPriceLines);
$("showAllLinesBtn").addEventListener("click", () => { const { layout } = currentLayout(); layout.lines.forEach(line => { line.visible = true; }); saveLayout(layout); renderPriceLines(); });
$("hideAllLinesBtn").addEventListener("click", () => { const { layout } = currentLayout(); layout.lines.forEach(line => { line.visible = false; }); saveLayout(layout); renderPriceLines(); });
$("clearLinesBtn").addEventListener("click", () => { const { layout } = currentLayout(); layout.lines = []; saveLayout(layout); resetLineEditor(); renderPriceLines(); });
$("verticalForm").addEventListener("submit", event => { event.preventDefault(); const requestedDate = $("verticalDate").value; if (!requestedDate) return showAlert("請輸入要標示的日期"); const resolvedTime = resolveVerticalTime(requestedDate); if (!resolvedTime) return showAlert("目前載入區間內找不到對應的 K 棒日期"); const { layout } = currentLayout(); const values = { requestedDate, exactTime: null, name: $("verticalName").value.trim(), ...formDrawSettings("vertical") }; rememberDrawSettings("vertical", values); if (state.editingVerticalId) { const item = layout.verticals.find(line => line.id === state.editingVerticalId); if (item) Object.assign(item, values); } else layout.verticals.unshift({ id: `${Date.now()}-${Math.random().toString(16).slice(2)}`, visible: true, ...values }); saveLayout(layout); renderVerticalLines(); resetVerticalEditor(); hideAlert(); });
$("verticalList").addEventListener("change", event => { if (!event.target.matches(".vertical-visible")) return; const { layout } = currentLayout(); const item = layout.verticals.find(line => line.id === event.target.dataset.id); if (!item) return; item.visible = event.target.checked; saveLayout(layout); renderVerticalLines(); });
$("verticalList").addEventListener("click", event => { const editButton = event.target.closest(".vertical-edit"); if (editButton) return editVerticalLine(editButton.dataset.id); const deleteButton = event.target.closest(".vertical-delete"); if (!deleteButton) return; const { layout } = currentLayout(); layout.verticals = layout.verticals.filter(line => line.id !== deleteButton.dataset.id); saveLayout(layout); if (state.editingVerticalId === deleteButton.dataset.id) resetVerticalEditor(); renderVerticalLines(); });
$("cancelVerticalEditBtn").addEventListener("click", resetVerticalEditor);
$("sortVerticalsBtn").addEventListener("click", sortVerticalLines);
$("showAllVerticalsBtn").addEventListener("click", () => { const { layout } = currentLayout(); layout.verticals.forEach(line => { line.visible = true; }); saveLayout(layout); renderVerticalLines(); });
$("hideAllVerticalsBtn").addEventListener("click", () => { const { layout } = currentLayout(); layout.verticals.forEach(line => { line.visible = false; }); saveLayout(layout); renderVerticalLines(); });
$("clearVerticalsBtn").addEventListener("click", () => { const { layout } = currentLayout(); layout.verticals = []; saveLayout(layout); resetVerticalEditor(); renderVerticalLines(); });
$("refreshBtn").addEventListener("click", () => loadChart(true));
$("market").addEventListener("change", saveSelectors); $("interval").addEventListener("change", saveSelectors);
$("startDate").addEventListener("change", saveSelectors); $("endDate").addEventListener("change", saveSelectors);
$("fitBtn").addEventListener("click", applyVisibleRange);
$("downloadChartBtn").addEventListener("click", downloadChartScreenshot);
$("dailyChartBtn")?.addEventListener("click", () => downloadChartScreenshot(true));
installExtraPointer();
for(const kind of ['text','segment','arrow','rect']) $('draw-'+kind).addEventListener('click',()=>setDrawMode(kind));
$('extraList').addEventListener('change',e=>{if(!e.target.matches('[data-index]'))return;clearExtraSelection();const {layout}=currentLayout();layout.extras[Number(e.target.dataset.index)].visible=e.target.checked;saveLayout(layout);renderExtras();});
$('extraList').addEventListener('click',e=>{
  const b=e.target.closest('button'); if(!b)return;
  if(b.dataset.edit!==undefined)return editExtraItem(Number(b.dataset.edit));
  if(b.dataset.delete===undefined)return;
  resetExtraEditor();clearExtraSelection();const {layout}=currentLayout();layout.extras.splice(Number(b.dataset.delete),1);saveLayout(layout);renderExtras();
});
$('cancelExtraEditBtn').addEventListener('click',resetExtraEditor);
$('extraEditForm').addEventListener('submit',e=>{
  e.preventDefault();if(!extraEditing)return;
  const {layout}=currentLayout(), item=layout.extras?.[extraEditing.index];
  if(extraEditing.key!==layoutKey()||!item||JSON.stringify(item)!==extraEditing.snapshot){resetExtraEditor();return showAlert('標記已變更，請重新選取編輯。');}
  const index=extraEditing.index;
  if(item.kind==='text'){
    const value=$('extraEditText').value.trim();if(!value)return showAlert('請輸入標記文字');
    item.text=value;item.size=Number($('extraEditSize').value);
  }else item.width=Number($('extraEditWidth').value);
  item.color=$('extraEditColor').value;saveLayout(layout);resetExtraEditor();selectExtra(index,item);renderExtras();hideAlert();
});
$("drawHorizontalBtn").addEventListener("click", () => setDrawMode("horizontal"));
$("drawVerticalBtn").addEventListener("click", () => setDrawMode("vertical"));
$("updateTaiexKbar").addEventListener("change", saveSelectors);
$("updateFuturesKbar").addEventListener("change", saveSelectors);
$("updateKbarBtn").addEventListener("click", startKbarUpdate);
$("settingsToggleBtn").addEventListener("click", () => setSettingsCollapsed(!state.settingsCollapsed));
$("expandBtn").addEventListener("click", () => { state.expanded = !state.expanded; $("klinePanel").classList.toggle("panel-expanded", state.expanded); document.body.classList.toggle("panel-open", state.expanded); $("expandBtn").querySelector("i").className = state.expanded ? "bi bi-x-lg" : "bi bi-arrows-fullscreen"; setTimeout(() => state.chart?.resize($("klineChart").clientWidth, $("klineChart").clientHeight), 220); });
// Internal drawing clipboard, scoped to this page session and chart layout.
let extraClipboard = null;
function copyExtraShortcut(event, shortcut) {
  if (textEditor || extraDrag || state.drawMode || !state.chart || !state.candle || !state.payload || event.shiftKey || event.target?.closest?.('input,textarea,select,[contenteditable]:not([contenteditable="false"])')) return;
  const {layout} = currentLayout();
  const items = layout.extras || [];
  const index = selectedExtraIndex(items);
  const key = extraHistoryKey();
  if (shortcut === 'c' || shortcut === 'x' || shortcut === 'd') {
    if (index < 0) return;
    event.preventDefault();
    if (event.repeat) return;
    if (shortcut !== 'd') {
      extraClipboard = {key, item: structuredClone(items[index]), count: 0};
      if (shortcut === 'x') {
        resetExtraEditor(); items.splice(index, 1); clearExtraSelection(); saveLayout(layout); renderExtras();
      }
      return;
    }
  } else if (!extraClipboard || extraClipboard.key !== key) return;
  event.preventDefault();
  if (event.repeat) return;
  const source = shortcut === 'd' ? items[index] : extraClipboard.item;
  const count = shortcut === 'd' ? 1 : extraClipboard.count + 1;
  const item = structuredClone(source);
  const bars = state.payload.bars || [], scale = state.chart.timeScale();
  const anchors = [item.a, item.b].filter(Boolean);
  const indices = anchors.map(a => bars.findIndex(b => chartTimeKey(b.time) === chartTimeKey(a.time)));
  if (!anchors.length || indices.some(i => i < 0)) return;
  const x = scale.timeToCoordinate(anchors[0].time);
  const logical = x === null ? null : scale.coordinateToLogical(x + 18 * count);
  const desired = Number.isFinite(logical) ? Math.max(1, Math.round(logical - indices[0])) : count;
  const shift = Math.min(desired, bars.length - 1 - Math.max(...indices));
  const prices = anchors.map(a => {
    const y = state.candle.priceToCoordinate(a.price);
    return y === null ? null : state.candle.coordinateToPrice(y + 18 * count);
  });
  if (prices.some(p => !Number.isFinite(p))) return;
  anchors.forEach((a,i) => { a.time = bars[indices[i]+shift].time; a.price = prices[i]; });
  resetExtraEditor();
  layout.extras ||= []; layout.extras.unshift(item);
  saveLayout(layout); selectExtra(0,item); renderExtras();
  if (shortcut === 'v') extraClipboard.count = count;
}

document.addEventListener("keydown", event => {
  if(event.isComposing || event.defaultPrevented)return;
  const shortcut = event.key.toLowerCase();
  if ((event.ctrlKey || event.metaKey) && !event.altKey && ['c','v','x','d'].includes(shortcut)) {
    copyExtraShortcut(event, shortcut); return;
  }
  if ((event.ctrlKey || event.metaKey) && !event.altKey && (shortcut === 'z' || shortcut === 'y')) {
    if (textEditor || event.target?.closest?.('input,textarea,select,[contenteditable]:not([contenteditable="false"])')) return;
    event.preventDefault();
    replayExtraHistory(shortcut === 'y' || event.shiftKey);
    return;
  }
  if(event.key==='Delete'||event.key==='Backspace'){
    if(textEditor || state.drawMode || event.ctrlKey || event.metaKey || event.altKey || event.target?.closest?.('input,textarea,select,[contenteditable]:not([contenteditable="false"])'))return;
    const {layout}=currentLayout();const index=selectedExtraIndex(layout.extras||[]);
    if(index<0)return;
    event.preventDefault();cancelExtraDrag();layout.extras.splice(index,1);clearExtraSelection();saveLayout(layout);renderExtras();return;
  }
  if(event.key!=="Escape")return;
  if(textEditor){closeTextEditor();return;}
  if(extraDrag){cancelExtraDrag();return;}
  if(state.drawMode)setDrawMode(state.drawMode);
  else if(extraSelection)clearExtraSelection();
  else if(state.expanded)$("expandBtn").click();
});

function selectSettingsTab(selected) {
  for (const [name, tab, panel] of [['subplot', 'subplotTab', 'subplotSettings'], ['annotation', 'annotationTab', 'annotationSettings']]) {
    $(tab).setAttribute('aria-selected', String(name === selected));
    $(panel).hidden = name !== selected;
  }
  const saved = readStorage(); saved.settingsTab = selected; writeStorage(saved);
}
function restoreSettingSections() {
  const sections = readStorage().settingSections || {};
  for (const element of document.querySelectorAll('[data-setting-section]')) element.open = Boolean(sections[element.dataset.settingSection]);
}
for (const element of document.querySelectorAll('[data-setting-section]')) element.addEventListener('toggle', () => {
  const saved = readStorage(); saved.settingSections ||= {};
  saved.settingSections[element.dataset.settingSection] = element.open; writeStorage(saved);
});
restoreSettingSections();
$('subplotTab').addEventListener('click', () => selectSettingsTab('subplot'));
$('annotationTab').addEventListener('click', () => selectSettingsTab('annotation'));
selectSettingsTab(readStorage().settingsTab === 'annotation' ? 'annotation' : 'subplot');
$('volumeVisible').checked = readStorage().volumeVisible !== false;
  renderVolumeMas();
$('volumeVisible').addEventListener('change', () => {
  const saved = readStorage(); saved.volumeVisible = $('volumeVisible').checked; writeStorage(saved);
  if (!state.payload || !state.chart) return;
  const range = state.chart.timeScale().getVisibleLogicalRange();
  createChart(state.payload); renderDif(); renderMas(); renderPriceLines(); renderVerticalLines();
  if (range) state.chart.timeScale().setVisibleLogicalRange(range); else applyVisibleRange();
  updateLatestLegend();
});

$('difVisible').checked = Boolean(readStorage().difVisible);
$('difVisible').addEventListener('change', () => {
  const saved = readStorage(); saved.difVisible = $('difVisible').checked; writeStorage(saved);
  renderDif(); updateLatestLegend();
});
for (const id of ['market', 'startDate', 'endDate']) initialSelectors[id] = $(id).value;
allIntervalOptions.push(...[...$('interval').options].map(option => option.cloneNode(true)));
restoreSelectors();
$('dailyScaleTab').addEventListener('click', () => switchScale('daily'));
$('intradayScaleTab').addEventListener('click', () => switchScale('intraday'));
const chartFrame = $("klineChartFrame");
const savedChartHeight = Number(readStorage().chartHeight);
if (savedChartHeight >= 480 && savedChartHeight <= 1200) chartFrame.style.height = `${savedChartHeight}px`;
let lastChartHeight = Math.round(chartFrame.getBoundingClientRect().height);
new ResizeObserver(() => {
  if (state.expanded) return;
  const height = Math.round(chartFrame.getBoundingClientRect().height);
  if (height < 480 || height > 1200 || Math.abs(height - lastChartHeight) < 2) return;
  lastChartHeight = height;
  const saved = readStorage(); saved.chartHeight = height; writeStorage(saved);
  state.levelLabels?.schedule();
}).observe(chartFrame);
setSettingsCollapsed(Boolean(readStorage().settingsCollapsed), false); loadChart();

function updatePresetControls() {
  const enabled = $('market').value === 'tx_full' && $('interval').value === 'day';
  $('presetLevelControls').classList.toggle('d-none', !enabled);
  const meta = state.payload?.meta;
  const ready = enabled && meta?.market_key === 'tx_full' && meta?.interval_key === 'day';
  const select = $('presetLevelDate'), previous = select.value;
  select.replaceChildren();
  if (ready) {
    for (const bar of state.payload.bars.filter(bar => bar.time >= meta.display_start_date && bar.time <= meta.display_end_date)) {
      const option = document.createElement('option'); option.value = bar.time; option.textContent = bar.time;
      select.appendChild(option);
    }
    select.value = [...select.options].some(option => option.value === previous) ? previous : select.options[select.options.length - 1]?.value || '';
  }
  $('importPresetLevelsBtn').disabled = !ready || !select.value;
  $('importPresetLevelsBtn').title = ready ? '匯入指定日期的15條水平點位' : '請先按重新整理載入台指期全日日K';
}
async function importPresetLevels() {
  const payload = state.payload, meta = payload?.meta;
  if ($('market').value !== 'tx_full' || $('interval').value !== 'day' || meta?.market_key !== 'tx_full' || meta?.interval_key !== 'day') return showAlert('請先重新整理台指期全日日 K');
  const date = $('presetLevelDate').value;
  if (!date) return showAlert('請選擇點位日期');
  $('importPresetLevelsBtn').disabled = true;
  try {
    const qs = new URLSearchParams({ date, start_date: meta.display_start_date, end_date: meta.display_end_date });
    const result = await requestJson(`/api/kline/preset-levels?${qs}`);
    if (state.payload !== payload || $('market').value !== 'tx_full' || $('interval').value !== 'day') return;
    const { layout } = currentLayout();
    const prefix = `preset:${date}:`;
    // Update only this date's imported lines; retain manual and other-date lines.
    layout.lines = [...result.levels, ...layout.lines.filter(line => !String(line.id).startsWith(prefix))];
    saveLayout(layout); renderPriceLines();
    showAlert(`已匯入 ${date} 的 ${result.levels.length} 條水平線。${result.missing.length ? '缺少資料，略過：' + result.missing.join('、') : ''}`, result.missing.length ? 'warning' : 'success');
  } catch (error) { showAlert(`匯入失敗：${error.message}`); }
  finally { updatePresetControls(); }
}
$('importPresetLevelsBtn').addEventListener('click', importPresetLevels);
for (const id of ['market', 'interval']) $(id).addEventListener('change', updatePresetControls);
updatePresetControls();

// Remember free-drawing defaults independently of symbol and chart interval.
(function initExtraStyleMemory() {
  const key = 'investDashboard.freeDrawing.defaults.v1';
  const ids = ['extraColor', 'extraWidth', 'extraSize'];
  const fields = ids.map(id => $(id));
  function restore() {
    const saved = storageObject(key);
    fields.forEach(field => {
      const value = saved[field.id];
      if (typeof value !== 'string') return;
      if (field.type === 'color' ? /^#[0-9a-f]{6}$/i.test(value) : Array.from(field.options).some(option => option.value === value)) field.value = value;
    });
  }
  function persist() {
    try { localStorage.setItem(key, JSON.stringify(Object.fromEntries(fields.map(field => [field.id, field.value])))); } catch (error) { console.warn('Unable to save drawing defaults', error); }
  }
  restore();
  fields.forEach(field => { field.addEventListener('input', persist); field.addEventListener('change', persist); });
  window.addEventListener('storage', event => { if (event.key === key) restore(); });
  window.addEventListener('pageshow', restore);
})();
