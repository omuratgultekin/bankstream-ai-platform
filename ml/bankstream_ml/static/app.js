const $ = (selector) => document.querySelector(selector);
const state = { summary: null, transactions: [], dataRows: [], flagged: [], analytics: null, model: null, currentDetail: null, api: false };
const viewTitles = { overview: 'Overview', data: 'Data engineering', fraud: 'Fraud monitoring', stream: 'Live risk stream', model: 'Model lab' };

function escapeHtml(value) {
  return String(value ?? '').replace(/[&<>"']/g, (char) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[char]);
}
function number(value, decimals = 0) {
  const parsed = Number(value ?? 0);
  return Number.isFinite(parsed) ? parsed.toLocaleString(undefined, { maximumFractionDigits: decimals, minimumFractionDigits: decimals }) : '—';
}
function currency(value, code = 'GBP') {
  const parsed = Number(value ?? 0);
  try { return new Intl.NumberFormat(undefined, { style: 'currency', currency: code, maximumFractionDigits: 0 }).format(parsed); }
  catch { return `${number(parsed)} ${escapeHtml(code)}`; }
}
function shortDate(value) {
  if (!value) return '—';
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? escapeHtml(value) : date.toLocaleString(undefined, { dateStyle: 'medium', timeStyle: 'short' });
}
function accessHeaders() {
  const token = sessionStorage.getItem('bankstream-api-token');
  return token ? { Authorization: `Bearer ${token}` } : {};
}
function explanationHtml(explanation) {
  if (!explanation) return '<p class="empty">No explanation was captured for this score.</p>';
  return `<div class="service-row"><span>Baseline log odds</span><strong>${number(explanation.baseline_log_odds, 3)}</strong></div>`
    + explanation.contributions.map((c) => `<div class="service-row"><span>${escapeHtml(c.feature)}</span><strong>${c.log_odds >= 0 ? '+' : ''}${number(c.log_odds, 3)}</strong></div>`).join('')
    + `<div class="service-row"><span>Other contributions</span><strong>${number(explanation.other_log_odds, 3)}</strong></div>`;
}
async function getJson(url) {
  const response = await fetch(url, { headers: { Accept: 'application/json', ...accessHeaders() } });
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    const error = new Error(body.detail || `Request failed (${response.status})`);
    error.status = response.status;
    throw error;
  }
  return response.json();
}
function setError(message) {
  const existing = $('.error-banner');
  if (existing) existing.remove();
  const banner = document.createElement('div');
  banner.className = 'error-banner';
  banner.textContent = message;
  $('.view.active')?.prepend(banner);
}
function metricCard(label, value, foot, accent = '') {
  return `<article class="metric"><div class="metric-label">${escapeHtml(label)}</div><div class="metric-value ${accent}">${value}</div><div class="metric-foot">${escapeHtml(foot)}</div></article>`;
}
function renderMetrics(target, summary) {
  const flagRate = summary.transaction_count ? Number(summary.scenario_flag_count) / Number(summary.transaction_count) * 100 : 0;
  $(target).innerHTML = [
    metricCard('SILVER TRANSACTIONS', number(summary.transaction_count), 'Curated transaction rows', 'metric-blue'),
    metricCard('UNIQUE TRANSACTION IDS', number(summary.unique_transaction_count), 'Duplicate ID check runs below'),
    metricCard('GENERATOR SCENARIO FLAGS', number(summary.scenario_flag_count), `${number(flagRate, 1)}% of sample · not verified fraud`, 'metric-warn'),
    metricCard('CURRENCY CODES', number(summary.currency_count), 'Source currencies · no FX conversion', 'metric-accent'),
  ].join('');
}
function renderPipeline() {
  const nodes = [
    ['Python', 'event generator', 'M1 · ready'], ['Kafka', 'transactions topic', 'M1 · ready'],
    ['Spark', 'stream → Bronze', 'M1 · ready'], ['Iceberg', 'Silver + Gold', 'M2 · curated'],
    ['Trino', 'SQL analytics', 'M3 · ready'], ['MLflow', 'model tracking', 'M4 · ready'],
    ['FastAPI', 'on-demand score', 'M4 · ready'],
  ];
  $('#pipeline').innerHTML = nodes.map(([name, detail, status]) => `<div class="pipe-node"><b>${name}</b><small>${detail}</small><em>${status}</em></div>`).join('');
}
function renderLineChart(rows) {
  const host = $('#daily-chart');
  if (!rows?.length) { host.innerHTML = '<div class="empty">No daily rows in Silver yet.</div>'; return; }
  const values = rows.map((row) => Number(row.transaction_count || 0));
  const max = Math.max(...values, 1);
  const width = 520, height = 155, padX = 12, padY = 12;
  const points = values.map((value, index) => {
    const x = values.length === 1 ? width / 2 : padX + index * (width - padX * 2) / (values.length - 1);
    const y = height - padY - (value / max) * (height - padY * 2);
    return [x, y];
  });
  const poly = points.map((point) => point.join(',')).join(' ');
  const labels = rows.map((row) => String(row.event_date).slice(5)).filter((_, index) => index === 0 || index === rows.length - 1);
  host.innerHTML = `<svg class="chart-svg" viewBox="0 0 ${width} ${height + 25}" role="img" aria-label="Daily transaction counts"><defs><linearGradient id="chartFill" x1="0" x2="0" y1="0" y2="1"><stop stop-color="#52d7b1" stop-opacity=".25"/><stop offset="1" stop-color="#52d7b1" stop-opacity="0"/></linearGradient></defs><path d="M${padX} ${height * .28}H${width - padX}M${padX} ${height * .58}H${width - padX}M${padX} ${height * .88}H${width - padX}" class="grid-line"/><polygon points="${poly} ${width - padX},${height} ${padX},${height}" class="chart-fill"/><polyline points="${poly}" class="chart-line"/>${points.map(([x, y]) => `<circle cx="${x}" cy="${y}" r="4" class="chart-dot"><title>${number(values[points.findIndex((point) => point[0] === x)])} transactions</title></circle>`).join('')}<text x="${padX}" y="${height + 19}" class="axis-label">${escapeHtml(labels[0] || '')}</text><text x="${width - padX}" y="${height + 19}" text-anchor="end" class="axis-label">${escapeHtml(labels[1] || labels[0] || '')}</text></svg>`;
}
function renderBars(target, rows, labelKey, color = '') {
  const host = $(target);
  if (!rows?.length) { host.innerHTML = '<div class="empty">No aggregate rows available.</div>'; return; }
  const max = Math.max(...rows.map((row) => Number(row.transaction_count || 0)), 1);
  host.innerHTML = rows.map((row) => {
    const value = Number(row.transaction_count || 0);
    const width = Math.max(2, value / max * 100);
    return `<div class="bar-row"><span class="bar-name" title="${escapeHtml(row[labelKey])}">${escapeHtml(row[labelKey])}</span><div class="bar-track"><div class="bar-fill" style="width:${width}%;${color ? `background:${color}` : ''}"></div></div><span class="bar-value">${number(value)}</span></div>`;
  }).join('');
}
function renderCurrencyTotals(target, rows) {
  const host = $(target);
  if (!rows?.length) { host.innerHTML = '<div class="empty">No currency totals available.</div>'; return; }
  const max = Math.max(...rows.map((row) => Number(row.total_amount || 0)), 1);
  host.innerHTML = rows.map((row) => {
    const amount = Number(row.total_amount || 0);
    const width = Math.max(2, amount / max * 100);
    return `<div class="bar-row"><span class="bar-name">${escapeHtml(row.currency)}</span><div class="bar-track"><div class="bar-fill" style="width:${width}%;background:linear-gradient(90deg,#e6b555,#ed8d66)"></div></div><span class="bar-value">${escapeHtml(currency(amount, row.currency))}</span></div>`;
  }).join('');
}
function scenarioTag(flagged) {
  return flagged ? '<span class="flag">SCENARIO FLAG</span>' : '<span class="flag clean">NO FLAG</span>';
}
function transactionRows(rows, target, options = {}) {
  const host = $(target);
  if (!rows?.length) { host.innerHTML = `<tr><td colspan="${options.fraud ? 5 : options.data ? 7 : 5}" class="empty">No transaction rows found.</td></tr>`; return; }
  host.innerHTML = rows.map((row) => {
    const id = escapeHtml(row.transaction_id);
    const amount = currency(row.amount, row.currency);
    const segment = `${escapeHtml(row.country)} · ${escapeHtml(row.merchant_category)}`;
    if (options.fraud) return `<tr><td class="id-cell">${id}</td><td class="amount-cell">${amount}</td><td>${segment}</td><td>${scenarioTag(row.is_suspicious)}</td><td><button class="row-button" data-score-id="${id}">Score</button></td></tr>`;
    if (options.data) return `<tr><td class="id-cell">${id}</td><td>${shortDate(row.event_time)}</td><td class="amount-cell">${amount}</td><td>${escapeHtml(row.country)}</td><td>${escapeHtml(row.merchant_category)}</td><td>${scenarioTag(row.is_suspicious)}</td><td><button class="row-button" data-detail-id="${id}">Details</button></td></tr>`;
    return `<tr><td class="id-cell">${id}</td><td>${shortDate(row.event_time)}</td><td class="amount-cell">${amount}</td><td>${segment}</td><td>${scenarioTag(row.is_suspicious)}</td></tr>`;
  }).join('');
}
function renderDataTable() {
  const search = $('#transaction-search').value.trim().toLowerCase();
  const country = $('#country-filter').value;
  const category = $('#category-filter').value;
  const scenario = $('#scenario-filter').value;
  const filtered = state.dataRows.filter((row) =>
    (!search || String(row.transaction_id).toLowerCase().includes(search))
    && (country === 'all' || row.country === country)
    && (category === 'all' || row.merchant_category === category)
    && (scenario === 'all' || (scenario === 'flagged' ? row.is_suspicious : !row.is_suspicious))
  );
  $('#record-count').textContent = `${number(filtered.length)} / ${number(state.dataRows.length)} rows`;
  $('#filter-summary').textContent = `${number(filtered.length)} matching records · latest ${number(state.dataRows.length)} loaded`;
  transactionRows(filtered, '#data-table', { data: true });
}
function openTransactionDetails(transactionId) {
  const row = state.dataRows.find((item) => item.transaction_id === transactionId);
  if (!row) return;
  state.currentDetail = row;
  const fields = [
    ['Transaction ID', row.transaction_id], ['Event time', shortDate(row.event_time)],
    ['Amount', currency(row.amount, row.currency)], ['Country', row.country],
    ['Merchant category', row.merchant_category], ['Generator scenario', row.scenario || '—'],
    ['Generator label', row.is_suspicious ? 'Scenario flagged' : 'No scenario flag'],
  ];
  $('#detail-content').innerHTML = fields.map(([label, value]) => `<div class="detail-item"><span>${escapeHtml(label)}</span><strong>${escapeHtml(value)}</strong></div>`).join('');
  $('#transaction-dialog').showModal();
}
function renderQuality(summary) {
  const duplicateCount = Number(summary.transaction_count) - Number(summary.unique_transaction_count);
  const checks = [
    ['Unique transaction IDs', duplicateCount, 'duplicate IDs'],
    ['Valid amount values', summary.invalid_amount_count, 'null or negative amounts'],
    ['Required transaction IDs', summary.missing_id_count, 'missing IDs'],
    ['Required dimensions', summary.missing_dimension_count, 'missing fields'],
  ];
  $('#quality-checks').innerHTML = checks.map(([label, value, detail]) => `<div class="quality-item"><strong class="${Number(value) === 0 ? '' : 'metric-warn'}">${number(value)}</strong><span>${escapeHtml(label)} · ${escapeHtml(detail)}</span></div>`).join('');
  const passed = checks.slice(0, 3).every((check) => Number(check[1]) === 0) && Number(summary.transaction_count) > 0;
  $('#quality-status').className = `status-badge ${passed ? '' : 'warning'}`;
  $('#quality-status').innerHTML = `<i></i>${passed ? 'Checks pass on sample' : 'Review data checks'}`;
}
function renderModelSnapshot(model) {
  const metrics = model.test_metrics || {};
  const score = Number(metrics.pr_auc_average_precision ?? 0);
  $('#model-snapshot').innerHTML = `<div class="snapshot-main"><div class="snapshot-score">${number(score, 2)}<small>test average precision</small></div><div class="snapshot-copy"><strong>${escapeHtml(model.model_family || 'Baseline model')}</strong><span>Run ${escapeHtml(String(model.run_id || '').slice(0, 10))}</span></div></div><div class="snapshot-pills"><span class="small-pill">Precision ${number(metrics.precision, 2)}</span><span class="small-pill">Recall ${number(metrics.recall, 2)}</span><span class="small-pill">Threshold ${number(model.threshold, 3)}</span></div>`;
}
function renderModelPage(model) {
  const metrics = model.test_metrics || {};
  const latency = model.latency || {};
  const split = model.split || {};
  $('#model-family').textContent = model.model_family || 'Baseline';
  $('#model-metrics').innerHTML = [
    metricCard('TEST PRECISION', number(metrics.precision, 2), 'Synthetic chronological holdout', 'metric-blue'),
    metricCard('TEST RECALL', number(metrics.recall, 2), 'Synthetic chronological holdout', 'metric-accent'),
    metricCard('AVG. PRECISION', number(metrics.pr_auc_average_precision, 2), 'PR-AUC proxy · test partition', 'metric-warn'),
    metricCard('INFERENCE P95', `${number(latency.p95_ms, 1)} ms`, 'Training-process benchmark · 100 calls'),
  ].join('');
  $('#split-visual').innerHTML = [
    ['Train', split.train_rows, split.train_start, split.train_end, ''],
    ['Validation', split.validation_rows, split.validation_start, split.validation_end, 'validation'],
    ['Test', split.test_rows, split.test_start, split.test_end, 'test'],
  ].map(([label, rows, start, end, cls]) => `<div class="split-segment ${cls}"><strong>${label} · ${number(rows)} rows</strong><span>${shortDate(start)} → ${shortDate(end)}</span></div>`).join('');
  $('#feature-list').innerHTML = (model.features || []).map((feature) => `<span class="feature-chip">${escapeHtml(feature)}</span>`).join('') || '<span class="empty">Feature list unavailable.</span>';
  $('#serving-status').innerHTML = `<div class="service-row"><span>FastAPI model</span><strong>${state.api ? 'HEALTHY' : 'UNAVAILABLE'}</strong></div><div class="service-row"><span>MLflow run</span><strong>${escapeHtml(String(model.run_id || '').slice(0, 12))}</strong></div><div class="service-row"><span>Threshold</span><strong>${number(model.threshold, 4)}</strong></div><div class="service-row"><span>Label semantics</span><strong class="metric-warn">SYNTHETIC</strong></div>`;
}
function showView(name) {
  document.querySelectorAll('.view').forEach((view) => view.classList.toggle('active', view.id === `view-${name}`));
  document.querySelectorAll('.nav-item').forEach((button) => button.classList.toggle('active', button.dataset.view === name));
  $('#crumb').textContent = viewTitles[name] || 'Overview';
  history.replaceState(null, '', `#${name}`);
  if (name === 'data') loadDataView();
  if (name === 'fraud') loadFraudView();
  if (name === 'stream') loadStreamView();
  if (name === 'model') loadModelView();
}
async function loadOverview() {
  const [summary, analytics, transactions, model] = await Promise.all([
    getJson('/dashboard/summary'), getJson('/dashboard/analytics'), getJson('/dashboard/transactions?limit=8'), getJson('/model-info'),
  ]);
  state.summary = summary; state.analytics = analytics; state.transactions = transactions.items; state.model = model;
  renderMetrics('#overview-metrics', summary);
  renderPipeline(); renderLineChart(analytics.daily); renderBars('#country-chart', analytics.countries.slice(0, 5), 'country'); renderCurrencyTotals('#currency-chart', analytics.currencies);
  transactionRows(transactions.items, '#recent-table'); renderModelSnapshot(model);
  $('#updated').textContent = `Updated ${new Date().toLocaleTimeString()}`;
}
async function loadDataView() {
  try {
    const [summary, analytics, tx] = await Promise.all([getJson('/dashboard/summary'), getJson('/dashboard/analytics'), getJson('/dashboard/transactions?limit=80')]);
    state.summary = summary; state.dataRows = tx.items;
    renderMetrics('#data-metrics', summary); renderBars('#data-country-chart', analytics.countries, 'country');
    renderBars('#category-chart', analytics.categories, 'merchant_category', 'linear-gradient(90deg,#a27bec,#63a9ff)');
    renderCurrencyTotals('#data-currency-chart', analytics.currencies);
    renderQuality(summary); renderDataTable();
  } catch (error) { setError(error.message); }
}
async function loadFraudView() {
  try {
    const result = await getJson('/dashboard/risk-review?limit=100');
    state.flagged = result.items;
    $('#queue-count').textContent = `${number(result.flagged_count)} / ${number(result.sample_count)} flagged`;
    $('#fraud-table').innerHTML = result.items.map((row) => {
      const id = escapeHtml(row.transaction_id);
      return `<tr><td class="id-cell">${id}</td><td class="amount-cell">${number(row.amount, 2)} ${escapeHtml(row.currency)}</td><td>${number(row.risk_score, 3)}</td><td>${row.flagged_by_model ? 'Flagged' : 'Below threshold'}</td><td><button class="row-button" data-score-id="${id}">Review</button></td></tr>`;
    }).join('') || '<tr><td colspan="5" class="empty">No Silver transactions found.</td></tr>';
  } catch (error) { setError(error.message); }
}

// Refresh only while the review screen is visible.
let riskRefreshPending = false;
setInterval(async () => {
  if (document.hidden || !$('#view-fraud').classList.contains('active') || riskRefreshPending) return;
  riskRefreshPending = true;
  try { await loadFraudView(); } finally { riskRefreshPending = false; }
}, 30000);
async function loadModelView() {
  try { state.model = await getJson('/model-info'); renderModelPage(state.model); }
  catch (error) { setError(error.message); }
}
let streamRefreshPending = false;
async function loadStreamView() {
  if (streamRefreshPending) return;
  streamRefreshPending = true;
  try {
    const [alerts, drift, queue] = await Promise.all([getJson('/stream/alerts?limit=100'), getJson('/stream/drift'), getJson('/alerts?status=all&limit=25')]);
    window.bankstreamAlertRows = queue.items;
    $('#alert-queue').innerHTML = queue.items.map((r, i) => `<tr><td class="id-cell">${escapeHtml(r.transaction_id)}</td><td>${number(r.risk_score, 3)}</td><td>${escapeHtml(r.status)}</td><td><button class="row-button" data-alert-index="${i}">Details</button> ${r.status === 'new' ? `<button class="row-button" data-review-index="${i}" data-status="acknowledged">Acknowledge</button>` : r.status === 'acknowledged' ? `<button class="row-button" data-review-index="${i}" data-status="closed">Close</button>` : ''}</td></tr>`).join('') || '<tr><td colspan="4" class="empty">No alerts available.</td></tr>';
    const status = $('#stream-status');
    status.className = alerts.worker_healthy ? 'status-badge' : 'status-badge warning';
    status.textContent = alerts.worker_healthy ? 'Worker healthy' : 'Worker offline';
    $('#stream-metrics').innerHTML = [
      metricCard('RECENT SCORES', number(alerts.items.length), 'Latest 100 active-model scores'),
      metricCard('MODEL FLAGS', number(alerts.flagged_count), 'Within the displayed sample', 'metric-warn'),
      metricCard('DRIFT SAMPLE', number(drift.sample_count), 'Latest active-model scores'),
    ].join('');
    $('#stream-drift').innerHTML = drift.available
      ? Object.entries(drift.psi).map(([key, value]) => `<div class="service-row"><span>${escapeHtml(key)}</span><strong>${number(value, 3)} PSI</strong></div>`).join('') + `<div class="service-row"><span>Assessment</span><strong>${drift.warning ? 'SHIFT WARNING' : 'Below warning threshold'}</strong></div>`
      : `<div class="empty">${escapeHtml(drift.reason)}</div>`;
    $('#stream-table').innerHTML = alerts.items.map((r) => `<tr><td class="id-cell">${escapeHtml(r.transaction_id)}</td><td>${escapeHtml(r.customer_id)}</td><td>${currency(r.amount, r.currency)}</td><td>${number(r.risk_score, 3)}</td><td>${r.flagged ? 'Flagged' : 'Below threshold'}</td></tr>`).join('') || '<tr><td colspan="5" class="empty">Start the risk-stream Compose profile to see scores.</td></tr>';
  } catch (error) { setError(error.message); }
  finally { streamRefreshPending = false; }
}
setInterval(() => {
  if (!document.hidden && $('#view-stream').classList.contains('active')) loadStreamView();
}, 5000);
function selectedRow(transactionId) {
  const row = [...state.flagged, ...state.transactions, ...state.dataRows].find((item) => item.transaction_id === transactionId);
  if (!row) return;
  const form = $('#score-form');
  form.elements.customer_id.value = row.customer_id || '';
  const eventDate = new Date(row.event_time);
  form.elements.event_time.value = new Date(eventDate.getTime() - eventDate.getTimezoneOffset() * 60000).toISOString().slice(0, 19);
  form.elements.amount.value = Number(row.amount).toFixed(2);
  form.elements.currency.value = row.currency;
  form.elements.country.value = row.country;
  form.elements.merchant_category.value = row.merchant_category;
  form.requestSubmit();
}
async function scoreTransaction(event) {
  event.preventDefault();
  const form = event.currentTarget;
  const body = Object.fromEntries(new FormData(form).entries());
  if (!body.customer_id) delete body.customer_id;
  body.event_time = new Date(body.event_time).toISOString();
  body.amount = Number(body.amount);
  const button = $('#score-button'); button.disabled = true; button.textContent = 'Scoring…';
  try {
    const result = await fetch('/score', { method: 'POST', headers: { 'Content-Type': 'application/json', Accept: 'application/json', ...accessHeaders() }, body: JSON.stringify(body) });
    const data = await result.json();
    if (!result.ok) throw new Error(data.detail || `Scoring failed (${result.status})`);
    const score = Number(data.risk_score);
    const high = data.flagged_by_model;
    $('#score-result').className = 'score-result';
    $('#score-result').innerHTML = `<div class="result-icon">${high ? '!' : '✓'}</div><div class="score-value ${high ? 'risk-high' : ''}">${number(score * 100, 1)}%</div><strong>Model risk score</strong><div class="score-track"><span style="width:${Math.max(0, Math.min(100, score * 100))}%"></span></div><p>Threshold ${number(data.threshold, 3)} · ${high ? 'model flagged this sample' : 'below the model threshold'}<br/>This is a prediction against synthetic scenario labels only.</p><span class="result-tag ${high ? '' : 'low'}">${high ? 'MODEL FLAG' : 'BELOW THRESHOLD'}</span>`;
    const explain = document.createElement('button');
    explain.className = 'row-button'; explain.textContent = 'Explain score';
    explain.addEventListener('click', async () => {
      try {
        const response = await fetch('/explain', { method: 'POST', headers: { 'Content-Type': 'application/json', ...accessHeaders() }, body: JSON.stringify(body) });
        const result = await response.json();
        if (!response.ok) throw new Error(result.detail);
        $('#score-result').insertAdjacentHTML('beforeend', explanationHtml(result));
        explain.remove();
      } catch (error) { setError(error.message); }
    });
    $('#score-result').append(explain);
  } catch (error) {
    $('#score-result').className = 'score-result';
    $('#score-result').innerHTML = `<strong>Score unavailable</strong><p>${escapeHtml(error.message)}</p>`;
  } finally { button.disabled = false; button.innerHTML = 'Score transaction <span>→</span>'; }
}
async function refreshAll() {
  const button = $('#refresh'); button.classList.add('loading');
  try {
    const health = await getJson('/health'); state.api = health.status === 'ok';
    $('#api-status').innerHTML = `<i></i>API healthy · ${escapeHtml(String(health.model_run_id || '').slice(0, 8))}`;
    $('#api-status').className = 'status-badge';
    await loadOverview();
    $('.error-banner')?.remove();
    if ($('#view-fraud').classList.contains('active')) await loadFraudView();
    if ($('#view-data').classList.contains('active')) await loadDataView();
    if ($('#view-model').classList.contains('active')) await loadModelView();
  } catch (error) {
    if (error.status === 401) {
      $('#updated').textContent = 'API token required';
      $('#api-status').className = 'status-badge warning';
      $('#api-status').textContent = 'Access required';
      setError('Open Access settings and enter the local API token to load dashboard data.');
      if (!$('#access-dialog').open) $('#security-settings').click();
      return;
    }
    state.api = false;
    $('#updated').textContent = 'Data unavailable';
    $('#api-status').className = 'status-badge warning'; $('#api-status').innerHTML = '<i></i>Service unavailable';
    setError(`Could not load the local data/model services: ${error.message}`);
  } finally { button.classList.remove('loading'); }
}

document.querySelectorAll('.nav-item').forEach((button) => button.addEventListener('click', () => showView(button.dataset.view)));
document.querySelectorAll('[data-goto]').forEach((button) => button.addEventListener('click', () => showView(button.dataset.goto)));
$('#refresh').addEventListener('click', refreshAll);
$('#score-form').addEventListener('submit', scoreTransaction);
['#transaction-search', '#country-filter', '#category-filter', '#scenario-filter'].forEach((selector) => {
  $(selector).addEventListener('input', renderDataTable);
  $(selector).addEventListener('change', renderDataTable);
});
$('#data-table').addEventListener('click', (event) => {
  const button = event.target.closest('[data-detail-id]');
  if (button) openTransactionDetails(button.dataset.detailId);
});
$('#detail-close').addEventListener('click', () => $('#transaction-dialog').close());
$('#transaction-dialog').addEventListener('click', (event) => {
  if (event.target === $('#transaction-dialog')) $('#transaction-dialog').close();
});
$('#detail-score').addEventListener('click', () => {
  if (!state.currentDetail) return;
  const id = state.currentDetail.transaction_id;
  $('#transaction-dialog').close();
  showView('fraud');
  selectedRow(id);
});
$('#fraud-table').addEventListener('click', (event) => {
  const button = event.target.closest('[data-score-id]');
  if (button) selectedRow(button.dataset.scoreId);
});
const initialView = location.hash.slice(1);
if (viewTitles[initialView]) showView(initialView);
else renderPipeline();
$('#score-form').elements.event_time.value = new Date(Date.now() - new Date().getTimezoneOffset() * 60000).toISOString().slice(0, 16);
refreshAll();

$('#security-settings').addEventListener('click', () => {
  const form = $('#access-form');
  form.elements.api_token.value = sessionStorage.getItem('bankstream-api-token') || '';
  form.elements.review_token.value = sessionStorage.getItem('bankstream-review-token') || '';
  form.elements.reviewer.value = sessionStorage.getItem('bankstream-reviewer') || 'local-reviewer';
  $('#access-dialog').showModal();
});
$('#access-close').addEventListener('click', () => $('#access-dialog').close());
$('#access-form').addEventListener('submit', (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  sessionStorage.setItem('bankstream-api-token', form.elements.api_token.value.trim());
  sessionStorage.setItem('bankstream-review-token', form.elements.review_token.value.trim());
  sessionStorage.setItem('bankstream-reviewer', form.elements.reviewer.value.trim());
  $('#access-dialog').close();
  location.reload();
});
$('#alert-queue').addEventListener('click', async (event) => {
  const explain = event.target.closest('[data-alert-index]');
  if (explain) {
    const row = window.bankstreamAlertRows[Number(explain.dataset.alertIndex)];
    const steps = [
      ['Event time', row.event_time],
      ['Score stored', row.scored_at],
      ['Latest review', row.updated_at],
    ].filter(([, time]) => time);
    const contributions = row.explanation?.contributions ?? [];
    const scale = Math.max(...contributions.map(c => Math.abs(c.log_odds)), 0.001);
    const chart = contributions.map(c => {
      const sign = c.log_odds >= 0 ? 'positive' : 'negative';
      const width = Math.round(Math.abs(c.log_odds) / scale * 100);
      return `<div class="contribution"><span>${escapeHtml(c.feature)}</span><span class="contribution-track" aria-hidden="true"><i class="${sign}" style="width:${width}%"></i></span><strong>${c.log_odds >= 0 ? '+' : ''}${number(c.log_odds, 3)}</strong></div>`;
    }).join('');
    const panel = $('#alert-explanation');
    panel.innerHTML = `<h3 tabindex="-1">Transaction detail</h3>
      <p class="id-cell">${escapeHtml(row.transaction_id)}</p>
      <p>Risk ${number(row.risk_score, 3)} · ${escapeHtml(row.status)} · ${number(row.amount, 2)} ${escapeHtml(row.currency)}</p>
      <p class="id-cell">Model run ${escapeHtml(row.model_run_id)}</p>
      <ol class="transaction-timeline">${steps.map(([label, time]) => `<li><strong>${label}</strong> <time datetime="${escapeHtml(time)}">${shortDate(time)}</time></li>`).join('')}</ol>
      <h4>SHAP contributions (log odds)</h4>
      ${row.explanation ? `<p>Baseline ${number(row.explanation.baseline_log_odds, 3)} · Other contributions ${number(row.explanation.other_log_odds, 3)}</p>${chart}` : '<p>No explanation was captured for this score.</p>'}`;
    panel.querySelector('h3').focus();

    return;
  }
  const review = event.target.closest('[data-review-index]');
  if (!review) return;
  const row = window.bankstreamAlertRows[Number(review.dataset.reviewIndex)];
  review.disabled = true;
  try {
    const response = await fetch(`/alerts/${encodeURIComponent(row.transaction_id)}/review`, {
      method: 'POST', headers: { 'Content-Type': 'application/json', ...accessHeaders(),
        'X-Review-Token': sessionStorage.getItem('bankstream-review-token') || '' },
      body: JSON.stringify({ status: review.dataset.status, reviewer: sessionStorage.getItem('bankstream-reviewer') || 'local-reviewer' }),
    });
    const result = await response.json();
    if (!response.ok) throw new Error(result.detail || 'Review failed');
    await loadStreamView();
  } catch (error) { setError(error.message); }
  finally { review.disabled = false; }
});
