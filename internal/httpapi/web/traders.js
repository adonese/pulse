'use strict';
const el = (id) => document.getElementById(id);
const operators = {
  gt: 'is above',
  gte: 'is at least',
  lt: 'is below',
  lte: 'is at most',
  crosses_above: 'crosses above',
  crosses_below: 'crosses below',
};
const operands = {
  price: 'Price',
  value: 'Number',
  sma: 'SMA',
  ema: 'EMA',
  rsi: 'RSI',
  roc: 'ROC (%)',
  macd: 'MACD',
  bbands: 'Bollinger',
  field: 'Fundamental',
};
const intervals = { '1min': '1 min', '5min': '5 min', '1h': '1 hour', '1day': 'Daily' };
let user = localStorage.getItem('pulse.user') || crypto.randomUUID().slice(0, 12);
let session;
let pollTimer;
let lastRules;
let recentAlerts = [];

function node(tag, text, cls) {
  const n = document.createElement(tag);
  if (text != null) n.textContent = text;
  if (cls) n.className = cls;
  return n;
}
function button(title, click) {
  const b = node('button', title);
  b.type = 'button';
  b.onclick = click;
  return b;
}
function select(label, choices, initial) {
  const box = node('select');
  box.setAttribute('aria-label', label);
  for (const [value, text] of Object.entries(choices)) box.add(new Option(text, value));
  if (initial) box.value = initial;
  return box;
}
function input(label, value, type = 'number') {
  const field = node('input');
  field.setAttribute('aria-label', label);
  field.type = type;
  if (type === 'number') field.step = 'any';
  field.required = true;
  field.value = value;
  return field;
}
function operand(side, initial) {
  const box = node('div', null, 'operand');
  const type = select(side + ' operand', operands, initial);
  let read;
  function update() {
    box.replaceChildren(type);
    const name = type.value;
    if (name === 'price') read = () => ({ price: {} });
    else if (name === 'value') {
      const n = input(side + ' value', '50000');
      box.append(n);
      read = () => ({ value: n.valueAsNumber });
    } else if (name === 'field') {
      const path = input(side + ' field', 'earnings.earnings.0.surprise_prc', 'text');
      box.append(path);
      read = () => ({ field: path.value.trim() });
    } else {
      const interval = select(side + ' interval', intervals, '5min');
      box.append(interval);
      const period = input(side + ' period', name === 'bbands' ? '20' : '14');
      period.min = '1';
      period.max = '5000';
      period.step = '1';
      if (name !== 'macd') box.append(period);
      const outputs =
        name === 'macd'
          ? { macd: 'Line', macd_signal: 'Signal', macd_hist: 'Histogram' }
          : { upper_band: 'Upper', middle_band: 'Middle', lower_band: 'Lower' };
      const output = select(side + ' output', outputs);
      if (name === 'bbands' || name === 'macd') box.append(output);
      read = () => {
        const indicator = { name, interval: interval.value };
        if (period.parentNode) indicator.time_period = period.valueAsNumber;
        if (output.parentNode) indicator.output = output.value;
        return { indicator };
      };
    }
  }
  type.onchange = update;
  update();
  return { box, read: () => read() };
}
function addCondition() {
  const group = node('div', null, 'condition');
  const left = operand('Left', 'price'),
    right = operand('Right', 'value');
  const op = select('Operator', operators, 'crosses_above');
  const title = node('div', null, 'condition-title');
  title.append(
    node('span', 'Condition'),
    button('Remove', () => {
      if (el('conditions').children.length > 1) group.remove();
      updateBuilder();
    }),
  );
  group.append(title, left.box, op, right.box);
  group.read = () => ({ left: left.read(), op: op.value, right: right.read() });
  el('conditions').append(group);
  updateBuilder();
}
function updateBuilder() {
  const news = el('join').value === 'news';
  el('conditions').hidden = el('add').hidden = news;
  for (const control of el('conditions').querySelectorAll('select,input')) control.disabled = news;
  const clauses = Array.from(el('conditions').children);
  clauses.forEach((group, i) => {
    group.querySelector('span').textContent = 'Condition ' + (i + 1);
    group.querySelector('button').hidden = clauses.length === 1;
  });
  el('hint').textContent = news
    ? 'One alert for each fresh press release.'
    : 'The alert resets when the condition becomes false. Use daily indicators with fundamentals.';
}
function readCondition() {
  const kind = el('join').value;
  if (kind === 'news') return { news: {} };
  const clauses = Array.from(el('conditions').children, (group) => group.read());
  return clauses.length === 1 ? clauses[0] : { [kind]: clauses };
}
function describe(x) {
  if (x.all || x.any)
    return '(' + (x.all || x.any).map(describe).join(x.all ? ' AND ' : ' OR ') + ')';
  if (x.op) return describe(x.left) + ' ' + operators[x.op] + ' ' + describe(x.right);
  if (x.news) return 'New company press release';
  if (x.price) return 'Price';
  if (x.indicator) {
    const i = x.indicator;
    return [i.name.toUpperCase(), i.time_period, i.output, intervals[i.interval]]
      .filter(Boolean)
      .join(' ');
  }
  return x.field ?? String(x.value);
}
function message(text, error = false) {
  el('feedback').textContent = text;
  el('feedback').classList.toggle('error', error);
}
async function api(path, method = 'GET', data) {
  const res = await fetch('/users/' + encodeURIComponent(user) + path, {
    method,
    signal: session.signal,
    headers: { 'Content-Type': 'application/json' },
    body: data ? JSON.stringify(data) : undefined,
  });
  if (res.status === 204) return;
  const result = await res.json();
  if (!res.ok) throw new Error(result.error || 'Request failed');
  return result;
}
function report(err) {
  if (err.name !== 'AbortError') message(err.message, true);
}
function display(data, target, rules) {
  const table = node('table');
  const header = table.createTHead().insertRow();
  for (const label of ['Triggered', 'Symbol', 'Rule', 'Value']) header.append(node('th', label));
  const body = table.createTBody();
  for (const alert of data.slice(-200).reverse()) {
    const row = body.insertRow();
    const date =
      alert.triggered_at.length === 10
        ? alert.triggered_at
        : new Date(alert.triggered_at).toLocaleString();
    const name = rules.get(alert.rule_id) || 'Deleted rule';
    for (const text of [date, alert.symbol, name, alert.values.price ?? alert.values.title ?? '—'])
      row.insertCell().textContent = text;
  }
  target.replaceChildren(data.length ? table : node('p', 'No alerts yet.'));
}
async function backtest(rule, b) {
  b.disabled = true;
  b.textContent = 'Checking…';
  try {
    const { alerts } = await api(
      '/rules/' + encodeURIComponent(rule.rule_id) + '/backtest?days=30',
    );
    el('history-title').textContent =
      rule.name + ' · ' + alerts.length + ' alerts in 30 trading days';
    display(alerts, el('results'), new Map([[undefined, rule.name]]));
    el('history').hidden = false;
    el('history').scrollIntoView({ block: 'nearest' });
  } catch (err) {
    report(err);
  } finally {
    b.disabled = false;
    b.textContent = 'Backtest';
  }
}
async function removeRule(rule) {
  if (!confirm('Delete ' + rule.name + '? Earlier alerts will remain.')) return;
  try {
    await api('/rules/' + encodeURIComponent(rule.rule_id), 'DELETE');
    message('Alert removed.');
    await refresh();
  } catch (err) {
    report(err);
  }
}
function supportsDaily(condition) {
  const group = condition.all || condition.any;
  if (group) return group.every(supportsDaily);
  if (condition.news) return false;
  return [condition.left, condition.right].every(
    (side) => !side.indicator || side.indicator.interval === '1day',
  );
}
function renderRules(rules) {
  const key = rules.map((r) => r.rule_id).join(',');
  if (key === lastRules) return;
  lastRules = key;
  el('count').textContent = rules.length + ' active';
  const list = el('rules');
  list.replaceChildren();
  if (!rules.length) list.append(node('p', 'Create your first rule to start watching a symbol.'));
  for (const rule of rules) {
    const article = node('article'),
      info = node('div'),
      actions = node('div', null, 'actions');
    info.append(
      node('strong', rule.name),
      node('p', describe(rule.condition)),
      node('small', rule.symbols.join(' · ')),
    );
    if (supportsDaily(rule.condition) && !rule.symbols.some((s) => s.startsWith('EVAL:'))) {
      actions.append(button('Backtest', (ev) => backtest(rule, ev.currentTarget)));
    }
    actions.append(button('Delete', () => removeRule(rule)));
    article.append(info, actions);
    list.append(article);
  }
}
let revision = 0;
async function refresh() {
  const n = ++revision;
  const since = recentAlerts.at(-1)?.detected_at;
  const query = since ? '?since=' + encodeURIComponent(since) : '';
  const [{ rules }, { alerts }] = await Promise.all([api('/rules'), api('/alerts' + query)]);
  if (n !== revision) return;
  // The API includes the boundary timestamp, which several alerts can share.
  recentAlerts = recentAlerts
    .filter((a) => a.detected_at !== since)
    .concat(alerts)
    .slice(-200);
  renderRules(rules);
  display(recentAlerts, el('alerts'), new Map(rules.map((r) => [r.rule_id, r.name])));
  el('refresh').textContent = 'Updated ' + new Date().toLocaleTimeString();
}
function openUser() {
  session?.abort();
  session = new AbortController();
  const { signal } = session;
  clearTimeout(pollTimer);
  localStorage.setItem('pulse.user', user);
  el('trader').value = user;
  el('workspace').textContent = 'Watching as ' + user;
  el('history').hidden = true;
  el('create').disabled = false;
  lastRules = null;
  recentAlerts = [];
  el('alerts').replaceChildren();
  el('rules').replaceChildren();
  message('');
  async function poll() {
    try {
      await refresh();
    } catch (err) {
      report(err);
    }
    if (!signal.aborted) pollTimer = setTimeout(poll, 4000);
  }
  poll();
}
el('builder').onsubmit = async (event) => {
  event.preventDefault();
  const data = {
    name: el('label').value.trim(),
    symbols: el('symbols')
      .value.split(',')
      .map((s) => s.trim()),
    condition: readCondition(),
  };
  const { signal } = session;
  el('create').disabled = true;
  try {
    await api('/rules', 'POST', data);
    message('Alert created for ' + data.symbols.join(', ') + '.');
    await refresh();
  } catch (err) {
    report(err);
  } finally {
    if (!signal.aborted) el('create').disabled = false;
  }
};
el('account').onsubmit = (event) => {
  event.preventDefault();
  const id = el('trader').value.trim();
  if (!id || id === '.' || id === '..') return message('Enter a user ID.', true);
  user = id;
  openUser();
};
el('join').onchange = updateBuilder;
el('add').onclick = addCondition;
el('close').onclick = () => (el('history').hidden = true);
addCondition();
openUser();
