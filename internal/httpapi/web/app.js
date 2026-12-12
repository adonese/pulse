'use strict';

const $ = (id) => document.getElementById(id);
const fmt = (n) => Number(n).toLocaleString();
const journalSize = 200;
const conditions = {
  above: 'Above',
  below: 'Below',
  cross_up: 'Crosses above',
  cross_down: 'Crosses below',
  percent_up: 'Rises',
  percent_down: 'Falls',
};
const sources = { twelve: 'Twelve Data', manual: 'Manual input' };

let session;
let pollTimer;
let rulesAfter = '';
let lastSample;
let pendingRule;
let ruleNoticeTimer;

function notice(text) {
  $('notice').textContent = text;
}

function ruleNotice(text) {
  notice('');
  clearTimeout(ruleNoticeTimer);
  $('rule-notice').textContent = text;
  ruleNoticeTimer = setTimeout(() => {
    $('rule-notice').textContent = '';
  }, 3000);
}

function connection(text) {
  $('connection').textContent = text;
  $('connection').classList.toggle('live', text === 'Connected');
  const signedIn = text === 'Connected' || text === 'Reconnecting';
  $('connect').hidden = signedIn;
  $('disconnect').hidden = !signedIn;
  if (!signedIn) {
    $('save-rule').disabled = true;
    $('feed-label').textContent = '';
  }
}

async function request(path, options = {}) {
  const headers = { Authorization: session.authorization };
  if (options.body) headers['Content-Type'] = 'application/json';
  const response = await fetch(path, { ...options, headers, signal: session.signal });
  if (!response.ok) {
    const error = await response.json().catch(() => ({}));
    throw new Error(error.message || `HTTP ${response.status}`);
  }
  if (response.status !== 204) return response.json();
}

$('connect').addEventListener('submit', async (event) => {
  event.preventDefault();
  session?.controller.abort();
  clearTimeout(pollTimer);
  const controller = new AbortController();
  const { signal } = controller;
  session = { controller, signal, authorization: `Bearer ${$('token').value}` };
  connection('Connecting');
  rulesAfter = '';
  lastSample = null;
  try {
    const status = await refresh();
    if (signal.aborted) return;
    notice('');
    resetJournal();
    $('token').value = '';
    $('save-rule').disabled = false;
    connection('Connected');
    stream(signal, status.last_cursor);
    poll(signal);
  } catch (err) {
    if (signal.aborted) return;
    notice(err.message);
    connection('Disconnected');
  }
});

function updateKind() {
  const percent = $('kind').value.startsWith('percent');
  $('percent-fields').hidden = !percent;
  $('threshold-fields').hidden = percent;
  $('threshold').disabled = percent;
  for (const id of ['change', 'window']) {
    $(id).disabled = !percent;
    $(id).required = percent;
  }
  $('change').max = $('kind').value === 'percent_down' ? 9999 : 1000000;
}
if (matchMedia('(max-width: 920px)').matches) $('compose').open = false;
$('kind').addEventListener('change', updateKind);
updateKind();

function readRule() {
  const rule = {
    name: $('name').value.trim(),
    instrument: $('instrument').value.trim().toUpperCase(),
    kind: $('kind').value,
    mode: $('mode').value,
    cooldown_seconds: Number($('cooldown').value),
  };
  if (rule.kind.startsWith('percent')) {
    rule.change_bps = Number($('change').value);
    rule.window_seconds = Number($('window').value);
  } else {
    rule.threshold = $('threshold').value.trim();
  }
  return JSON.stringify(rule);
}

$('rule-form').addEventListener('submit', async (event) => {
  event.preventDefault();
  if ($('save-rule').disabled) return;
  const body = readRule();
  if (pendingRule?.body !== body) pendingRule = { id: crypto.randomUUID(), body };
  $('save-rule').disabled = true;
  const { signal } = session;
  let saved = false;
  try {
    await request(`/v1/rules/${pendingRule.id}`, { method: 'PUT', body });
    if (signal.aborted) return;
    saved = true;
    ruleNotice('Rule saved.');
    await refresh();
    if (!signal.aborted) pendingRule = null;
  } catch (err) {
    if (signal.aborted) return;
    notice(
      saved
        ? `Rule saved. Could not refresh the list (${err.message}).`
        : `${err.message}. Retry the same form to reuse the rule ID.`,
    );
  } finally {
    if (!signal.aborted) $('save-rule').disabled = false;
  }
});

async function deleteRule(rule) {
  if (!confirm(`Delete “${rule.name}”? Existing alerts will stay in the journal.`)) return;
  try {
    await request(`/v1/rules/${encodeURIComponent(rule.id)}`, { method: 'DELETE' });
    if (pendingRule?.id === rule.id) pendingRule = null;
    ruleNotice('Rule deleted.');
    await refresh();
  } catch (err) {
    notice(err.message);
  }
}

async function refresh() {
  const after = rulesAfter;
  const [status, quotes, page] = await Promise.all([
    request('/v1/status'),
    request('/v1/quotes'),
    request(`/v1/rules?limit=100&after_id=${encodeURIComponent(after)}`),
  ]);
  renderStatus(status);
  renderQuotes(quotes.quotes);
  if (after === rulesAfter) {
    $('pagination').hidden = !after && !page.has_more;
    $('first-rules').disabled = !after;
    $('next-rules').disabled = !page.has_more;
    $('next-rules').onclick = () => changeRulesPage(page.next_after_id);
    renderRules(page.rules, page.total);
  }
  return status.engine;
}

function renderStatus(status) {
  const s = status.engine;
  $('accepted').textContent = fmt(s.accepted_ticks);
  $('alerts-count').textContent = fmt(s.alerts_created);
  $('cursor').textContent = `Journal cursor ${fmt(s.last_cursor)}`;
  $('queue').textContent = `${fmt(s.queue_depth)} / ${fmt(s.queue_capacity)}`;
  $('commit').textContent = `Slowest batch ${(s.commit_duration_seconds_max * 1000).toFixed(2)} ms`;
  $('pending').textContent = fmt(s.pending_deliveries);
  $('dead').textContent = `Dead letters ${fmt(s.dead_deliveries)}`;
  const now = performance.now();
  if (lastSample && s.accepted_ticks >= lastSample.count && now > lastSample.time) {
    const rate = ((s.accepted_ticks - lastSample.count) * 1000) / (now - lastSample.time);
    $('rate').textContent = `${fmt(Math.round(rate))} ticks/s`;
  }
  lastSample = { count: s.accepted_ticks, time: now };
  $('diagnostics').textContent = JSON.stringify(status, null, 2);
  $('feed-label').textContent = sources[status.mode];
  const feed = status.feed;
  $('feed-warning').textContent =
    feed?.last_submit_error ||
    feed?.last_error ||
    (feed?.possible_gaps ? `Possible gaps in feed history (${feed.possible_gaps})` : '');
}

async function changeRulesPage(after) {
  rulesAfter = after;
  try {
    await refresh();
  } catch (err) {
    notice(err.message);
  }
}
$('first-rules').onclick = () => changeRulesPage('');

function cell(text, cls) {
  const el = document.createElement('td');
  el.textContent = text;
  if (cls) el.className = cls;
  return el;
}

function emptyRow(tbody, text) {
  const td = cell(text, 'empty');
  td.colSpan = tbody.parentElement.tHead.rows[0].cells.length;
  tbody.insertRow().append(td);
}

function renderQuotes(quotes) {
  const tbody = $('quotes-body');
  tbody.replaceChildren();
  const list = $('instrument-options');
  list.replaceChildren();
  const instruments = new Set();
  for (const q of quotes) {
    const row = document.createElement('tr');
    row.append(
      cell(q.instrument),
      cell(q.price),
      cell(q.source),
      cell(new Date(q.time).toLocaleTimeString()),
    );
    tbody.append(row);
    instruments.add(q.instrument);
  }
  for (const i of instruments) {
    const op = document.createElement('option');
    op.value = i;
    list.append(op);
  }
  if (!quotes.length) emptyRow(tbody, 'No quotes yet.');
}

function renderRules(rules, total) {
  $('rule-count').textContent = $('pagination').hidden ? '' : `${fmt(rules.length)} of ${fmt(total)}`;
  const tbody = $('rules-body');
  tbody.replaceChildren();
  for (const r of rules) {
    const row = document.createElement('tr'),
      name = cell(r.name),
      sub = document.createElement('small');
    sub.textContent = r.instrument;
    name.append(sub);
    const kind = conditions[r.kind] || r.kind;
    const description = r.kind.startsWith('percent')
      ? `${kind} ${r.change_bps / 100}% in ${r.window_seconds}s`
      : `${kind} ${r.threshold}`;
    const action = document.createElement('td'),
      button = document.createElement('button');
    button.textContent = 'Delete';
    button.className = 'delete';
    button.setAttribute('aria-label', `Delete ${r.name}`);
    button.addEventListener('click', () => deleteRule(r));
    action.append(button);
    const state = cell(r.spent ? 'Finished' : 'Active', r.spent ? 'spent' : 'active');
    const count = document.createElement('small');
    count.textContent = `${fmt(r.fired_count)} fired`;
    state.append(count);
    row.append(name, cell(description), state, action);
    tbody.append(row);
  }
  if (!rules.length) emptyRow(tbody, total ? 'No rules on this page.' : 'No rules yet.');
}

function resetJournal() {
  const list = $('event-list');
  list.replaceChildren();
  emptyRow(list, 'No alerts yet.');
}

function renderAlert(a) {
  const list = $('event-list');
  if (list.querySelector('.empty')) list.replaceChildren();
  const row = list.insertRow(0);
  row.append(
    cell(a.cursor),
    cell(new Date(a.time).toLocaleTimeString()),
    cell(a.instrument),
    cell(a.price),
  );
  const details = document.createElement('details');
  const reason = document.createElement('summary');
  const meta = document.createElement('small');
  reason.textContent = a.reason;
  meta.textContent = `${conditions[a.kind] || a.kind} · ${a.source} · Rule ${a.rule_id}`;
  details.append(reason, meta);
  row.insertCell().append(details);
  while (list.children.length > journalSize) list.lastElementChild.remove();
}

async function stream(signal, lastCursor) {
  let cursor = Math.max(0, lastCursor - journalSize);
  let delay = 1000;
  while (!signal.aborted) {
    try {
      const response = await fetch(`/v1/events?after=${cursor}`, {
        headers: { Authorization: session.authorization },
        signal,
      });
      if (signal.aborted) return;
      if (response.status === 401) {
        connection('Disconnected');
        notice('Token rejected. Reconnect with the current operator token.');
        clearTimeout(pollTimer);
        session.controller.abort();
        return;
      }
      if (response.status === 400) {
        const status = await refresh();
        cursor = Math.max(0, status.last_cursor - journalSize);
        resetJournal();
        throw new Error('Journal changed. Reloading recent alerts.');
      }
      if (!response.ok) throw new Error(`Stream HTTP ${response.status}`);
      connection('Connected');
      delay = 1000;
      for await (const alert of readAlerts(response.body)) {
        if (signal.aborted) return;
        if (alert.cursor <= cursor) continue;
        renderAlert(alert);
        cursor = alert.cursor;
      }
    } catch (err) {
      if (signal.aborted) return;
      notice(err.message);
    }
    if (signal.aborted) return;
    connection('Reconnecting');
    await new Promise((resolve) => setTimeout(resolve, delay));
    delay = Math.min(delay * 2, 10000);
  }
}

// Pulse emits one JSON data line per event. Fetch lets us send the bearer token.
async function* readAlerts(body) {
  const reader = body.pipeThrough(new TextDecoderStream()).getReader();
  let pending = '';
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) return;
      pending += value;
      const messages = pending.split('\n\n');
      pending = messages.pop();
      for (const message of messages) {
        const line = message.split('\n').find((line) => line.startsWith('data: '));
        if (line) yield JSON.parse(line.slice(6));
      }
      if (pending.length > 1048576) throw new Error('Oversized alert');
    }
  } finally {
    await reader.cancel();
  }
}

function poll(signal) {
  pollTimer = setTimeout(async () => {
    if (signal.aborted) return;
    try {
      await refresh();
    } catch (err) {
      if (!signal.aborted) notice(err.message);
    }
    if (!signal.aborted) poll(signal);
  }, 1500);
}
