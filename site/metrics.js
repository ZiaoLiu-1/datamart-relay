export const byId = id => document.getElementById(id);
export const dash = "—";
export function node(tag, text, cls) {
  const n = document.createElement(tag);
  if (text !== undefined) n.textContent = text;
  if (cls) n.className = cls;
  return n;
}
export function setText(id, value) {
  const target = typeof id === "string" ? byId(id) : id;
  if (target.textContent !== String(value)) target.textContent = value;
}
export function count(n, digits = 0) {
  return Number.isFinite(n) ? n.toLocaleString("en-CA", {maximumFractionDigits: digits}) : dash;
}
export const ms = n => Number.isFinite(n) ? count(n, 2) + " ms" : dash;
export const time = n => Number.isFinite(n) && n > 0 ?
  new Date(n).toISOString().slice(0, 19).replace("T", " ") : dash;
const last = at => Number.isFinite(at) && at > 0 ? time(at) + " UTC" : dash;
const sum = values => Array.isArray(values) && values.length && values.every(n => Number.isFinite(n) && n >= 0)
  ? values.reduce((t, n) => t + n, 0) : NaN;
const offsets = t => Array.isArray(t?.end) && t.end.length ?
  t.end.map(v => v >= 0 ? count(v) : dash).join(" · ") : dash;
const duration = value => {
  if (!Number.isFinite(value) || value < 0) return dash;
  if (value < 60) return Math.floor(value) + "s";
  if (value < 3600) return Math.floor(value / 60) + "m";
  if (value < 86400) return Math.floor(value / 3600) + "h";
  return Math.floor(value / 86400) + "d";
};
function age(then, now) {
  if (!then || !Number.isFinite(then) || then <= 0) return dash;
  const age = Math.max(0, now - then) / 1000;
  return age < 1 ? "Just now" : duration(age) + " ago";
}

const topics = ["dd.notify.alerts", "dd.notify.obs", "alerts.cap", "alerts.active", "dd.notify.quarantine"];
const paths = [
  ["ECCC AMQPS", "MSC Datamart · AMQPS",
    "Datamart announces new weather files. A single encrypted connection listens for surface observations and alerts. The rate counts notifications received by this relay.",
    "M21 24a3 3 0 1 0 6 0a3 3 0 1 0-6 0 M17 17a10 10 0 0 0 0 14 M31 17a10 10 0 0 1 0 14 M12 12a17 17 0 0 0 0 24 M36 12a17 17 0 0 1 0 24 M24 27v15 M18 42h12"],
  ["Go bridge", "Forward and acknowledge",
    "Alerts and observations have separate queues. The bridge acknowledges a delivery only after Kafka confirms the write. Invalid notices up to 64 KiB go to quarantine for manual recovery.",
    "M3 31h42 M12 39V10 M36 39V10 M8 39h8 M32 39h8 M3 23q5 0 9-12q12 26 24 0q4 12 9 12 M19 22v9 M29 22v9 M24 24v7"],
  ["Confluent Cloud", "Kafka topics",
    "Two topics retain valid notices. A third holds quarantined messages for 30 days. The fetcher stores alert files in alerts.cap. The materializer publishes the current state to alerts.active. Each partition has its own sequence of offsets.",
    "M12 33a9 9 0 0 1-2-17a13 13 0 0 1 25 0a9 9 0 0 1 1 18 M15 27a9 3 0 1 0 18 0a9 3 0 1 0-18 0 M15 27v12c0 4 18 4 18 0V27 M15 33c0 4 18 4 18 0"],
  ["CAP fetcher", "Verify the alert file",
    "The fetcher reads alert notifications, downloads the referenced CAP files and verifies their contents. Observation files stay on the source server. Timing covers the last 256 successful downloads through the Kafka write, or fewer since startup.",
    "M26 5H10v38h28V17L26 5v12h12 M24 21v13 M18 28l6 6 6-6"],
  ["Materializer", "Rebuild active alerts",
    "Updates supersede earlier messages. Cancellations withdraw them. The materializer tracks references and expiry times and restores state from the compacted Kafka topic. Timing covers up to 256 recent transactions from begin to commit.",
    "M4 15l20-10 20 10-20 10-20-10Z M4 24l20 10 20-10 M4 33l20 10 20-10"],
  ["API", "Read from Kafka",
    "The read-only API sends notification metadata over one server-sent event stream. It also exposes the current alert list, latency samples and consumer positions.",
    "M18 7h-2q-5 0-5 5v6q0 6-6 6q6 0 6 6v6q0 5 5 5h2 M30 7h2q5 0 5 5v6q0 6 6 6q-6 0-6 6v6q0 5-5 5h-2 M19 24h10 M25 20l4 4-4 4"],
  ["Browser", "Follow the stream",
    "This tab receives notices as they arrive. The list shows a sample during bursts. After a reconnect the browser requests the next event using its last stream ID. Timing compares the browser clock with API reads for up to 256 recent notices and includes clock differences.",
    "M4 8h40v27H4Z M4 15h40 M9 11.5h.3 M13 11.5h.3 M10 26h7l3-7 6 12 3-5h9 M24 35v6 M16 41h16"]
];
const iconNS = "http://www.w3.org/2000/svg";
const icons = paths.map(([name, title, summary, path], i) => {
  const li = node("li");
  const button = node("button", undefined, "hop");
  button.type = "button";
  button.setAttribute("aria-controls", "hop-details");
  button.setAttribute("aria-label", "Inspect " + name);
  const glyph = node("span", undefined, "glyph");
  const svg = document.createElementNS(iconNS, "svg");
  svg.setAttribute("viewBox", "0 0 48 48");
  svg.setAttribute("aria-hidden", "true");
  const line = document.createElementNS(iconNS, "path");
  line.setAttribute("d", path);
  svg.append(line);
  glyph.append(svg);
  const rate = node("span", dash, "hop-rate");
  const recency = node("span", dash, "hop-age");
  const sub = node("span", dash, "hop-sub");
  button.append(glyph, node("span", name, "hop-name"), rate, recency, sub);
  li.append(button);
  byId("route").append(li);
  button.addEventListener("click", () => {
    selectStage(i);
    renderRoute();
    if (matchMedia("(max-width:56rem)").matches) {
      document.querySelector(".route-info").scrollIntoView({block: "nearest"});
    }
  });
  return {li, button, title, summary, rate, recency, sub};
});

let stage = 1;
let status = null;
let latency = null;
let windowName = "1h";
let browser = {};
let serverSkew = 0;
export const clockNow = () => Date.now() + serverSkew;

function selectStage(i) {
  stage = i;
  for (const [index, icon] of icons.entries()) {
    icon.button.setAttribute("aria-pressed", String(index === i));
  }
  setText("hop-title", icons[i].title);
  setText("hop-summary", icons[i].summary);
}
selectStage(stage);

function showPairs(el, rows) {
  // Reuse the nodes on refresh to preserve selections and screen reader position.
  while (el.children.length > rows.length) el.lastElementChild.remove();
  rows.forEach(([name, value], i) => {
    if (!el.children[i]) {
      const pair = node("div");
      pair.append(node("dt"), node("dd"));
      el.append(pair);
    }
    const pair = el.children[i];
    setText(pair.firstChild, name);
    setText(pair.lastChild, value ?? dash);
  });
}
function quantiles(item) {
  if (!(item?.n > 0)) return dash;
  return [item.p50, item.p95, item.p99].map(v => count(v, 2)).join(" / ") + " ms";
}
function latencyPairs(segment) {
  const data = latency?.[windowName];
  return [["Obs. P50/95/99 · " + windowName, quantiles(data?.obs?.[segment])],
    ["Alerts P50/95/99 · " + windowName, quantiles(data?.alerts?.[segment])]];
}
function stageData() {
  const b = status?.bridge || {}, f = status?.fetcher || {}, m = status?.materializer || {};
  const a = status?.api || {}, r = status?.rates || {}, v = status?.version || {};
  const t = status?.kafka_ok === false ? {} : status?.topics || {};
  const latest = list => Math.max(...list.map(x => Date.parse(x)).filter(Number.isFinite), 0);
  const newest = latest((status?.recent || []).map(e => e.published_at));
  const d = b.deployment || {}, q = b.queues || {};
  const alertTopic = t?.["dd.notify.alerts"];
  const cap = t?.["alerts.cap"];
  const active = t?.["alerts.active"];
  const lag = topic => count(sum(topic?.lag));
  const percentile = segment => "Obs. P50 " + ms(latency?.[windowName]?.obs?.[segment]?.n > 0 ?
    latency[windowName].obs[segment].p50 : undefined);
  return [
    [r.received,newest,percentile("source_bridge"),[
      ["Last source publication", last(newest)], ["AMQPS connections", count(b.connections)],
      ["Alert queue · received / forwarded", count(q.alerts?.received) + " / " + count(q.alerts?.forwarded)],
      ["Obs. queue · received / forwarded", count(q.obs?.received) + " / " + count(q.obs?.forwarded)],
      ["Accepted idle expiry · alerts / obs.", duration(q.alerts?.queue_expires_ms / 1000) + " / " + duration(q.obs?.queue_expires_ms / 1000)], ...latencyPairs("source_bridge")]],
    [r.forwarded,Date.parse(b.last_at),percentile("bridge_kafka"),[
      ["Since deployment",last(Date.parse(d.started_at))],
      ["Reconnects",count(d.reconnects)], ["Redeliveries",count(d.redelivered)],
      ["Duplicates",count(d.duplicates)], ["Quarantined",count(d.quarantined)],
      ["Requeued",count(d.requeued)], ["Dropped over 64 KiB",count(d.oversized)],
      ...latencyPairs("bridge_kafka")]],
    [r.forwarded,Date.parse(b.last_at),"Kafka writes",[
      ["Cluster", [v.cluster, v.region].filter(Boolean).join(" · ") || dash],
      ...topics.map(name => [name + " · end", offsets(t?.[name])]), ["Obs. / alert lag",lag(t["dd.notify.obs"])+" / "+lag(alertTopic)], ...latencyPairs("bridge_kafka")]],
    [r.verified,Date.parse(f.last_at),"Lag " + lag(alertTopic),[
      ["Downloads",count(f.downloads)], ["Verified / failed", count(f.verified) + " / " + count(f.failed)],
      ["Shortest interval",ms(f.min_interval_ms > 0 ? f.min_interval_ms : null)], ["Alert end offsets",offsets(alertTopic)], ["Fetcher lag",lag(alertTopic)],["Fetch + write P50/95/99",quantiles(f.fetch_ms)],["Successful samples",count(f.fetch_ms?.n || 0)],["Deferred notices",count(f.deferred)]]],
    [r.processed,Date.parse(m.last_at),"Lag " + lag(cap),[
      ["Processed / written",count(m.processed) + " / " + count(m.writes)], ["Write mode",m.mode],
      ["Restored from",m.restore_source], ["Records restored",count(m.restored)], ["CAP end offsets", offsets(cap)],
      ["Active end offsets", offsets(active)], ["Group lag",lag(cap)], ["Transaction P50/95/99",quantiles(m.commit_ms)],["Committed batches",count(m.commit_ms?.n || 0)]]],
    [r.read,Date.parse(a.last_at),percentile("kafka_api"),[
      ["Notifications read",count(a.read)], ["Connected clients",count(a.clients)],
      ["Obs. end offsets",offsets(t["dd.notify.obs"])], ["Obs. reader lag",lag(t["dd.notify.obs"])], ...latencyPairs("kafka_api")]],
    [browser.rate,browser.last,browser.connected ? "SSE connected" : "SSE offline",[
      ["Notices received in tab",count(browser.count)], ["Shown in last batch",count(browser.shown)],
      ["Last event ID",browser.lastID || dash], ["Last received",last(browser.last ? browser.last-serverSkew : 0)],
      ["Display limit","5 per second"],["API to tab P50/95/99",quantiles(browser.latency)],["Notices measured",count(browser.latency?.n)],["Queued for display",count(browser.queued)]]]
  ];
}
function renderRoute() {
  const data = stageData();
  const warnings = [
    status?.bridge?.connections === 0 && "Disconnected",
    status?.bridge?.online === false && "Offline",
    status?.kafka_ok === false && "Offsets unavailable",
    status?.fetcher?.online === false && "Offline",
    status?.materializer?.online === false && "Offline"
  ];
  icons.forEach(({li, button, rate, recency, sub}, i) => {
    const [value, then, detail] = data[i];
    setText(rate, Number.isFinite(value) && value >= 0 ? count(value, 2) + "/s" : dash);
    setText(recency, age(then, clockNow()));
    setText(sub,warnings[i] || detail);
    button.toggleAttribute("data-offline", Boolean(warnings[i]));
    if (then > 0 && then > (li.lastTime || 0) && li.lastTime) {
      li.classList.add("arrived");
      clearTimeout(li.timer);
      li.timer = setTimeout(() => li.classList.remove("arrived"), 550);
    }
    li.lastTime = then;
    button.setAttribute("aria-label", [paths[i][0],rate.textContent,recency.textContent,sub.textContent].join(", "));
  });
  showPairs(byId("hop-details"),data[stage][3]);
}
export function updateBrowser(view) {
  browser = view;
  renderRoute();
}
function table(title, columns, rows) {
  const t = node("table");
  if (title) t.append(node("caption",title));
  const head = t.createTHead().insertRow();
  for (const label of columns) {
    const th = node("th",label);
    th.scope = "col";
    head.append(th);
  }
  const body = t.createTBody();
  for (const row of rows) {
    const tr = body.insertRow();
    row.forEach((value, i) => {
      const cell = node(i === 0 ? "th" : "td",value);
      if (i === 0) cell.scope = "row";
      tr.append(cell);
    });
  }
  return t;
}
function latencyTables(source) {
  return ["obs", "alerts"].map(key => {
    const rows = [
      ["Source → Bridge", "source_bridge"],
      ["Bridge → Kafka", "bridge_kafka"],
      ["Kafka → API", "kafka_api"]
    ].map(([label, id]) => {
      const p = source?.[key]?.[id];
      return [label, count(p?.n), ...["p50","p95","p99"].map(k => p?.n > 0 ? count(p[k],2) : dash)];
    });
    return table(key === "obs" ? "Observation notices" : "Alert notices",
      ["Segment", "Count", "P50", "P95", "P99"], rows);
  });
}
export function showLatency(data) {
  latency = data;
  byId("latency-data").replaceChildren(...latencyTables(latency?.[windowName]));
  renderRoute();
}
for (const b of document.querySelectorAll("[data-window]")) {
  b.addEventListener("click", () => {
    windowName = b.dataset.window;
    for (const el of document.querySelectorAll("[data-window]")) {
      el.setAttribute("aria-pressed",String(el === b));
    }
    showLatency(latency);
  });
}
export function showStatus(data) {
  status = data;
  if (data) serverSkew = Date.parse(data.now) - Date.now();
  const v = status?.version || {};
  const c = status?.clock || {};
  const b = status?.bridge || {};
  showPairs(byId("runtime-data"),[
    ["AMQPS connections", count(b.connections)],["Queue idle expiry · alerts / obs.",duration(b.queues?.alerts?.queue_expires_ms/1000)+" / "+duration(b.queues?.obs?.queue_expires_ms/1000)],
    ...["alerts","obs"].flatMap(role => {
      const q = b.queues?.[role];
      return [[role === "alerts" ? "Alerts" : "Observations", q?.queue_name],
        ["Last forwarded", last(Date.parse(q?.last_at))],
        ["Prefetch / in-flight limit",count(q?.prefetch) + " / " + count(q?.in_flight_limit)]];
    }),
    ["NTP synchronized",typeof c.synchronized === "boolean" ? (c.synchronized ? "Yes" : "No") : dash],
    ["Clock checked",last(Date.parse(c.checked_at))], ["Service started",last(Date.parse(status?.started))],
    ["API snapshot",last(Date.parse(status?.now))], ["Cluster",v.cluster], ["Region",v.region],
    ["Build",v.commit], ["Go",v.go], ["franz-go",v.franz_go], ["Materialization",status?.materializer?.mode]
  ]);
  setText("offset-time", status?.kafka_ok === false ? "Current offsets are unavailable." :
    "Offset snapshot · " + last(Date.parse(status?.offsets_at)));
  const tables = topics.map(name => {
    const t = status?.kafka_ok === false ? null : status?.topics?.[name];
    const section = node("div");
    section.append(node("h4",name));
    section.append(node("p","Reader · " + (t?.group || dash),"fine"));
    if (t) {
      const rate = Number.isFinite(t.rate) && t.rate >= 0 ? count(t.rate,2) + "/s" : dash;
      section.append(node("p",rate + " · Last event " + last(Date.parse(t.last_at)),"fine"));
    }
    if (Array.isArray(t?.end) && t.end.length) {
      const rows = t.end.map((offset,i) => [
        i,offset >= 0 ? count(offset) : dash,t.lag?.[i] >= 0 ? count(t.lag[i]) : dash
      ]);
      section.append(table(null,["Partition","End offset","Lag"],rows));
    } else {
      section.append(node("p","No partition snapshot available.","fine"));
    }
    return section;
  });
  byId("topic-grid").replaceChildren(...tables);
  renderRoute();
}
export function showDaily(days) {
  const root = byId("daily-data");
  const open = new Set(Array.from(root.querySelectorAll("details[open]"),d => d.dataset.day));
  if (!Array.isArray(days) || days.length === 0) {
    setText("daily-note", days ? "No days recorded yet." : "Daily records are unavailable.");
    root.replaceChildren();
    return;
  }
  setText("daily-note","Daily totals in UTC, including the current day so far. Select a date for delivery latency in milliseconds.");
  const reports = [...days].sort((a,b)=>String(b.date).localeCompare(String(a.date))).map(d => {
    const detail = node("details");
    detail.dataset.day = d.date;
    detail.open = open.has(d.date);
    const summary = node("summary",d.date);
    summary.append(node("span",count(d.obs) + " observations · " + count(d.alerts) + " alerts"));
    const text = count(d.reconnects) + " reconnects · " + count(d.gaps) + " skipped offsets · " + count(d.duplicates) + " duplicates";
    const tables = node("div",undefined,"latency-grid");
    tables.append(...latencyTables(d.latency));
    detail.append(summary,node("p",text,"fine"),tables);
    return detail;
  });
  root.replaceChildren(...reports);
}
