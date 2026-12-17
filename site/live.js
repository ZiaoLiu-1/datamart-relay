import {consume, parseNotice, sample} from "./stream.js?v=0b55bae90462";
import {byId as $, setText, node, count, ms, dash, time, showStatus, showLatency,
  showDaily, updateBrowser, clockNow} from "./metrics.js?v=5d71523a599a";

const live = {queue: sample(), recent: [], rows: [], connected: false, cursor: "", last: 0};
let playback = {queue: sample(), rows: []};
let playingArchive = false;
let frozen = false;
let available = false;
let closed = false;
let channel, playbackRequest, reconnectAt = 0, attempt = 0;
const arrivals = [];
const delivery = [];
function tabTiming() {
  const sorted = delivery.slice().sort((a,b)=>a-b);
  const n = sorted.length;
  if (!n) return {n:0};
  const q = p => sorted[Math.ceil(n*p)-1];
  return {n,p50:q(.50),p95:q(.95),p99:q(.99)};
}
const seen = new Set();

function health(id, label, state) {
  setText(id, label);
  $(id).dataset.state = state;
}

function feedHealth() {
  if (playingArchive) {
    health("feed-state", playbackRequest ? "Reading Kafka history" : "Kafka history", "history");
  } else if (frozen) {
    health("feed-state", "Display paused", "paused");
  } else if (live.connected) {
    health("feed-state", "Streaming", "ok");
  } else {
    health("feed-state", available ? "Reconnecting" : "Stream unavailable", "offline");
  }
}

// The status snapshot seeds only the initial screen. New entries come from SSE.
// Deduplicate by Kafka position, not by file identity, so redeliveries are visible.
function remember(id) {
  if (seen.has(id)) return false;
  seen.add(id);
  if (seen.size > 512) seen.delete(seen.values().next().value);
  return true;
}

function follow() {
  if (closed || !available || channel || Date.now() < reconnectAt) return;
  const connection = channel = new AbortController();
  let reset = false;
  consume("stream", connection.signal, live.cursor, (type, raw, id) => {
    if (connection !== channel) return false;
    if (type === "open") {
      live.connected = true;
      feedHealth();
    } else if (type === "reset") {
      // The bounded server buffer no longer contains this cursor. Make the
      // discontinuity visible, then start a fresh connection without the ID.
      live.cursor = "";
      reset = true;
      live.interrupted = true;
      return false;
    } else if (type === "message" || type === "notice" || type === "notification") {
      const event = parseNotice(raw, id);
      live.cursor = event.id;
      attempt = 0;
      if (remember(event.id)) {
        live.queue.offer(event);
        live.last = Date.now();
        if (!event.requeued && Number.isFinite(event.api)) {
          delivery.push(live.last - event.api);
          if (delivery.length > 256) delivery.shift();
        }
        const second = Math.floor(live.last / 1000);
        if (arrivals.at(-1)?.second === second) arrivals.at(-1).count++;
        else arrivals.push({second, count:1});
      }
    } else if (type === "error" || type === "end") {
      return false;
    }
  }).catch(() => {
    // A network failure is handled by the reconnect path below.
  }).finally(() => {
    if (connection !== channel) return;
    channel = null;
    live.connected = false;
    feedHealth();
    reconnectAt = Date.now() + (reset ? 1000 : Math.min(30000, 1000 * 2 ** Math.min(attempt++, 5)));
  });
}

function field(row, label, value) {
  const cell = row.insertCell();
  cell.dataset.label = label;
  if (value !== undefined) cell.textContent = value;
  return cell;
}

function eventRow(event, history) {
  const row = node("tr");
  const published = time(event.published);
  const sent = node("th", published === dash ? dash : published.slice(11));
  sent.scope = "row";
  sent.dataset.label = "Published UTC";
  if (published !== dash) sent.append(node("span", published.slice(0,10)));
  row.append(sent);
  const identity = field(row,"Notification");
  identity.append(node("strong", event.kind === "obs" ? "Observation" : "Alert"));
  if (event.key) identity.append(node("small",event.key));
  if (event.requeued) identity.append(node("small","Requeued","flag"));
  if (event.redelivered || event.duplicate) {
    identity.append(node("small",event.redelivered ? "Redelivered" : "Duplicate","flag"));
  }
  field(row,"Partition · Offset",event.partition + " · " + event.offset);
  field(row,"Source → Bridge",ms(event.received - event.published));
  field(row,"Bridge → Kafka",ms(event.acked - event.received));
  field(row,"Kafka → API",history ? dash : ms(event.api - event.acked));
  return row;
}

function feedInfo() {
  const {rows, queue} = playingArchive ? playback : live;
  const shown = count(rows.length);
  if (playingArchive) {
    setText("feed-info", shown + " shown · " + count(queue.total) + " replayed · Last samples in read order");
    setText("feed-empty", playbackRequest ? "Reading from Kafka…" : "No replay samples to show.");
  } else {
    const warning = live.interrupted ? " · Cursor expired. The stream restarted with a possible gap." : "";
    const sampled = shown + " shown · " + count(queue.total) + " via SSE since the initial snapshot";
    setText("feed-info", (!available ? "Last known sample · " : "") + sampled + warning);
    setText("feed-empty", !available ? "Live data is temporarily unavailable." : "Waiting for notifications.");
  }
  $("feed-empty").hidden = rows.length > 0;
}

// Insert at most five rows in a one-second interval, including after bursts.
// The live lane continues to track the cursor even while its display is paused.
function drawFeed() {
  const lane = playingArchive ? playback : live;
  const history = playingArchive;
  const batch = frozen && !history ? [] : lane.queue.take();
  const table = $("event-rows");
  const rows = lane.rows;
  const scroller = document.querySelector(".feed-scroll");
  const followEnd = history && scroller.scrollHeight - scroller.scrollTop - scroller.clientHeight < 4;
  const followStart = !history && scroller.scrollTop <= 0;
  if (history) {
    for (const event of batch) {
      rows.push(event);
      table.append(eventRow(event,true));
      if (rows.length > 20) {
        rows.shift();
        table.firstElementChild.remove();
      }
    }
    if (followEnd && batch.length) scroller.scrollTop = scroller.scrollHeight;
  } else if (!frozen) {
    for (const event of batch) {
      rows.unshift(event);
      table.prepend(eventRow(event,false));
      if (rows.length > 20) {
        rows.pop();
        table.lastElementChild.remove();
      }
    }
    while (rows.length < 20 && live.recent.length && batch.length < 5) {
      const e = live.recent.shift();
      if (rows.some(r => r.id === e.id)) continue;
      rows.push(e);
      batch.push(e);
      table.append(eventRow(e,false));
    }
    if (followStart && batch.length) scroller.scrollTop = 0;
  }
  feedInfo();
  return history ? 0 : batch.length;
}

function tick() {
  if (closed) return;
  follow();
  const shown = drawFeed();
  const now = Math.floor(Date.now() / 1000);
  while (arrivals.length && arrivals[0].second <= now - 60) arrivals.shift();
  updateBrowser({
    rate: live.connected ? arrivals.reduce((n,item)=>n+item.count,0) / 60 : null,
    count: live.queue.total, connected: live.connected, lastID: live.cursor, latency: tabTiming(), queued: live.queue.length,
    last: live.last ? live.last + clockNow() - Date.now() : 0, shown
  });
}

function stopPlayback(reason) {
  playbackRequest?.abort();
  playbackRequest = null;
  $("replay-start").disabled = !available;
  $("replay-cancel").hidden = true;
  if (reason) setText("replay-note",reason);
  feedHealth();
}

function localDate(n) {
  const dt = new Date(n);
  return new Date(n - dt.getTimezoneOffset() * 60000).toISOString().slice(0,19);
}
function preset() {
  const input = $("from");
  input.value = localDate(clockNow() - 600000);
  setText("replay-note","");
}
function view(history) {
  if (playingArchive === history) return;
  playingArchive = history;
  stopPlayback();
  $("event-rows").replaceChildren();
  $("now-view").setAttribute("aria-pressed",String(!history));
  $("replay-view").setAttribute("aria-pressed",String(history));
  $("replay-form").hidden = !history;
  $("freeze").hidden = history;
  frozen = false;
  setText("freeze","Pause display");
  if (history) {
    preset();
    playback = {queue:sample(), rows:[]};
  } else {
    // Refill from the previous screen, with live samples taking priority.
    live.recent = [...live.rows,...live.recent].slice(0,20);
    live.rows = [];
  }
  feedInfo();
}
$("now-view").addEventListener("click",()=>view(false));
$("replay-view").addEventListener("click",()=>view(true));
$("freeze").addEventListener("click",()=>{
  frozen = !frozen;
  setText("freeze",frozen ? "Resume display" : "Pause display");
  feedHealth();
});
$("ten-min").addEventListener("click",preset);
$("replay-cancel").addEventListener("click",()=>stopPlayback("Replay stopped."));
$("replay-form").addEventListener("submit",event=>{
  event.preventDefault();
  if (playbackRequest || !available) return;
  const from = new Date($("from").value);
  const age = clockNow() - from.getTime();
  if (!Number.isFinite(age) || age < 0 || age > 86400000) {
    setText("replay-note","Choose a local time within the last 24 hours.");
    return;
  }
  const request = playbackRequest = new AbortController();
  playback = {queue:sample(), rows:[]};
  $("event-rows").replaceChildren();
  $("replay-start").disabled = true;
  $("replay-cancel").hidden = false;
  feedHealth();
  feedInfo();
  setText("replay-note","Reading from " + time(from.getTime()) + " UTC…");
  consume("replay?from=" + encodeURIComponent(from.toISOString()),request.signal,"",(type,raw,id)=>{
    if (request !== playbackRequest) return false;
    if (type === "open") return;
    if (type === "end") {
      const result = JSON.parse(raw || "{}");
      if (result.count !== playback.queue.total) throw new Error("Incomplete replay");
      const limit = result.count >= result.limit ? " Record limit reached." : "";
      stopPlayback("Replay complete. " + count(result.count) + " records read." + limit);
      return false;
    }
    if (type === "error" || type === "reset") throw new Error("Replay unavailable");
    if (playback.queue.total >= 200) throw new Error("Replay limit exceeded");
    playback.queue.offer(parseNotice(raw,id));
  }).catch(()=>{
    if (request === playbackRequest) stopPlayback("Replay interrupted. Try a more recent start time or retry shortly.");
  });
});

function original(url) {
  try {
    const u = new URL(url);
    const hosts = ["dd.weather.gc.ca","dd1.weather.gc.ca","dd2.weather.gc.ca","hpfx.collab.science.gc.ca"];
    if (u.protocol !== "https:" || !hosts.includes(u.hostname) || u.username || u.password ||
        u.port || u.search || u.hash || !/^\/\d{8}\/WXO-DD\/alerts\/cap\/[a-zA-Z0-9_\-/]+\.cap$/.test(u.pathname)) return null;
    const link = node("a","Original ↗");
    link.href = u.href;
    link.target = "_blank";
    link.rel = "noopener noreferrer";
    return link;
  } catch { return null; }
}
let lastAlerts = "";
function renderAlerts(alerts) {
  const valid = Array.isArray(alerts);
  const items = valid ? alerts : [];
  const fingerprint = JSON.stringify(items.map(a=>[a.identifier,a.sender,a.msgType,a.sent,a.expires,a.references,a.url]));
  setText("alert-count",valid ? count(items.length) + " active" : "Unavailable");
  setText("alerts-empty",valid ? "No active alerts in the relay’s current view." : "The active alert list is temporarily unavailable.");
  $("alert-table").hidden = items.length === 0;
  $("alerts-empty").hidden = items.length > 0;
  if (fingerprint === lastAlerts) return;
  const rows = items.map(a => {
    const row = node("tr");
    const id = node("th",a.identifier);
    id.dataset.label = "Identifier";
    id.scope = "row";
    row.append(id);
    field(row,"Sender",a.sender);
    field(row,"Type",a.msgType);
    field(row,"Sent UTC",time(Date.parse(a.sent)));
    field(row,"Expires UTC",time(Date.parse(a.expires)));
    field(row,"References",count(a.references));
    field(row,"Source").append(original(a.url) || dash);
    return row;
  });
  $("alert-rows").replaceChildren(...rows);
  lastAlerts = fingerprint;
}

async function read(path) {
  const response = await fetch("./api/" + path,{
    headers:{"X-Relay-View":"browser"}, mode:"same-origin", credentials:"omit", redirect:"error", cache:"no-store", signal:AbortSignal.timeout(8000)
  });
  if (!response.ok) throw new Error("Unavailable");
  const data = await response.json();
  if (!data || data.unavailable) throw new Error("Unavailable");
  return data;
}

function offline() {
  available = false;
  $("unavailable").hidden = false;
  $("freeze").disabled = true;
  channel?.abort();
  channel = null;
  live.connected = false;
  if (playbackRequest) stopPlayback("Replay interrupted. The relay is temporarily unavailable.");
  $("replay-start").disabled = true;
  health("health","Live data temporarily unavailable","offline");
  feedHealth();
  showStatus(null);
  showLatency(null);
  renderAlerts(null);
  showDaily(null);
}

let refreshing = false, seeded = false, nextDaily = 0, nextLatency = 0, nextAlerts = 0;
async function refresh() {
  if (refreshing || closed) return;
  refreshing = true;
  $("reconnect").disabled = true;
  try {
    const status = await read("status");
    if (!status.bridge || !Number.isFinite(Date.parse(status.now))) throw new Error("Invalid status");
    showStatus(status);
    if (!seeded && Array.isArray(status.recent)) {
      live.recent = status.recent.slice(0,20).map(e=>parseNotice(e)).filter(e=>remember(e.id));
      // Catch records accepted between the status snapshot and stream open.
      if (!live.cursor && !channel) live.cursor = live.recent[0]?.id || "";
      seeded = true;
    }
    if (!available) nextDaily = nextLatency = nextAlerts = 0;
    available = true;
    $("unavailable").hidden = true;
    $("freeze").disabled = false;
    $("replay-start").disabled = !!playbackRequest;
    if (!status.bridge.connections) health("health","Bridge disconnected","offline");
    else if (status.kafka_ok === false) health("health","Kafka offsets unavailable","offline");
    else health("health","Bridge connected","ok");
    follow();
    const now = Date.now();
    const requests = [];
    if (now >= nextAlerts) {
      nextAlerts = now + 10000;
      requests.push(read("alerts/active").then(renderAlerts).catch(()=>renderAlerts(null)));
    }
    if (now >= nextLatency) {
      nextLatency = now + 15000;
      requests.push(read("latency").then(showLatency).catch(()=>showLatency(null)));
    }
    if (now >= nextDaily) {
      nextDaily = now + 60000;
      requests.push(read("daily").then(showDaily).catch(()=>showDaily(null)));
    }
    await Promise.all(requests);
  } catch {
    offline();
  } finally {
    refreshing = false;
    $("reconnect").disabled = false;
  }
}
$("reconnect").addEventListener("click",refresh);
window.addEventListener("pagehide",()=>{
  closed = true;
  channel?.abort();
  if (playbackRequest) stopPlayback("Replay stopped.");
});
window.addEventListener("pageshow",event=>{
  if (event.persisted) {
    closed = false;
    refresh();
  }
});
showStatus(null);
showLatency(null);
refresh();
setInterval(tick,1000);
setInterval(refresh,5000);
